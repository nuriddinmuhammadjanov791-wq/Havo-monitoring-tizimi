import os, json, time, math, random, sqlite3, asyncio
from datetime import datetime
from contextlib import asynccontextmanager
import httpx
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import StreamingResponse, FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DB = os.getenv("DB_PATH", os.path.join(ROOT, "data", "app.db"))
DEMO = os.getenv("DEMO_MODE", "true").lower() == "true"
KEYS = json.loads(os.getenv("DEVICE_KEYS", "{}") or "{}")
TZ, ONLINE = 5 * 3600, 900
FIELDS = ["pm1", "pm25", "pm10", "co", "so2", "no2", "temperature", "humidity", "pressure", "battery"]

def db():
    c = sqlite3.connect(DB); c.row_factory = sqlite3.Row; return c

def level(v): return 0 if v <= 15 else 1 if v <= 35 else 2 if v <= 55 else 3 if v <= 150 else 4

def gen(base, ts):
    h = ((ts + TZ) // 3600) % 24
    k = 1 + .4 * math.exp(-((h - 8.5) / 2) ** 2) + .6 * math.exp(-((h - 20.5) / 2.3) ** 2) - .15 * (12 <= h <= 16)
    pm = max(3, base * k * random.uniform(.9, 1.1))
    w = math.sin((h - 9) / 24 * 6.283)
    return dict(pm1=round(pm * .65, 1), pm25=round(pm, 1), pm10=round(pm * 1.6, 1), co=round(pm * .035, 2),
                so2=round(pm * .3, 1), no2=round(pm * .55, 1), temperature=round(6 + 5 * w + random.uniform(-.5, .5), 1),
                humidity=round(60 - 12 * w + random.uniform(-2, 2), 1), pressure=round(1013 + random.uniform(-3, 3), 1),
                battery=random.randint(70, 100))

def put(c, dev, ts, d, demo, replace=False):
    c.execute(f"INSERT OR {'REPLACE' if replace else 'IGNORE'} INTO measurements(device_id,ts,{','.join(FIELDS)},demo) VALUES(?,?,{','.join('?'*len(FIELDS))},?)",
              (dev, ts, *[d.get(f) for f in FIELDS], demo))

def init():
    os.makedirs(os.path.dirname(DB), exist_ok=True)
    c = db()
    c.executescript("""CREATE TABLE IF NOT EXISTS stations(device_id TEXT PRIMARY KEY,name TEXT,district TEXT,lat REAL,lon REAL,status TEXT DEFAULT 'active',installed TEXT,firmware TEXT,meta TEXT);
CREATE TABLE IF NOT EXISTS measurements(id INTEGER PRIMARY KEY,device_id TEXT,ts INTEGER,pm1,pm25,pm10,co,so2,no2,temperature,humidity,pressure,battery,demo INTEGER DEFAULT 0,UNIQUE(device_id,ts));
CREATE INDEX IF NOT EXISTS ix_m ON measurements(device_id,ts);
CREATE TABLE IF NOT EXISTS alerts(id INTEGER PRIMARY KEY,device_id TEXT,alert_type TEXT,severity TEXT,value REAL,threshold REAL,ts INTEGER,resolved INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS ai_analysis(id INTEGER PRIMARY KEY,device_id TEXT,analysis_type TEXT,generated_text TEXT,ts INTEGER,data_period TEXT);""")
    for s in json.load(open(os.path.join(ROOT, "stations.json"), encoding="utf-8")):
        c.execute("INSERT OR IGNORE INTO stations(device_id,name,district,lat,lon,installed,firmware,meta) VALUES(?,?,?,?,?,?,?,?)",
                  (s["device_id"], s["name"], s["district"], s["lat"], s["lon"], "2026-11-01", "v0.1", json.dumps(s, ensure_ascii=False)))
    if DEMO and not c.execute("SELECT 1 FROM measurements WHERE demo=1 LIMIT 1").fetchone():
        now = int(time.time())
        for r in c.execute("SELECT device_id,meta FROM stations").fetchall():
            m = json.loads(r["meta"]); end = now - (1200 if m.get("demo_offline") else 0)
            for ts in range(end - 7 * 86400, end, 1800): put(c, r["device_id"], ts, gen(m["demo_base"], ts), 1)
            put(c, r["device_id"], end, gen(m["demo_base"], end), 1)
    c.commit(); c.close()

async def live():
    while True:
        await asyncio.sleep(10)
        if not DEMO: continue
        c = db(); t = int(time.time())
        for r in c.execute("SELECT device_id,meta FROM stations WHERE status='active'").fetchall():
            m = json.loads(r["meta"])
            if not m.get("demo_offline"): put(c, r["device_id"], t // 600 * 600, gen(m["demo_base"], t), 1, True)
        c.commit(); c.close()

@asynccontextmanager
async def lifespan(a):
    init(); task = asyncio.create_task(live()); yield; task.cancel()

app = FastAPI(title="Havo sifati monitoringi", lifespan=lifespan)

def latest(c, dev):
    r = c.execute("SELECT * FROM measurements WHERE device_id=? AND demo=? ORDER BY ts DESC LIMIT 1", (dev, int(DEMO))).fetchone()
    return dict(r) if r else None

@app.get("/api/stations")
def stations(period: str = "now"):
    c = db(); now = int(time.time()); out = []
    for s in c.execute("SELECT * FROM stations").fetchall():
        l = latest(c, s["device_id"]); v = l["pm25"] if l else None
        if period != "now" and l:
            since = ((now + TZ) // 86400 * 86400 - TZ) if period == "today" else now - int(period) * 86400
            a = c.execute("SELECT AVG(pm25) a FROM measurements WHERE device_id=? AND demo=? AND ts>=?", (s["device_id"], int(DEMO), since)).fetchone()["a"]
            v = a if a is not None else v
        out.append(dict(device_id=s["device_id"], name=s["name"], district=s["district"], lat=s["lat"], lon=s["lon"],
                        online=bool(l) and now - l["ts"] < ONLINE and s["status"] == "active",
                        last_ts=l["ts"] if l else None, latest=l, value=v, level=level(v) if v is not None else None))
    c.close(); return dict(demo=DEMO, now=now, stations=out)

def mean(a): return sum(a) / len(a) if a else 0

@app.get("/api/stations/{dev}/stats")
def stats(dev: str, days: int = 7):
    c = db(); now = int(time.time())
    rows = c.execute("SELECT ts,pm25,pm10 FROM measurements WHERE device_id=? AND demo=? AND ts>=? AND pm25 IS NOT NULL ORDER BY ts", (dev, int(DEMO), now - days * 86400)).fetchall()
    c.close()
    if not rows: raise HTTPException(404, "Maʼlumot yoʻq")
    pk = max(rows, key=lambda r: r["pm25"])
    prof = [[] for _ in range(24)]
    for r in rows: prof[((r["ts"] + TZ) // 3600) % 24].append(r["pm25"])
    hourly = [round(mean(p), 1) for p in prof]
    l24 = [r["pm25"] for r in rows if r["ts"] >= now - 86400]; p24 = [r["pm25"] for r in rows if now - 172800 <= r["ts"] < now - 86400]
    return dict(days=days, n=len(rows), avg=round(mean([r["pm25"] for r in rows]), 1), avg10=round(mean([r["pm10"] or 0 for r in rows]), 1),
                min=min(r["pm25"] for r in rows), max=pk["pm25"], peak_ts=pk["ts"], hourly=hourly,
                peak_hours=sorted(sorted(range(24), key=lambda h: -hourly[h])[:3]),
                trend=round((mean(l24) / mean(p24) - 1) * 100, 1) if l24 and p24 and mean(p24) else None)

SYS = ("Sen Toshkent shahri havo sifati monitoringi tizimining ekologik tahlilchisisan. Faqat oʻzbek tilida, aniq va qisqa yoz (300 soʻzdan oshmasin). "
       "Format: 'XULOSA:' (oʻlchangan faktlar: oʻrtacha, maksimum va vaqti, eng yomon soatlar, tendensiya); 'EHTIMOLIY SABABLAR (tasdiqlanmagan):' (stansiya atrofidagi koʻcha va obyektlarga tayanib, har birini 'ehtimol', 'bogʻliq boʻlishi mumkin' kabi ehtiyotkor tilda); "
       "'TAVSIYA ETILADIGAN CHORALAR:' (Zudlik bilan / Qisqa muddatli / Uzoq muddatli; berilgan koʻcha va obyekt nomlarini ishlat: masalan transport harakatini vaqtincha cheklash, yoʻl chetidagi sugʻorish tizimini vaqtincha ishga tushirish, changni bostirish, qurilish ishlarini eng yomon soatlarda toʻxtatish). "
       "Hech qachon sababni tasdiqlangan fakt sifatida yozma. Xavfli kimyoviy moddalar yoki xavfsiz boʻlmagan harakatlarni tavsiya qilma. Sezgir guruhlar uchun xavfsizlik tavsiyasi qoʻsh.")

def hrs(h): return ", ".join(f"{x:02d}:00–{(x+1)%24:02d}:00" for x in h)

def rule_text(s, st, near):
    lv = level(st["avg"]); names = ["yaxshi", "oʻrtacha", "nosogʻlom", "juda nosogʻlom", "xavfli"]
    roads = " va ".join(near.get("roads", [])) or "atrofdagi yoʻllar"; objs = ", ".join(near.get("objects", [])) or "atrofdagi obyektlar"
    tr = "" if st["trend"] is None else f" Oxirgi 24 soat oʻrtachasi oldingi 24 soatga nisbatan {st['trend']:+.0f}% oʻzgargan."
    return (f"XULOSA:\n{s['name']} stansiyasida {st['days']} kunlik oʻrtacha PM2.5 {st['avg']} µg/m³ ({names[lv]}), maksimum {st['max']} µg/m³. Eng yomon soatlar: {hrs(st['peak_hours'])}.{tr}\n\n"
            f"EHTIMOLIY SABABLAR (tasdiqlanmagan):\n- {roads}dagi transport oqimi eng yomon soatlarda ifloslanishga hissa qoʻshgan boʻlishi mumkin.\n- {objs} atrofidagi faoliyat va chang koʻtarilishi bogʻliq boʻlishi mumkin.\n- Shamol va havo harakati haqida maʼlumot yoʻq; aniq manbani aniqlash uchun qoʻshimcha tekshiruv talab etiladi.\n\n"
            f"TAVSIYA ETILADIGAN CHORALAR:\nZudlik bilan:\n- {roads}da transport harakatini {hrs(st['peak_hours'][:2])} oraligʻida vaqtincha cheklash.\n- Yoʻl chetidagi sugʻorish tizimini vaqtincha ishga tushirish (changni bostirish uchun).\n- Sezgir guruhlarga ochiq havoda uzoq qolmaslikni tavsiya qilish.\n"
            f"Qisqa muddatli:\n- {objs} atrofida chang chiqaradigan ishlarni eng yomon soatlardan tashqariga surish.\n- Yoʻllarni nam usulda tozalash.\nUzoq muddatli:\n- Yashil toʻsiqlar (daraxtzorlar) barpo etish, jamoat transportini kuchaytirish, chiqindi va qurilish changini nazorat qilish.\n\n(Bu tahlil qoidalarga asoslangan. Toʻliq AI tahlil uchun ANTHROPIC_API_KEY ni sozlang.)")

GEM = {"models": [], "ts": 0}

async def gemini(gk, ctx):
    """Model nomi oʻzgarsa ham ishlaydi: 'latest' alias, keyin Google dagi mavjud flash modellarni oʻzi topadi."""
    base = "https://generativelanguage.googleapis.com/v1beta"
    h = {"x-goog-api-key": gk}
    try:
        async with httpx.AsyncClient(timeout=40) as cl:
            if time.time() - GEM["ts"] > 3600:
                names = []
                try:
                    r = await cl.get(f"{base}/models?pageSize=200", headers=h)
                    for m in r.json().get("models", []):
                        n = m["name"].split("/")[-1]
                        if "generateContent" in m.get("supportedGenerationMethods", []) and "flash" in n and not any(x in n for x in ("image", "tts", "live", "audio", "thinking", "exp", "embed")):
                            names.append(n)
                except Exception:
                    pass
                GEM.update(models=sorted(names, key=lambda n: ("lite" in n, [-ord(c) for c in n])), ts=time.time())
            cands = [m for m in [os.getenv("GEMINI_MODEL"), "gemini-flash-latest"] + GEM["models"][:4] if m]
            for mdl in dict.fromkeys(cands):
                r = await cl.post(f"{base}/models/{mdl}:generateContent", headers=h,
                                  json={"systemInstruction": {"parts": [{"text": SYS}]},
                                        "contents": [{"role": "user", "parts": [{"text": json.dumps(ctx, ensure_ascii=False)}]}]})
                if r.status_code == 429: return None
                if r.status_code == 200:
                    return r.json()["candidates"][0]["content"]["parts"][0]["text"]
    except Exception:
        return None
    return None

CACHE = {}

@app.get("/api/stations/{dev}/ai")
async def ai(dev: str, days: int = 7):
    key = (dev, days, int(time.time() // 900))
    if key in CACHE: return CACHE[key]
    st = stats(dev, days); c = db()
    s = c.execute("SELECT * FROM stations WHERE device_id=?", (dev,)).fetchone(); c.close()
    if not s: raise HTTPException(404, "Stansiya topilmadi")
    near = json.loads(s["meta"]).get("nearby", {}); text, src = None, "rule"
    k, gk = os.getenv("ANTHROPIC_API_KEY"), os.getenv("GEMINI_API_KEY")
    ctx = dict(stansiya=s["name"], tuman=s["district"], atrof=near, statistika=dict(st, hourly_pm25_soatlar_boyicha=st["hourly"]), eng_yomon_soatlar=hrs(st["peak_hours"]))
    if gk: text, src = await gemini(gk, ctx), "ai"
    if not text and k:
        try:
            ctx = dict(stansiya=s["name"], tuman=s["district"], atrof=near, statistika=dict(st, hourly_pm25_soatlar_boyicha=st["hourly"]), eng_yomon_soatlar=hrs(st["peak_hours"]))
            async with httpx.AsyncClient(timeout=40) as cl:
                r = await cl.post("https://api.anthropic.com/v1/messages", headers={"x-api-key": k, "anthropic-version": "2023-06-01"},
                                  json={"model": os.getenv("AI_MODEL", "claude-sonnet-4-6"), "max_tokens": 1000, "system": SYS,
                                        "messages": [{"role": "user", "content": json.dumps(ctx, ensure_ascii=False)}]})
            text, src = r.json()["content"][0]["text"], "ai"
        except Exception:
            text = None
    if not text: text = rule_text(s, st, near)
    CACHE[key] = dict(text=text, source=src, demo=DEMO); return CACHE[key]

class M(BaseModel):
    device_id: str
    timestamp: int | str | None = None
    pm1: float | None = Field(None, ge=0, le=1000); pm25: float | None = Field(None, ge=0, le=1000); pm10: float | None = Field(None, ge=0, le=1000)
    co: float | None = Field(None, ge=0, le=500); so2: float | None = Field(None, ge=0, le=2000); no2: float | None = Field(None, ge=0, le=2000)
    temperature: float | None = Field(None, ge=-50, le=60); humidity: float | None = Field(None, ge=0, le=100)
    pressure: float | None = Field(None, ge=800, le=1100); battery: float | None = Field(None, ge=0, le=100)

@app.post("/api/ingest")
def ingest(m: M, x_api_key: str = Header(None)):
    if not x_api_key or KEYS.get(m.device_id) != x_api_key: raise HTTPException(401, "Qurilma autentifikatsiyadan oʻtmadi")
    now = int(time.time()); t = m.timestamp
    if isinstance(t, str):
        try: t = int(datetime.fromisoformat(t.replace("Z", "+00:00")).timestamp())
        except ValueError: raise HTTPException(422, "Notoʻgʻri vaqt formati")
    t = t or now
    if abs(t - now) > 86400: raise HTTPException(422, "Vaqt belgisi haqiqatga mos emas")
    c = db()
    if not c.execute("SELECT 1 FROM stations WHERE device_id=?", (m.device_id,)).fetchone(): raise HTTPException(404, "Stansiya roʻyxatda yoʻq")
    before = c.total_changes; put(c, m.device_id, t, m.model_dump(), 0)
    dup = c.total_changes == before
    if not dup and m.pm25 and m.pm25 > 55 and not c.execute("SELECT 1 FROM alerts WHERE device_id=? AND resolved=0 AND ts>?", (m.device_id, now - 3600)).fetchone():
        c.execute("INSERT INTO alerts(device_id,alert_type,severity,value,threshold,ts) VALUES(?,?,?,?,?,?)", (m.device_id, "PM2.5", "high", m.pm25, 55, now))
    c.commit(); c.close(); return {"status": "duplicate" if dup else "ok"}

@app.get("/api/stream")
async def stream():
    async def g():
        while True:
            yield f"data: {json.dumps(stations('now'))}\n\n"; await asyncio.sleep(5)
    return StreamingResponse(g(), media_type="text/event-stream", headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


DIST = {}

@app.get("/api/districts")
async def districts():
    """Tuman chegaralari: data/districts.geojson boʻlsa oʻshani beradi, boʻlmasa OSM (Nominatim) dan bir marta yuklab keshlaydi."""
    if DIST: return DIST
    path = os.path.join(ROOT, "data", "districts.geojson")
    if os.path.exists(path):
        DIST.update(json.load(open(path, encoding="utf-8"))); return DIST
    c = db(); names = [r["district"] for r in c.execute("SELECT DISTINCT district FROM stations")]; c.close()
    feats = []
    async with httpx.AsyncClient(timeout=30, headers={"User-Agent": "havo-monitoring/1.0"}) as cl:
        for n in names:
            found = False
            for q in (f"{n} tumani, Toshkent", f"{n} district, Tashkent"):
                try:
                    r = await cl.get("https://nominatim.openstreetmap.org/search", params={"q": q, "format": "json", "polygon_geojson": 1, "polygon_threshold": 0.0004, "limit": 5})
                    for it in r.json():
                        g = it.get("geojson")
                        if g and g["type"] in ("Polygon", "MultiPolygon") and 41.1 < float(it["lat"]) < 41.5 and 69.0 < float(it["lon"]) < 69.5:
                            feats.append({"type": "Feature", "properties": {"name": n}, "geometry": g}); found = True; break
                except Exception:
                    pass
                await asyncio.sleep(1.1)
                if found: break
    fc = {"type": "FeatureCollection", "features": feats}
    if len(feats) >= 8:
        json.dump(fc, open(path, "w", encoding="utf-8"), ensure_ascii=False); DIST.update(fc)
    return fc

@app.get("/health")
def health(): return {"ok": True, "demo": DEMO}

app.mount("/static", StaticFiles(directory=os.path.join(ROOT, "static")), name="static")

@app.get("/")
def index(): return FileResponse(os.path.join(ROOT, "static", "index.html"))
