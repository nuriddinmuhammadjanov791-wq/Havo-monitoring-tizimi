import os, re, json, time, math, random, sqlite3, asyncio, statistics
from datetime import datetime, timezone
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

def level(v): return 0 if v <= 15 else 1 if v <= 35.4 else 2 if v <= 55.4 else 3 if v <= 150.4 else 4

V = [((8.5, .5), (20.5, .6)), ((19, .9),), ((23.5, .8), (7, .3)), ((13, .7), (18, .3)), ((8, .9),), ((21.5, .7), (9, .4))]
MF = [1.25, 1.2, .95, .8, .65, .6, .6, .65, .7, .85, 1.0, 1.2]
TM = [0, 2, 9, 15, 21, 27, 30, 28, 22, 14, 6, 1]

GF = {}

def gf(dev):
    if dev not in GF: GF[dev] = [random.Random(dev + g).uniform(.6, 1.6) for g in ("co", "so2", "no2")]
    return GF[dev]

def gen(base, ts, dev=""):
    lt = ts + TZ; h = (lt // 3600) % 24; mo = datetime.fromtimestamp(lt, timezone.utc).month; wd = (lt // 86400 + 3) % 7
    k = (.85 + sum(w * math.exp(-(min(abs(h - c), 24 - abs(h - c)) / 2) ** 2) for c, w in V[sum(map(ord, dev)) % len(V)]))
    k *= MF[mo - 1] * random.Random(f"{dev}{lt // 86400}").uniform(.75, 1.25) * (.88 if wd >= 5 else 1)
    pm = max(3, base * k * random.uniform(.9, 1.1))
    w = math.sin((h - 9) / 24 * 6.283)
    return dict(pm1=round(pm * .65, 1), pm25=round(pm, 1), pm10=round(pm * 1.6, 1), co=round(pm * .035 * gf(dev)[0], 2),
                so2=round(pm * .3 * gf(dev)[1] * (1.4 if mo in (12, 1, 2) else .8), 1), no2=round(pm * .55 * gf(dev)[2], 1), temperature=round(TM[mo - 1] + 5 * w + random.uniform(-.5, .5), 1),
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
    if DEMO:
        now = int(time.time()); old = c.execute("SELECT MIN(ts) m FROM measurements WHERE demo=1").fetchone()["m"]
        nst = c.execute("SELECT COUNT(*) n FROM stations").fetchone()["n"]; nd = c.execute("SELECT COUNT(DISTINCT device_id) n FROM measurements WHERE demo=1").fetchone()["n"]
        if old is None or old > now - 300 * 86400 or nd < nst:
            c.execute("DELETE FROM measurements WHERE demo=1"); rows = []
            for r in c.execute("SELECT device_id,meta FROM stations").fetchall():
                m = json.loads(r["meta"]); end = now - (1200 if m.get("demo_offline") else 0)
                for ts in list(range(end - 365 * 86400, end - 7 * 86400, 3600)) + list(range(end - 7 * 86400, end, 1800)) + [end]:
                    d = gen(m["demo_base"], ts, r["device_id"]); rows.append((r["device_id"], ts, *[d.get(f) for f in FIELDS], 1))
            c.executemany(f"INSERT OR IGNORE INTO measurements(device_id,ts,{','.join(FIELDS)},demo) VALUES(?,?,{','.join('?'*len(FIELDS))},?)", rows)
    c.commit(); c.close()

async def live():
    while True:
        await asyncio.sleep(10)
        if not DEMO: continue
        c = db(); t = int(time.time())
        for r in c.execute("SELECT device_id,meta FROM stations WHERE status='active'").fetchall():
            m = json.loads(r["meta"])
            if not m.get("demo_offline"): put(c, r["device_id"], t // 600 * 600, gen(m["demo_base"], t, r["device_id"]), 1, True)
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
        out.append(dict(device_id=s["device_id"], name=s["name"], district=s["district"], zone=json.loads(s["meta"]).get("zone", "city"), firmware=s["firmware"], installed=s["installed"], lat=s["lat"], lon=s["lon"],
                        online=bool(l) and now - l["ts"] < ONLINE and s["status"] == "active",
                        last_ts=l["ts"] if l else None, latest=l, value=v, level=level(v) if v is not None else None))
    c.close(); return dict(demo=DEMO, now=now, stations=out)

def mean(a): return sum(a) / len(a) if a else 0

BN = {"tun": "tungi (00:00–05:00)", "ertalab": "ertalabki (05:00–10:00)", "kunduzi": "kunduzgi (10:00–17:00)", "kechqurun": "kechki (17:00–23:00)"}
NAMES = ["yaxshi", "oʻrtacha", "nosogʻlom", "juda nosogʻlom", "xavfli"]
CAUSE = {"ertalab": "ertalabki qatnov (tirbandlik) davrida transport oqimi bilan bogʻliq boʻlishi mumkin",
         "kechqurun": "kechki qatnov davrida transport oqimi va maishiy faoliyat bilan bogʻliq boʻlishi mumkin",
         "kunduzi": "kunduzgi qurilish, savdo faoliyati va chang koʻtarilishi bilan bogʻliq boʻlishi mumkin",
         "tun": "tungi yuk transporti, isitish yoki haroratning pastligi (inversiya) bilan bogʻliq boʻlishi mumkin"}

def fmtts(ts): return datetime.fromtimestamp(ts + TZ, timezone.utc).strftime("%d.%m %H:%M")

@app.get("/api/stations/{dev}/stats")
def stats(dev: str, days: int = 7):
    c = db(); now = int(time.time())
    rows = c.execute("SELECT ts,pm25,pm10,temperature t,humidity h FROM measurements WHERE device_id=? AND demo=? AND ts>=? AND pm25 IS NOT NULL ORDER BY ts", (dev, int(DEMO), now - days * 86400)).fetchall()
    ca = {r["device_id"]: r["a"] for r in c.execute("SELECT device_id,AVG(pm25) a FROM measurements WHERE demo=? AND ts>=? AND pm25 IS NOT NULL GROUP BY device_id", (int(DEMO), now - days * 86400)).fetchall()}
    c.close()
    if not rows: raise HTTPException(404, "Maʼlumot yoʻq")
    vals = [r["pm25"] for r in rows]; n = len(vals); pk = max(rows, key=lambda r: r["pm25"])
    prof = [[] for _ in range(24)]; daily = {}
    for r in rows:
        prof[((r["ts"] + TZ) // 3600) % 24].append(r["pm25"]); daily.setdefault((r["ts"] + TZ) // 86400, []).append(r["pm25"])
    hourly = [round(mean(p), 1) for p in prof]
    dl = [(datetime.fromtimestamp(d * 86400, timezone.utc).strftime("%d.%m"), round(mean(v), 1)) for d, v in sorted(daily.items())]
    blocks = {"tun": round(mean(hourly[0:5]), 1), "ertalab": round(mean(hourly[5:10]), 1), "kunduzi": round(mean(hourly[10:17]), 1), "kechqurun": round(mean(hourly[17:23]), 1)}
    thr = sorted(vals)[int(n * .75)]; hi = [r for r in rows if r["pm25"] >= thr]
    g = lambda a, k: [r[k] for r in a if r[k] is not None]
    zn = zones(); grp = zn.get(dev, ("city",))[0] == "green"
    peers = {d: v for d, v in ca.items() if (zn.get(d, ("city",))[0] == "green") == grp}
    avg = mean(vals); city = mean(list(peers.values())); mine = ca.get(dev, avg)
    l24 = [r["pm25"] for r in rows if r["ts"] >= now - 86400]; p24 = [r["pm25"] for r in rows if now - 172800 <= r["ts"] < now - 86400]
    return dict(days=days, n=n, avg=round(avg, 1), avg10=round(mean(g(rows, "pm10")), 1), min=min(vals), max=pk["pm25"], peak_ts=pk["ts"],
                hourly=hourly, top_hour=max(range(24), key=lambda h: hourly[h]),
                peak_hours=sorted(sorted(range(24), key=lambda h: -hourly[h])[:3]),
                trend=round((mean(l24) / mean(p24) - 1) * 100, 1) if l24 and p24 and mean(p24) else None,
                daily=dl, worst_day=max(dl, key=lambda x: x[1]), blocks=blocks, top_block=max(blocks, key=blocks.get),
                ratio=round(mean(g(rows, "pm10")) / avg, 2) if avg else 0, pct_over=round(100 * sum(v > 55 for v in vals) / n),
                temp_peak=round(mean(g(hi, "t")), 1), temp_avg=round(mean(g(rows, "t")), 1),
                hum_peak=round(mean(g(hi, "h")), 1), hum_avg=round(mean(g(rows, "h")), 1),
                city_avg=round(city, 1), vs_city=round((mine / city - 1) * 100) if city else 0,
                rank=1 + sum(1 for v in peers.values() if v > mine), n_st=len(peers), peer="yashil hududlar" if grp else "shahar")

SYS = ("Sen Toshkent shahri havo sifati monitoringi tizimining ekologik tahlilchisisan. Faqat oʻzbek tilida yoz. "
       "Matn FAQAT berilgan statistikaga tayansin va aynan shu stansiyaga xos boʻlsin: raqamlarni (oʻrtacha, maksimum va vaqti, eng yomon soatlar, sutka boʻlaklari, eng iflos kun, shahar oʻrtachasi bilan farq, reyting, PM10/PM2.5 nisbati, harorat va namlik) keltir va ularni sharhla; boshqa stansiyalar uchun mos keladigan umumiy gaplar yozma. "
       "Format (sarlavhalar aynan shunday, alohida qatorda): 'XULOSA:' (oʻlchangan faktlar), 'EHTIMOLIY SABABLAR (tasdiqlanmagan):' (statistikadagi qonuniyatlar va atrofdagi koʻcha/obyektlarga tayanib, ehtiyotkor tilda: 'ehtimol', 'bogʻliq boʻlishi mumkin'), "
       "'TAVSIYA ETILADIGAN CHORALAR:' (Zudlik bilan / Qisqa muddatli / Uzoq muddatli; berilgan koʻcha va obyekt nomlarini ishlat, soatlarni statistikadan ol; masalan transport harakatini vaqtincha cheklash, yoʻl chetidagi sugʻorishni eng yomon soatdan 1–2 soat oldin yoqish, qurilish changini kamaytirish). "
       "Hech qachon sababni tasdiqlangan fakt sifatida yozma. Xavfli kimyoviy moddalar yoki xavfsiz boʻlmagan harakatlarni tavsiya qilma. Sezgir guruhlar uchun xavfsizlik tavsiyasini qoʻsh. 350 soʻzdan oshmasin.")
SYS_CITY = ("Sen Toshkent shahri havo sifati monitoringi tizimining ekologik tahlilchisisan. Faqat oʻzbek tilida yoz. "
            "Berilgan tumanlar reytingi statistikasi asosida eng ifloslangan hududlar haqida xulosa yoz: eng ifloslangan 3 hudud (raqamlar bilan), ularning eng yomon soatlari va sutka boʻlaklari, umumiy qonuniyatlar, PM2.5 > 55 ulushi. "
            "Format: 'XULOSA:', 'EHTIMOLIY SABABLAR (tasdiqlanmagan):', 'TAVSIYA ETILADIGAN CHORALAR:' (har bir iflos hudud uchun berilgan koʻcha va obyektlar boʻyicha aniq choralar: transportni vaqtincha cheklash, yoʻl chetidagi sugʻorish, qurilish changini kamaytirish va hokazo). "
            "Sababni hech qachon tasdiqlangan fakt sifatida yozma. Xavfli yoki kimyoviy usullarni tavsiya qilma. 400 soʻzdan oshmasin.")

def hrs(h):
    g = []
    for x in sorted(h):
        if g and x == g[-1][1] + 1: g[-1][1] = x
        else: g.append([x, x])
    return ", ".join(f"{a:02d}:00–{(b+1)%24:02d}:00" for a, b in g)

def rule_text(s, st, near):
    lv = level(st["avg"]); b = st["blocks"]; tb = st["top_block"]; th = st["top_hour"]; ph = hrs(st["peak_hours"])
    roads = " va ".join(near.get("roads", [])) or "atrofdagi yoʻllar"; objs = ", ".join(near.get("objects", [])) or "atrofdagi obyektlar"
    d = st["vs_city"]; coarse = st["ratio"] >= 1.75
    t = [f"XULOSA:\n- {s['name']} ({s['district']}) stansiyasida {st['days']} kunlik oʻrtacha PM2.5 {st['avg']} µg/m³ ({NAMES[lv]}); maksimum {st['max']} µg/m³ ({fmtts(st['peak_ts'])}).",
         f"- {st['peer'].capitalize()} oʻrtachasidan ({st['city_avg']} µg/m³) {abs(d)}% {'yuqori' if d > 0 else 'past'}; {st['n_st']} ta stansiya ichida {st['rank']}-oʻrinda (1 — eng ifloslangan).",
         f"- Eng yomon soat {th:02d}:00–{(th+1)%24:02d}:00 ({st['hourly'][th]} µg/m³). Sutka boʻlaklari: tun {b['tun']}, ertalab {b['ertalab']}, kunduzi {b['kunduzi']}, kechqurun {b['kechqurun']} µg/m³; eng iflosi — {BN[tb]} boʻlak.",
         f"- Eng iflos kun: {st['worst_day'][0]} ({st['worst_day'][1]} µg/m³). Vaqtning {st['pct_over']}% qismida PM2.5 55 µg/m³ dan yuqori boʻlgan."]
    if st["trend"] is not None: t.append(f"- Oxirgi 24 soat oʻrtachasi oldingi 24 soatga nisbatan {st['trend']:+.0f}% oʻzgargan.")
    t.append(f"\nEHTIMOLIY SABABLAR (tasdiqlanmagan):\n- Eng yuqori qiymatlar {BN[tb]} boʻlakda: bu {CAUSE[tb]}. {roads} va {objs} atrofi shu jihatdan tekshirilishi kerak.")
    t.append(f"- PM10/PM2.5 nisbati {st['ratio']}: " + ("yirik zarrachalar ulushi katta, yoʻl changi va qurilish changi ehtimoli bor." if coarse else "mayda zarrachalar ustun, yonish jarayonlari va transport chiqindilari bilan bogʻliq boʻlishi mumkin."))
    if st["hum_peak"] - st["hum_avg"] >= 3 and st["temp_peak"] < st["temp_avg"] - .3:
        t.append(f"- Eng iflos paytlarda harorat oʻrtachadan past ({st['temp_peak']} va {st['temp_avg']} °C), namlik yuqoriroq ({st['hum_peak']} va {st['hum_avg']}%): havo toʻplanishi (inversiya) rol oʻynagan boʻlishi mumkin.")
    else:
        t.append(f"- Eng iflos paytlarda harorat ({st['temp_peak']} va {st['temp_avg']} °C) va namlik ({st['hum_peak']} va {st['hum_avg']}%) oʻrtachadan sezilarli farq qilmaydi; meteorologik omil aniq koʻrinmayapti (shamol maʼlumoti yoʻq).")
    t.append("- Aniq manba tasdiqlanmagan; qoʻshimcha tekshiruv talab etiladi.")
    t.append(f"\nTAVSIYA ETILADIGAN CHORALAR:\nZudlik bilan:")
    t.append(f"- {roads}da {ph} oraligʻida " + ("ogʻir yuk transportini vaqtincha cheklash." if tb == "tun" else "transport harakatini vaqtincha cheklash yoki yoʻnalishlarni tartibga solish."))
    t.append(f"- Yoʻl chetidagi sugʻorish tizimini {(th-2)%24:02d}:00 dan boshlab vaqtincha ishga tushirish" + (" (yirik zarrachalar koʻp: changni bostirish muhim)." if coarse else "."))
    if lv >= 2: t.append("- Sezgir guruhlarga ochiq havoda uzoq qolmaslikni tavsiya qilish.")
    t.append(f"Qisqa muddatli:\n- {objs} atrofida chang chiqaradigan ishlarni {ph} soatlaridan tashqariga surish.\n- Yoʻllarni nam usulda tozalash va {BN[tb]} boʻlakda qoʻshimcha kuzatuv oʻtkazish.")
    t.append("Uzoq muddatli:\n- " + ("Ogʻir transport yoʻnalishlarini aholi hududidan chetlashtirish, " if tb == "tun" else "Jamoat transportini kuchaytirish va tirbandlikni kamaytirish, ") + "yashil toʻsiqlar barpo etish, qurilish va chiqindi changini doimiy nazorat qilish.")
    return "\n".join(t)

def city_rule(items, gavg=None):
    top = items[:3]; over = [x for x in items if x["st"]["avg"] > 55]
    cnt = {}
    for x in top:
        for h in x["st"]["peak_hours"]: cnt[h] = cnt.get(h, 0) + 1
    common = sorted(sorted(cnt, key=lambda h: -cnt[h])[:3])
    t = ["XULOSA:", f"- Shahar boʻyicha oʻrtacha PM2.5: {top and round(mean([x['st']['avg'] for x in items]),1)} µg/m³. Nosogʻlom darajadan (55 µg/m³) yuqori hududlar: {len(over)} ta."]
    for i, x in enumerate(top):
        st = x["st"]; t.append(f"- {i+1}-oʻrin {x['name']}: oʻrtacha {st['avg']}, maksimum {st['max']} µg/m³ ({fmtts(st['peak_ts'])}); eng yomon soat {st['top_hour']:02d}:00; eng iflos boʻlak — {BN[st['top_block']]}; vaqtning {st['pct_over']}% qismida norma oshgan.")
    t.append(f"- Eng iflos hududlarda umumiy yomon soatlar: {hrs(common)}.")
    if gavg is not None:
        cm = mean([x["st"]["avg"] for x in items]); t.append(f"- Yashil hududlarda oʻrtacha PM2.5 {gavg} µg/m³: shahar hududlaridan {abs(round((gavg / cm - 1) * 100))}% {'past' if gavg < cm else 'yuqori'}.")
    t.append("\nEHTIMOLIY SABABLAR (tasdiqlanmagan):")
    for x in top: t.append(f"- {x['name']}: {CAUSE[x['st']['top_block']]} ({' va '.join(x['near'].get('roads', [])) or 'atrofdagi yoʻllar'}).")
    t.append("- Manbalar tasdiqlanmagan; qoʻshimcha tekshiruv talab etiladi.")
    t.append("\nTAVSIYA ETILADIGAN CHORALAR:")
    for x in top:
        st = x["st"]; roads = " va ".join(x["near"].get("roads", [])) or "atrofdagi yoʻllar"
        t.append(f"- {x['name']}: {roads}da {hrs(st['peak_hours'][:2])} oraligʻida transportni vaqtincha cheklash; yoʻl chetidagi sugʻorishni {(st['top_hour']-2)%24:02d}:00 dan yoqish; {', '.join(x['near'].get('objects', [])[:2]) or 'atrofdagi obyektlar'} atrofida chang chiqaradigan ishlarni shu soatlardan tashqariga surish.")
    t.append("- Shahar miqyosida: sezgir guruhlarga ogohlantirish, jamoat transportini kuchaytirish, yashil toʻsiqlar va qurilish changini nazorat qilish.")
    return "\n".join(t)

GEM = {"models": [], "ts": 0}
CACHE = {}

async def gemini(gk, ctx, system):
    """Barqaror (preview emas) flash modellarni yangisidan boshlab sinaydi; limit yoki topilmasa keyingisiga oʻtadi. (matn, xato) qaytaradi."""
    base = "https://generativelanguage.googleapis.com/v1beta"; h = {"x-goog-api-key": gk}; errs = []
    ver = lambda n: float((re.search(r"gemini-(\d+(?:\.\d+)?)", n) or [0, 0])[1])
    try:
        t0 = time.time()
        async with httpx.AsyncClient(timeout=25) as cl:
            if time.time() - GEM["ts"] > 3600:
                names = []
                try:
                    r = await cl.get(f"{base}/models?pageSize=200", headers=h)
                    for m in r.json().get("models", []):
                        n = m["name"].split("/")[-1]
                        if "generateContent" in m.get("supportedGenerationMethods", []) and "flash" in n and not any(x in n for x in ("image", "tts", "live", "audio", "thinking", "exp", "embed", "omni", "robotics", "computer")):
                            names.append(n)
                except Exception:
                    pass
                key = lambda n: ("lite" in n, -ver(n), n)
                GEM.update(models=sorted([n for n in names if "preview" not in n], key=key)[:8] + sorted([n for n in names if "preview" in n], key=key)[:2], ts=time.time())
            cands = list(dict.fromkeys([m for m in [os.getenv("GEMINI_MODEL")] + GEM["models"] + ["gemini-flash-latest"] if m]))[:10]
            for mdl in cands:
                if time.time() - t0 > 70: errs.append("vaqt tugadi"); break
                try:
                  r = await cl.post(f"{base}/models/{mdl}:generateContent", headers=h,
                                  json={"systemInstruction": {"parts": [{"text": system}]},
                                        "contents": [{"role": "user", "parts": [{"text": json.dumps(ctx, ensure_ascii=False)}]}]})
                except Exception as e:
                    errs.append(f"{mdl}: {type(e).__name__}"); continue
                if r.status_code == 200:
                    try: return r.json()["candidates"][0]["content"]["parts"][0]["text"], None
                    except Exception: errs.append(f"{mdl}: boʻsh javob"); continue
                errs.append(f"{mdl}: {r.status_code}")
                if r.status_code in (400, 401, 403) and "API key" in r.text:
                    return None, f"{mdl}: {r.status_code} kalit notoʻgʻri yoki ruxsat yoʻq"
            if not cands: errs.append("mos model topilmadi")
    except Exception as e:
        errs.append(f"ulanish xatosi: {e}")
    return None, "; ".join(errs[:6]) or "javob olinmadi"

async def claude(k, ctx, system):
    try:
        async with httpx.AsyncClient(timeout=40) as cl:
            r = await cl.post("https://api.anthropic.com/v1/messages", headers={"x-api-key": k, "anthropic-version": "2023-06-01"},
                              json={"model": os.getenv("AI_MODEL", "claude-sonnet-4-6"), "max_tokens": 1200, "system": system,
                                    "messages": [{"role": "user", "content": json.dumps(ctx, ensure_ascii=False)}]})
        return r.json()["content"][0]["text"], None
    except Exception as e:
        return None, f"Claude: {e}"

FAILS = {}

async def run_ai(key, ctx, system, fallback):
    if key in CACHE: return CACHE[key]
    if key in FAILS and time.time() - FAILS[key][0] < 120: return FAILS[key][1]
    k, gk = os.getenv("ANTHROPIC_API_KEY"), os.getenv("GEMINI_API_KEY"); text, note = None, None
    if gk: text, note = await gemini(gk, ctx, system)
    if not text and k: text, note = await claude(k, ctx, system)
    if not gk and not k: note = "AI kaliti (GEMINI_API_KEY) kiritilmagan"
    res = dict(text=text or fallback(), source="ai" if text else "rule", note=None if text else note, demo=DEMO)
    if text or not (gk or k): CACHE[key] = res
    else: FAILS[key] = (time.time(), res)
    return res

@app.get("/api/stations/{dev}/ai")
async def ai(dev: str, days: int = 7):
    st = stats(dev, days); c = db()
    s = c.execute("SELECT * FROM stations WHERE device_id=?", (dev,)).fetchone(); c.close()
    if not s: raise HTTPException(404, "Stansiya topilmadi")
    near = json.loads(s["meta"]).get("nearby", {})
    ctx = dict(stansiya=s["name"], tuman=s["district"], atrof=near, statistika=st)
    return await run_ai((dev, days, int(time.time() // 900)), ctx, SYS, lambda: rule_text(s, st, near))

def city_items(days):
    c = db(); rows = c.execute("SELECT device_id,name,meta FROM stations").fetchall(); c.close(); out = []
    for r in rows:
        if json.loads(r["meta"]).get("zone") == "green": continue
        try: out.append(dict(name=r["name"], near=json.loads(r["meta"]).get("nearby", {}), st=stats(r["device_id"], days)))
        except HTTPException: pass
    return sorted(out, key=lambda x: -x["st"]["avg"])

@app.get("/api/city/ai")
async def city_ai(days: int = 7):
    items = city_items(days)
    if not items: raise HTTPException(404, "Maʼlumot yoʻq")
    ctx = dict(davr_kun=days, tumanlar_reytingi=[dict(oʻrin=i + 1, hudud=x["name"], atrof=x["near"], statistika={k: x["st"][k] for k in ("avg", "max", "peak_hours", "top_hour", "top_block", "blocks", "pct_over", "ratio", "trend", "vs_city")}) for i, x in enumerate(items)])
    gl = []
    for d, v in zones().items():
        if v[0] == "green":
            try: gl.append(stats(d, days)["avg"])
            except HTTPException: pass
    gavg = round(mean(gl), 1) if gl else None; ctx["yashil_hududlar_ortacha_pm25"] = gavg
    return await run_ai(("city", days, int(time.time() // 900)), ctx, SYS_CITY, lambda: city_rule(items, gavg))


PARAMS = {"pm25": "PM2.5", "pm10": "PM10", "pm1": "PM1", "co": "CO", "so2": "SO₂", "no2": "NO₂", "temperature": "Harorat", "humidity": "Namlik", "pressure": "Bosim"}
UNITS = {"pm25": "µg/m³", "pm10": "µg/m³", "pm1": "µg/m³", "co": "mg/m³", "so2": "µg/m³", "no2": "µg/m³", "temperature": "°C", "humidity": "%", "pressure": "hPa"}
# JSST (WHO) 2021 havo sifati yoʻriqnomasi: 24 soatlik va yillik qiymatlar
STD = {"pm25": ("PM2.5", "µg/m³", 15, 5), "pm10": ("PM10", "µg/m³", 45, 15), "no2": ("NO₂", "µg/m³", 25, 10), "so2": ("SO₂", "µg/m³", 40, None), "co": ("CO", "mg/m³", 4, None)}
POL = ["pm25", "pm10", "no2", "so2", "co"]
WDN = ["Dushanba", "Seshanba", "Chorshanba", "Payshanba", "Juma", "Shanba", "Yakshanba"]

def zones():
    c = db(); z = {r["device_id"]: (json.loads(r["meta"]).get("zone", "city"), r["name"]) for r in c.execute("SELECT device_id,name,meta FROM stations")}; c.close(); return z

def scope_info(scope):
    z = zones()
    if scope == "city": return [d for d, v in z.items() if v[0] != "green"], "Butun Toshkent (yashil hududlarsiz)"
    if scope == "green": return [d for d, v in z.items() if v[0] == "green"], "Yashil hududlar"
    if scope in z: return [scope], z[scope][1]
    return [], ""

def pm_avg(c, ids, since, until=None):
    if not ids: return None
    q = f"SELECT AVG(pm25) a FROM measurements WHERE demo=? AND ts>=? AND device_id IN ({','.join('?'*len(ids))})" + (" AND ts<?" if until else "")
    return c.execute(q, (int(DEMO), since, *ids) + ((until,) if until else ())).fetchone()["a"]

@app.get("/api/analytics")
def analytics(scope: str = "city", days: int = 7, param: str = "pm25"):
    if param not in PARAMS: raise HTTPException(400, "Parametr notoʻgʻri")
    ids, name = scope_info(scope)
    if not ids: raise HTTPException(404, "Hudud topilmadi")
    days = max(1, min(days, 366)); now = int(time.time()); since = now - days * 86400
    ph = ",".join("?" * len(ids)); c = db(); dm = int(DEMO)
    W = f"demo=? AND ts>=? AND device_id IN ({ph}) AND {param} IS NOT NULL"; A = (dm, since, *ids)
    fmt = "%d.%m %H:00" if days <= 2 else "%Y-%m-%d" if days <= 45 else "%Y-%m"
    ser = [[r[0], round(r[1], 2), round(r[2], 2)] for r in c.execute(f"SELECT strftime(?,ts+{TZ},'unixepoch') b,AVG({param}),MAX({param}) FROM measurements WHERE {W} GROUP BY b ORDER BY b", (fmt, *A))]
    hr = [None] * 24
    for h, a in c.execute(f"SELECT ((ts+{TZ})/3600)%24,AVG({param}) FROM measurements WHERE {W} GROUP BY 1", A): hr[h] = round(a, 2)
    heat = [[None] * 24 for _ in range(7)]
    for w, h, a in c.execute(f"SELECT ((ts+{TZ})/86400+3)%7,((ts+{TZ})/3600)%24,AVG({param}) FROM measurements WHERE {W} GROUP BY 1,2", A): heat[w][h] = round(a, 2)
    vals = [r[0] for r in c.execute(f"SELECT {param} FROM measurements WHERE {W}", A)]
    if not vals: raise HTTPException(404, "Maʼlumot yoʻq")
    sv = sorted(vals); n = len(sv); avg = sum(sv) / n
    stt = dict(n=n, min=round(sv[0], 2), avg=round(avg, 2), median=round(sv[n // 2], 2), p95=round(sv[min(n - 1, int(n * .95))], 2), max=round(sv[-1], 2), std=round(statistics.pstdev(sv), 2))
    pk = c.execute(f"SELECT ts FROM measurements WHERE {W} ORDER BY {param} DESC LIMIT 1", A).fetchone()["ts"]
    lo, hi = sv[0], sv[-1]; step = (hi - lo) / 8 or 1; bins = [0] * 8
    for v in vals: bins[min(7, int((v - lo) / step))] += 1
    prev = c.execute(f"SELECT AVG({param}) a FROM measurements WHERE demo=? AND ts>=? AND ts<? AND device_id IN ({ph}) AND {param} IS NOT NULL", (dm, since - days * 86400, since, *ids)).fetchone()["a"]
    dly = c.execute(f"SELECT (ts+{TZ})/86400 d,AVG(pm25),AVG(pm10),AVG(no2),AVG(so2),AVG(co) FROM measurements WHERE demo=? AND ts>=? AND device_id IN ({ph}) GROUP BY d", (dm, since, *ids)).fetchall()
    mrow = c.execute(f"SELECT AVG(pm25),AVG(pm10),AVG(no2),AVG(so2),AVG(co) FROM measurements WHERE demo=? AND ts>=? AND device_id IN ({ph})", (dm, since, *ids)).fetchone()
    nd = len(dly); pol = []; ratios = {}
    for i, k in enumerate(POL):
        mv = mrow[i]
        if mv is None: continue
        nm, un, w24, wy = STD[k]; ratios[k] = mv / w24
        pol.append(dict(k=k, name=nm, unit=un, mean=round(mv, 2), who24=w24, whoyear=wy, ratio=round(mv / w24, 2), year_ratio=round(mv / wy, 2) if wy else None,
                        days_over=sum(1 for r in dly if r[i + 1] is not None and r[i + 1] > w24), days_total=nd))
    tot = sum(ratios.values()) or 1
    for p_ in pol: p_["share"] = round(100 * ratios[p_["k"]] / tot, 1)
    cats = [0] * 5
    for r in dly:
        if r[1] is not None: cats[level(r[1])] += 1
    wd = max(dly, key=lambda r: r[1] or 0)
    wk = [round(mean([x for x in row if x is not None]), 2) for row in heat]
    city_ids, _ = scope_info("city"); gr_ids, _ = scope_info("green")
    ca, ga = pm_avg(c, city_ids, since), pm_avg(c, gr_ids, since); c.close()
    return dict(hudud=name, scope=scope, days=days, param=param, name=PARAMS[param], unit=UNITS[param], bucket=fmt, series=ser, hourly=hr, weekday=wk, heat=heat,
                stats=stt, peak=fmtts(pk), trend=round((avg / prev - 1) * 100, 1) if prev else None, hist=dict(edges=[round(lo + i * step, 1) for i in range(9)], counts=bins),
                pollutants=pol, dominant=max(ratios, key=ratios.get) if ratios else None, categories_days=cats,
                worst_day=[datetime.fromtimestamp(wd[0] * 86400, timezone.utc).strftime("%d.%m.%Y"), round(wd[1], 1)],
                top_hour=max(range(24), key=lambda h: hr[h] if hr[h] is not None else -1), compare=dict(city=round(ca, 1) if ca else None, green=round(ga, 1) if ga else None),
                standards={k: dict(name=v[0], unit=v[1], who24=v[2], whoyear=v[3]) for k, v in STD.items()})

@app.get("/api/regions")
def regions(days: int = 30):
    days = max(1, min(days, 366)); now = int(time.time()); since = now - days * 86400; dm = int(DEMO); c = db()
    st = {r["device_id"]: r for r in c.execute("SELECT device_id,name,district,meta FROM stations")}
    prev = {r[0]: r[1] for r in c.execute("SELECT device_id,AVG(pm25) FROM measurements WHERE demo=? AND ts>=? AND ts<? GROUP BY device_id", (dm, since - days * 86400, since))}
    over = {r[0]: r[1] for r in c.execute(f"SELECT device_id,100.0*SUM(da>15)/COUNT(*) FROM (SELECT device_id,AVG(pm25) da FROM measurements WHERE demo=? AND ts>=? GROUP BY device_id,(ts+{TZ})/86400) GROUP BY device_id", (dm, since))}
    items = []
    for r in c.execute("SELECT device_id,AVG(pm25),AVG(pm10),MAX(pm25),AVG(no2),AVG(so2),AVG(co) FROM measurements WHERE demo=? AND ts>=? GROUP BY device_id", (dm, since)):
        s_ = st.get(r[0])
        if not s_ or r[1] is None: continue
        pv = prev.get(r[0])
        items.append(dict(device_id=r[0], name=s_["name"], district=s_["district"], zone=json.loads(s_["meta"]).get("zone", "city"), pm25=r[1], pm10=r[2], max=r[3],
                          ratio=round(r[1] / 15, 2), level=level(r[1]), trend=round((r[1] / pv - 1) * 100, 1) if pv else None, pct_over=round(over.get(r[0], 0))))
    ci, _ = scope_info("city"); gi, _ = scope_info("green"); g = dict(city=pm_avg(c, ci, since), green=pm_avg(c, gi, since)); c.close()
    return dict(days=days, items=sorted(items, key=lambda x: -x["pm25"]), groups=g)

@app.get("/api/stations/{dev}/series")
def series(dev: str, hours: int = 24):
    hours = max(1, min(hours, 720)); since = int(time.time()) - hours * 3600; c = db()
    cols = "pm1,pm25,pm10,temperature,humidity,pressure"
    if hours <= 48: q = f"SELECT ts,{cols} FROM measurements WHERE device_id=? AND demo=? AND ts>=? ORDER BY ts"
    else: q = "SELECT MIN(ts) ts," + ",".join(f"AVG({k}) {k}" for k in cols.split(",")) + " FROM measurements WHERE device_id=? AND demo=? AND ts>=? GROUP BY ts/3600 ORDER BY ts"
    out = [dict(r) for r in c.execute(q, (dev, int(DEMO), since))]; c.close()
    for r in out:
        for k in cols.split(","):
            if r[k] is not None: r[k] = round(r[k], 1)
    return out

SYS_SUM = ("Sen Toshkent shahri havo sifati monitoringi tizimining ekologik tahlilchisisan. Faqat oʻzbek tilida yoz. Berilgan statistika (hudud, davr, PM2.5 oʻrtachasi va maksimumi, JSST 2021 yoʻriqnomasi bilan solishtirish, zararli moddalar ulushi, kunlar kategoriyalari, tendensiya, eng yomon soat va hafta kuni, yashil hududlar bilan taqqoslash, yillik davrda oylar) asosida UMUMIY XULOSA yoz. "
           "Raqamlarni keltir va sharhla; standartga (JSST 24 soatlik: PM2.5 15, PM10 45, NO₂ 25, SO₂ 40 µg/m³, CO 4 mg/m³) nisbatan aniq ayt. Format: 'XULOSA:', 'EHTIMOLIY SABABLAR (tasdiqlanmagan):', 'TAVSIYA ETILADIGAN CHORALAR:'. "
           "Sababni hech qachon tasdiqlangan fakt sifatida yozma. Xavfli kimyoviy usullarni tavsiya qilma. Demo maʼlumot boʻlsa, buni eslat. 380 soʻzdan oshmasin.")

def sum_rule(a):
    days = a["days"]; per = {7: "haftalik", 30: "oylik", 365: "yillik"}.get(days, f"{days} kunlik"); s = a["stats"]; lv = level(s["avg"]); pol = {p["k"]: p for p in a["pollutants"]}
    d = pol["pm25"]; cats = a["categories_days"]; nd = max(1, sum(cats)); top = max(a["pollutants"], key=lambda p: p["share"])
    others = ", ".join(f"{p['name']} {p['share']}%" for p in sorted(a["pollutants"], key=lambda p: -p["share"]))
    t = [f"XULOSA:\n- {a['hudud']}: {per} davrda oʻrtacha PM2.5 {s['avg']} µg/m³ ({NAMES[lv]}); JSST 24 soatlik yoʻriqnomasidan (15 µg/m³) {d['ratio']} marta yuqori. Maksimum {s['max']} µg/m³ ({a['peak']}), 95-persentil {s['p95']}.",
         f"- Kunlarning {round(100*d['days_over']/nd)}% ida ({d['days_over']}/{nd}) kunlik oʻrtacha PM2.5 JSST me'yoridan oshgan. Kategoriyalar (kun): yaxshi {cats[0]}, oʻrtacha {cats[1]}, nosogʻlom {cats[2]}, juda nosogʻlom {cats[3]}, xavfli {cats[4]}.",
         f"- Zararli moddalar taʼsiri ulushi (me'yordan oshish koeffitsiyenti boʻyicha): {others}. Eng katta taʼsir — {top['name']} ({top['share']}%, me'yordan {top['ratio']} marta).",
         f"- Eng iflos kun: {a['worst_day'][0]} ({a['worst_day'][1]} µg/m³). Eng yomon soat: {a['top_hour']:02d}:00; eng iflos hafta kuni: {WDN[max(range(7), key=lambda i: a['weekday'][i])]}."]
    if a["trend"] is not None: t.append(f"- Oldingi shunday davrga nisbatan PM2.5 {a['trend']:+.0f}% oʻzgargan.")
    if days >= 90 and len(a["series"]) >= 3:
        sr = sorted(a["series"], key=lambda x: x[1]); t.append(f"- Eng iflos oy: {sr[-1][0]} ({sr[-1][1]} µg/m³), eng toza oy: {sr[0][0]} ({sr[0][1]} µg/m³).")
    cp = a["compare"]
    if a["scope"] == "city" and cp["city"] and cp["green"]:
        t.append(f"- Yashil hududlarda PM2.5 {cp['green']} µg/m³ — shahar hududlaridan {abs(round((cp['green']/cp['city']-1)*100))}% {'past' if cp['green'] < cp['city'] else 'yuqori'}.")
    why = {"pm25": "mayda zarrachalar koʻpligi transport va yonish jarayonlari (isitish, chiqindi yoqish) bilan bogʻliq boʻlishi mumkin",
           "pm10": "yirik zarrachalar yoʻl changi, qurilish va ochiq maydonlardan chang koʻtarilishi bilan bogʻliq boʻlishi mumkin",
           "no2": "azot dioksidi transport oqimi va yonish bilan bogʻliq boʻlishi mumkin",
           "so2": "oltingugurt dioksidi yonilgʻi yoqish va sanoat bilan bogʻliq boʻlishi mumkin",
           "co": "uglerod oksidi toʻliq yonmagan yonilgʻi va tirbandlik bilan bogʻliq boʻlishi mumkin"}
    t.append(f"\nEHTIMOLIY SABABLAR (tasdiqlanmagan):\n- Eng katta ulush {top['name']}: {why[top['k']]}.\n- Eng yomon soat {a['top_hour']:02d}:00 atrofida: shu vaqtdagi faoliyat (qatnov, qurilish) tekshirilishi kerak."
             + ("\n- Sovuq oylarda koʻrsatkichlar yuqori boʻlsa, isitish va havo toʻplanishi (inversiya) rol oʻynashi mumkin." if days >= 90 else "")
             + "\n- Aniq manba tasdiqlanmagan; qoʻshimcha tekshiruv talab etiladi.")
    t.append(f"\nTAVSIYA ETILADIGAN CHORALAR:\n- Zudlik bilan: {a['top_hour']:02d}:00 atrofida transport oqimini tartibga solish va yoʻl chetidagi sugʻorishni 1–2 soat oldin yoqish.\n- Qisqa muddatli: qurilish va chang chiqaradigan ishlarni yomon soatlardan tashqariga surish; sezgir guruhlarga ogohlantirish.\n- Uzoq muddatli: jamoat transportini kuchaytirish, yashil hududlarni kengaytirish, chiqindi va qurilish changini nazorat qilish."
             + ("\n- (Maʼlumot demo, haqiqiy oʻlchovlar emas.)" if DEMO else ""))
    return "\n".join(t)

@app.get("/api/analytics/ai")
async def analytics_ai(scope: str = "city", days: int = 7):
    a = analytics(scope, days, "pm25")
    ctx = {k: a[k] for k in ("hudud", "days", "stats", "peak", "trend", "pollutants", "dominant", "categories_days", "worst_day", "top_hour", "weekday", "compare", "standards")}
    ctx["davr_qatorlari"] = a["series"][-40:]; ctx["demo_maʼlumot"] = DEMO
    return await run_ai(("sum", scope, days, int(time.time() // 900)), ctx, SYS_SUM, lambda: sum_rule(a))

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
