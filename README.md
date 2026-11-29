# Toshkent havo sifati monitoringi

FastAPI + SQLite + Leaflet. Bitta konteyner, tashqi xizmatlarsiz ishlaydi (xarita plitkalari OpenStreetMap/Esri dan yuklanadi, foydalanuvchi brauzerida internet kerak).

## Mahalliy ishga tushirish
```
pip install -r requirements.txt
cp .env.example .env
uvicorn app.main:app --reload
```
Brauzerda: http://localhost:8000

## Boshqa serverga koʻchirish
**Docker (VPS):** `docker compose up -d --build` — maʼlumotlar `./data` papkasida saqlanadi (shuni zaxiralang).
HTTPS uchun Nginx/Caddy ni 8000-portga ulang (SSE uchun `proxy_buffering off`).

**Render/Railway:** GitHubga yuklang → Web Service → Build: `pip install -r requirements.txt`,
Start: `uvicorn app.main:app --host 0.0.0.0 --port $PORT`. Muhit oʻzgaruvchilarini `.env.example` dagidek kiriting.
Bepul rejada disk oʻchib ketadi: doimiy maʼlumot uchun Disk/Volume ulang yoki bazani PostgreSQL ga almashtiring (SQL `app/main.py` dagi `db()`/`put()` da jamlangan).

## Muhit oʻzgaruvchilari
- `DEMO_MODE=true` — demo maʼlumot (DEMO belgisi bilan). Haqiqiy ESP32 uchun `false` qiling: demo va haqiqiy maʼlumot aralashmaydi.
- `DEVICE_KEYS` — qurilma kalitlari JSON: `{"CHR-001":"uzoq-maxfiy-kalit"}`
- `ANTHROPIC_API_KEY` — toʻliq AI tahlil (boʻlmasa qoidalarga asoslangan tahlil). `AI_MODEL` — model nomi.

## ESP32 dan maʼlumot yuborish
```
curl -X POST https://SAYT/api/ingest -H "Content-Type: application/json" -H "X-API-Key: uzoq-maxfiy-kalit" \
 -d '{"device_id":"CHR-001","pm1":12.4,"pm25":18.7,"pm10":29.2,"temperature":24.6,"humidity":48.2,"pressure":1008.4,"battery":87}'
```
`timestamp` (epoch yoki ISO) ixtiyoriy. Notoʻgʻri qiymatlar rad etiladi, takroriy yozuv eʼtiborga olinmaydi.

## Stansiyalarni oʻzgartirish
`stations.json`: nom, koordinata va `nearby` (atrofdagi koʻcha/obyektlar — AI xulosa shularga tayanadi). Hozirgi `nearby` va koordinatalar taxminiy: haqiqiy joylashuvga qarab tahrirlang. Yangi stansiya qoʻshgach `data/app.db` ni oʻchirib qayta ishga tushiring (yoki jadvalga qoʻshing).

## Tuman chegaralari
Birinchi ochilganda server chegaralarni OpenStreetMap (Nominatim) dan yuklab `data/districts.geojson` ga saqlaydi (taxminan 20–30 soniya, faqat bir marta). Agar yuklanmasa, oʻz GeoJSON faylingizni `data/districts.geojson` nomi bilan qoʻying: har bir Feature `properties.name` maydonida stansiyalardagi tuman nomi (masalan `Chorsu` emas, `Shayxontohur`) boʻlishi kerak.

## Render ga joylash (qisqa)
1. Loyihani GitHub repozitoriyga yuklang (`.env` yuklanmaydi — `.gitignore` himoya qiladi).
2. render.com → New → Blueprint (yoki Web Service) → repozitoriyni tanlang; `render.yaml` hamma sozlamani oʻzi oladi.
3. `ANTHROPIC_API_KEY` va `DEVICE_KEYS` ni Environment boʻlimida kiriting.
4. Deploy tugagach `https://nomi.onrender.com` havolasi chiqadi.
5. Bepul reja 15 daqiqa soʻrov boʻlmasa uxlaydi: UptimeRobot da `/health` manziliga har 5 daqiqada ping qoʻying.
6. Muhim: bepul rejada fayl tizimi doimiy emas — qayta ishga tushganda baza tozalanadi. Demo uchun muammo yoʻq (demo maʼlumot qayta yaratiladi), lekin haqiqiy ESP32 maʼlumotlari uchun doimiy disk yoki tashqi baza kerak.
