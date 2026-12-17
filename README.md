# Telegram Username Scanner — Web

Antarmuka web dan backend FastAPI untuk `telegram-username-scanner`, dirancang agar **scan tetap berjalan di background walau tab web ditutup** tanpa harus menyewa VPS tradisional.

## Arsitektur Tanpa VPS

1. **Frontend Web** (`telegram-scanner-web.html`) — deploy statis gratis ke Cloudflare Pages atau Vercel.
2. **Backend API + Worker** (`api.py` + `scanner.py` + `db.py`) — jalankan di container Python *always-on* (Pterodactyl, Railway, Koyeb, Fly.io).
3. **Sesi Worker Portabel** (`StringSession`) — disimpan di environment variable `WORKER_STRING_SESSION` / `WORKER_STRING_SESSIONS` sehingga login worker tidak hilang saat container *restart*.

## Cara Menjalankan

1. Salin `scanner.py` dan `db.py` dari repo asli `obsveiled/telegram-username-scanner` ke folder root repo ini.
2. Instal dependensi:
   ```bash
   pip install -r requirements-web.txt
   ```
3. Salin `.env.example` menjadi `.env`, lalu isi `API_ID`, `API_HASH`, dan `OWNER_ID`.
4. Hasilkan `StringSession` akun worker secara lokal:
   ```bash
   python gen_string_session.py
   ```
   Masukkan hasilnya ke `WORKER_STRING_SESSION` (atau format JSON di `WORKER_STRING_SESSIONS`).
5. Jalankan server API:
   ```bash
   uvicorn api:app --host 0.0.0.0 --port 8000
   ```

## Endpoint Utama

- `GET /api/health` — status server dan jumlah worker siap
- `GET /api/workers` — status akun worker & countdown `FloodWait`
- `GET /api/scans` — daftar antrean & riwayat scan
- `POST /api/scans` — masukkan kata dasar ke antrean background
- `POST /api/scans/{scan_id}/skip` — pindahkan target ke belakang antrean
- `POST /api/scans/{scan_id}/cancel` — batalkan target aktif
- `GET /api/results` — filter hasil (`tersedia`, `dipakai`, `diblokir/invalid`)
- `GET /api/results/export` — export hasil ke CSV
