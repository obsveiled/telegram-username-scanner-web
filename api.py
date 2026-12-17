"""
FastAPI backend untuk Telegram Username Scanner (tanpa VPS tradisional).
Bisa dijalankan di container Python always-on (Pterodactyl, Railway, Koyeb, Fly.io)
sementara frontend web di-host gratis di Cloudflare Pages / Vercel.

Menjalankan secara lokal:
    uvicorn api:app --host 0.0.0.0 --port 8000
"""

from __future__ import annotations

import json
import logging
import os
import re
import sqlite3
import time
from contextlib import asynccontextmanager
from io import StringIO
import csv
from typing import Optional

from dotenv import load_dotenv
from fastapi import Depends, FastAPI, Header, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, StreamingResponse
from pydantic import BaseModel, Field
from telethon import TelegramClient
from telethon.sessions import StringSession

import db
from scanner import (
    API_HASH,
    API_ID,
    LABEL,
    ORDER,
    Akun,
    Pool,
    Tugas,
    kandidat,
    valid,
)

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger("scanner-api")

# ---------- Konfigurasi Environment ----------
WEB_API_KEY = os.getenv("WEB_API_KEY", "").strip()
ALLOWED_ORIGINS = [
    o.strip() for o in os.getenv("ALLOWED_ORIGINS", "*").split(",") if o.strip()
]
WEB_USER_ID = int(os.getenv("OWNER_ID", "0") or 0)

# Simpan pool aktif di level modul
pool: Optional[Pool] = None


def enable_sqlite_wal() -> None:
    """Aktifkan WAL mode agar baca/tulis API dan worker tidak saling mengunci."""
    conn = sqlite3.connect(db.DB)
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        conn.commit()
    finally:
        conn.close()


# ---------- Autentikasi Ringan (Opsional) ----------
def verify_api_key(x_api_key: Optional[str] = Header(default=None)) -> None:
    if not WEB_API_KEY:
        return
    if x_api_key != WEB_API_KEY:
        raise HTTPException(status_code=401, detail="API key tidak valid.")


# ---------- Callback dari Pool ----------
async def on_hasil(t: Tugas, status: str) -> None:
    db.tambah_hasil(t.scan_id, t.kategori, t.username, status)
    log.info("[scan:%s] @%s (%s) -> %s", t.scan_id, t.username, t.kategori, status)


async def on_selesai(scan_id: int) -> None:
    s = db.get_scan(scan_id)
    if s and s["status"] != "dibatalkan":
        db.set_status(scan_id, "selesai")
    log.info("[scan:%s] selesai", scan_id)


async def on_info(teks: str) -> None:
    log.warning("INFO WORKER: %s", teks)


# ---------- Loader Worker (StringSession + fallback .session DB) ----------
def _parse_env_workers() -> list[dict]:
    """
    Format WORKER_STRING_SESSIONS di .env / panel hosting:
    JSON list:
      [{"nama":"Alpha","scope":"public","session":"1BVtsOHQ..."}]
    Atau jika hanya 1 worker:
      WORKER_STRING_SESSION=1BVtsOHQ...
    """
    workers: list[dict] = []
    raw_json = os.getenv("WORKER_STRING_SESSIONS", "").strip()
    if raw_json:
        try:
            data = json.loads(raw_json)
            if isinstance(data, list):
                for idx, item in enumerate(data, start=1):
                    sess = str(item.get("session", "")).strip()
                    if not sess:
                        continue
                    workers.append(
                        {
                            "id": 1000 + idx,
                            "nama": item.get("nama") or f"Worker-{idx}",
                            "scope": item.get("scope", "public"),
                            "session": sess,
                        }
                    )
        except json.JSONDecodeError:
            log.error("WORKER_STRING_SESSIONS bukan JSON valid.")

    single = os.getenv("WORKER_STRING_SESSION", "").strip()
    if single and not workers:
        workers.append(
            {
                "id": 1001,
                "nama": os.getenv("WORKER_NAME", "Worker-1"),
                "scope": os.getenv("WORKER_SCOPE", "public"),
                "session": single,
            }
        )
    return workers


async def _load_workers(target_pool: Pool) -> None:
    loaded = 0

    # 1. Prioritas utama: StringSession dari env (aman di container tanpa disk persisten)
    for w in _parse_env_workers():
        akun = Akun(w["id"], w["nama"], f"env:{w['id']}", w["scope"])
        client = TelegramClient(StringSession(w["session"]), API_ID, API_HASH)
        try:
            await client.connect()
            if not await client.is_user_authorized():
                await client.disconnect()
                log.error("StringSession worker '%s' tidak terotorisasi.", w["nama"])
                continue
            await akun.mulai(client=client)
            await target_pool.tambah(akun)
            loaded += 1
            log.info("Worker '%s' (%s) aktif via StringSession.", w["nama"], w["scope"])
        except Exception as exc:
            try:
                await client.disconnect()
            except Exception:
                pass
            log.error("Gagal memuat StringSession worker '%s': %s", w["nama"], exc)

    # 2. Fallback: akun berbasis file .session yang sudah terdaftar di db.py
    for r in db.daftar_akun():
        akun = Akun(r["id"], r["nama"], r["path"], r["scope"])
        akun.blocked_until = r["blocked_until"] or 0.0
        try:
            await akun.mulai()
            await target_pool.tambah(akun)
            loaded += 1
            log.info("Worker '%s' (%s) aktif via file sesi.", r["nama"], r["scope"])
        except Exception as exc:
            try:
                await akun.putus()
            except Exception:
                pass
            log.error("Gagal memuat worker '%s': %s", r["nama"], exc)

    if loaded == 0:
        log.warning(
            "Belum ada worker aktif. Isi WORKER_STRING_SESSIONS atau tambahkan file sesi dulu."
        )


# ---------- Lifespan ----------
@asynccontextmanager
async def lifespan(app: FastAPI):
    global pool
    db.init()
    enable_sqlite_wal()
    db.tandai_terhenti()

    pool = Pool(
        on_hasil=on_hasil,
        on_selesai=on_selesai,
        on_info=on_info,
    )
    await _load_workers(pool)
    yield

    if pool is not None:
        for akun_id in list(pool.akun):
            await pool.lepas(akun_id)


app = FastAPI(
    title="Telegram Username Scanner API",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ---------- Schema Request ----------
class CreateScanRequest(BaseModel):
    words: list[str] = Field(..., min_length=1, description="Daftar kata dasar (a-z, 5-32 huruf)")
    criteria: list[str] = Field(
        default_factory=lambda: ["on_point", "semi_on_point", "canon", "scanon"]
    )
    mode: int = Field(default=1, ge=1, le=2)


# ---------- Helper ----------
def _serialize_scan(row) -> dict:
    scan_id = row["id"]
    ringkas = db.ringkas_status(scan_id)
    diperiksa = sum(ringkas.values())
    tersedia = ringkas.get("tersedia", 0)
    in_pool = pool is not None and scan_id in pool.sisa
    status = row["status"]
    if in_pool and status == "antri" and scan_id in pool.dimulai:
        status = "berjalan"
    return {
        "id": scan_id,
        "kata": row["kata"],
        "kriteria": [k for k in (row["kriteria"] or "").split(",") if k],
        "mode": row["mode"],
        "status": status,
        "total": row["total"],
        "checked": diperiksa,
        "found": tersedia,
        "sisa": pool.sisa.get(scan_id, 0) if pool is not None else 0,
        "waktu": row["waktu"],
        "status_breakdown": ringkas,
    }


def _active_workers_count() -> int:
    if pool is None:
        return 0
    now = time.time()
    return sum(1 for a in pool.akun.values() if a.blocked_until <= now)


# ---------- Endpoints ----------
@app.get("/api/health")
async def health():
    total_workers = len(pool.akun) if pool else 0
    return {
        "ok": True,
        "workers_total": total_workers,
        "workers_ready": _active_workers_count(),
        "queue_active": len(pool.sisa) if pool else 0,
        "categories": [{"key": k, "label": LABEL[k]} for k in ORDER],
    }


@app.get("/api/workers", dependencies=[Depends(verify_api_key)])
async def list_workers():
    if pool is None:
        return []
    now = time.time()
    out = []
    for a in pool.akun.values():
        rem = max(0, int(a.blocked_until - now))
        out.append(
            {
                "id": a.id,
                "nama": a.nama,
                "scope": a.scope,
                "active": True,
                "flood_wait_seconds": rem,
                "status": "floodwait" if rem > 0 else "siap",
            }
        )
    return out


@app.get("/api/scans", dependencies=[Depends(verify_api_key)])
async def list_scans(limit: int = Query(default=50, ge=1, le=200)):
    rows = db.daftar_scan(limit=limit)
    return [_serialize_scan(r) for r in rows]


@app.get("/api/scans/{scan_id}", dependencies=[Depends(verify_api_key)])
async def get_scan_detail(scan_id: int):
    row = db.get_scan(scan_id)
    if row is None:
        raise HTTPException(status_code=404, detail="Scan tidak ditemukan.")
    data = _serialize_scan(row)
    rows = db._ambil(
        "SELECT id, kategori, username, status FROM hasil WHERE scan_id = ? ORDER BY id DESC",
        (scan_id,),
    )
    data["results"] = [dict(r) for r in rows]
    return data


@app.post("/api/scans", dependencies=[Depends(verify_api_key)])
async def create_scans(payload: CreateScanRequest):
    if pool is None or not pool.akun:
        raise HTTPException(
            status_code=503,
            detail="Belum ada akun worker aktif. Pastikan WORKER_STRING_SESSIONS sudah diisi.",
        )

    pilih = {k for k in payload.criteria if k in LABEL}
    if not pilih:
        raise HTTPException(status_code=400, detail="Pilih minimal satu kriteria valid.")

    # Normalisasi & validasi kata dasar
    raw_words: list[str] = []
    for w in payload.words:
        raw_words.extend(k.lower() for k in re.split(r"[\s,]+", w) if k)
    unique_words = list(dict.fromkeys(raw_words))
    ok = [k for k in unique_words if valid(k)]
    rejected = [k for k in unique_words if not valid(k)]
    if not ok:
        raise HTTPException(
            status_code=400,
            detail="Tidak ada kata valid. Gunakan huruf a-z sepanjang 5-32 karakter.",
        )

    kriteria_teks = ",".join(k for k in ORDER if k in pilih)
    created = []
    for kata in ok:
        daftar = kandidat(kata, pilih)
        if not daftar:
            sid = db.tambah_scan(WEB_USER_ID, kata, kriteria_teks, payload.mode, 0)
            db.set_status(sid, "selesai")
            created.append({"id": sid, "kata": kata, "total": 0, "status": "selesai"})
            continue

        sid = db.tambah_scan(WEB_USER_ID, kata, kriteria_teks, payload.mode, len(daftar))
        tugas = [
            Tugas(sid, WEB_USER_ID, payload.mode, kata, k, u, prio=0, khusus=True)
            for k, u in daftar
        ]
        await pool.masukkan(sid, tugas)
        created.append({"id": sid, "kata": kata, "total": len(daftar), "status": "antri"})

    return {"created": created, "rejected": rejected}


@app.post("/api/scans/{scan_id}/skip", dependencies=[Depends(verify_api_key)])
async def skip_scan(scan_id: int):
    if pool is None:
        raise HTTPException(status_code=503, detail="Pool belum siap.")
    ok = await pool.lewati(scan_id)
    if not ok:
        raise HTTPException(status_code=404, detail="Target tidak aktif atau sudah selesai.")
    return {"ok": True, "scan_id": scan_id}


@app.post("/api/scans/{scan_id}/cancel", dependencies=[Depends(verify_api_key)])
async def cancel_scan(scan_id: int):
    row = db.get_scan(scan_id)
    if row is None:
        raise HTTPException(status_code=404, detail="Scan tidak ditemukan.")
    db.set_status(scan_id, "dibatalkan")
    removed = 0
    if pool is not None and scan_id in pool.sisa:
        removed = await pool.batalkan(scan_id)
    return {"ok": True, "scan_id": scan_id, "removed_from_queue": removed}


@app.get("/api/results", dependencies=[Depends(verify_api_key)])
async def list_results(
    status: str = Query(default="tersedia"),
    kategori: str = Query(default="all"),
    scan_id: Optional[int] = Query(default=None),
    limit: int = Query(default=200, ge=1, le=1000),
):
    clauses = []
    params: list = []
    if status != "all":
        clauses.append("h.status = ?")
        params.append(status)
    if kategori != "all":
        clauses.append("h.kategori = ?")
        params.append(kategori)
    if scan_id is not None:
        clauses.append("h.scan_id = ?")
        params.append(scan_id)

    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    sql = f"""
        SELECT h.id, h.scan_id, s.kata, h.kategori, h.username, h.status
        FROM hasil h
        LEFT JOIN scan s ON s.id = h.scan_id
        {where}
        ORDER BY h.id DESC
        LIMIT ?
    """
    params.append(limit)
    rows = db._ambil(sql, tuple(params))
    return [dict(r) for r in rows]


@app.get("/api/results/export", dependencies=[Depends(verify_api_key)])
async def export_results_csv(status: str = Query(default="tersedia")):
    if status == "all":
        rows = db._ambil(
            "SELECT h.username, h.kategori, s.kata, h.status "
            "FROM hasil h LEFT JOIN scan s ON s.id = h.scan_id ORDER BY h.id DESC"
        )
    else:
        rows = db._ambil(
            "SELECT h.username, h.kategori, s.kata, h.status "
            "FROM hasil h LEFT JOIN scan s ON s.id = h.scan_id "
            "WHERE h.status = ? ORDER BY h.id DESC",
            (status,),
        )

    buf = StringIO()
    writer = csv.writer(buf)
    writer.writerow(["username", "kategori", "target", "status"])
    for r in rows:
        writer.writerow([f"@{r['username']}", LABEL.get(r["kategori"], r["kategori"]), r["kata"], r["status"]])
    buf.seek(0)
    return StreamingResponse(
        iter([buf.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": 'attachment; filename="telegram-username-results.csv"'},
    )


# Opsional: sajikan frontend statis dari folder yang sama jika tersedia
@app.get("/")
async def serve_frontend():
    candidate = "telegram-scanner-web.html"
    if os.path.exists(candidate):
        return FileResponse(candidate)
    return {"message": "Telegram Username Scanner API aktif. Buka /api/health untuk status."}
