"""
FastAPI backend untuk Telegram Username Scanner (tanpa VPS tradisional).
Mendukung tambah / hapus akun worker langsung dari halaman web.

Menjalankan secara lokal:
    uvicorn api:app --host 0.0.0.0 --port 8000
"""

from __future__ import annotations

import csv
import json
import logging
import os
import re
import sqlite3
import time
import uuid
from contextlib import asynccontextmanager
from io import StringIO
from typing import Optional

from dotenv import load_dotenv
from fastapi import Depends, FastAPI, Header, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, StreamingResponse
from pydantic import BaseModel, Field
from telethon import TelegramClient
from telethon.errors import (
    PasswordHashInvalidError,
    PhoneCodeExpiredError,
    PhoneCodeInvalidError,
    SessionPasswordNeededError,
)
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
LOGIN_TTL_SECONDS = 600  # 10 menit

# Simpan pool aktif & sesi login sementara di level modul
pool: Optional[Pool] = None
pending_logins: dict[str, dict] = {}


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


# ---------- Helper Pembersihan Sesi Login Sementara ----------
async def _cleanup_expired_logins() -> None:
    now = time.time()
    expired = [k for k, v in pending_logins.items() if v["expires_at"] < now]
    for k in expired:
        entry = pending_logins.pop(k, None)
        if entry and entry.get("client"):
            try:
                await entry["client"].disconnect()
            except Exception:
                pass


# ---------- Loader Worker (StringSession env + DB + fallback file .session) ----------
def _parse_env_workers() -> list[dict]:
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
                            "id": 10000 + idx,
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
                "id": 10001,
                "nama": os.getenv("WORKER_NAME", "Worker-1"),
                "scope": os.getenv("WORKER_SCOPE", "public"),
                "session": single,
            }
        )
    return workers


async def _load_workers(target_pool: Pool) -> None:
    loaded = 0

    # 1. Worker dari environment variable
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
            log.info("Worker '%s' (%s) aktif via env StringSession.", w["nama"], w["scope"])
        except Exception as exc:
            try:
                await client.disconnect()
            except Exception:
                pass
            log.error("Gagal memuat env worker '%s': %s", w["nama"], exc)

    # 2. Worker dari DB (StringSession hasil login web atau file .session lama)
    for r in db.daftar_akun():
        session_str = ""
        try:
            session_str = r["session_str"] or ""
        except Exception:
            session_str = ""

        akun = Akun(r["id"], r["nama"], r["path"], r["scope"])
        akun.blocked_until = r["blocked_until"] or 0.0
        try:
            if session_str:
                client = TelegramClient(StringSession(session_str), API_ID, API_HASH)
                await client.connect()
                if not await client.is_user_authorized():
                    await client.disconnect()
                    log.error("Sesi DB worker '%s' tidak valid.", r["nama"])
                    continue
                await akun.mulai(client=client)
            else:
                await akun.mulai()
            await target_pool.tambah(akun)
            loaded += 1
            log.info("Worker '%s' (%s) aktif.", r["nama"], r["scope"])
        except Exception as exc:
            try:
                await akun.putus()
            except Exception:
                pass
            log.error("Gagal memuat worker '%s': %s", r["nama"], exc)

    if loaded == 0:
        log.warning("Belum ada worker aktif. Tambahkan lewat tab Worker di web atau env.")


async def _finalize_web_login(login_id: str) -> dict:
    entry = pending_logins.pop(login_id, None)
    if not entry:
        raise HTTPException(status_code=404, detail="Sesi login sudah habis. Silakan ulangi.")

    client: TelegramClient = entry["client"]
    scope: str = entry["scope"]
    akun_id = None
    try:
        me = await client.get_me()
        if me is None:
            raise RuntimeError("Telegram tidak mengembalikan profil akun.")
        nama = me.first_name or "worker"
        if me.username:
            nama += f" (@{me.username})"

        session_str = client.session.save()
        akun_id = db.tambah_akun(nama, "db:string_session", scope, session_str=session_str)

        akun = Akun(akun_id, nama, "db:string_session", scope)
        await akun.mulai(client=client)
        await pool.tambah(akun)
        return {
            "id": akun.id,
            "nama": akun.nama,
            "scope": akun.scope,
            "source": "web",
            "status": "siap",
            "flood_wait_seconds": 0,
        }
    except Exception as exc:
        if akun_id is not None:
            db.hapus_akun(akun_id)
        try:
            await client.disconnect()
        except Exception:
            pass
        log.error("Gagal menyiapkan worker baru setelah login (%s).", type(exc).__name__)
        raise HTTPException(
            status_code=500,
            detail="Login berhasil, tetapi worker gagal disiapkan. Coba ulangi.",
        )


# ---------- Lifespan ----------
@asynccontextmanager
async def lifespan(app: FastAPI):
    global pool
    if not WEB_API_KEY:
        log.warning(
            "PERINGATAN: WEB_API_KEY belum diisi. Sangat disarankan mengisi WEB_API_KEY sebelum mempublikasikan server."
        )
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

    for entry in list(pending_logins.values()):
        try:
            await entry["client"].disconnect()
        except Exception:
            pass
    pending_logins.clear()

    if pool is not None:
        for akun_id in list(pool.akun):
            await pool.lepas(akun_id)


app = FastAPI(
    title="Telegram Username Scanner API",
    version="1.1.0",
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
    words: list[str] = Field(..., min_length=1)
    criteria: list[str] = Field(
        default_factory=lambda: ["on_point", "semi_on_point", "canon", "scanon"]
    )
    mode: int = Field(default=1, ge=1, le=2)


class WorkerSendCodeRequest(BaseModel):
    phone: str = Field(..., min_length=8, max_length=20)
    scope: str = Field(default="public", pattern="^(public|private)$")


class WorkerVerifyCodeRequest(BaseModel):
    login_id: str
    code: str = Field(..., min_length=3, max_length=12)


class WorkerVerify2FARequest(BaseModel):
    login_id: str
    password: str = Field(..., min_length=1)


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
        is_env = str(a.path).startswith("env:")
        out.append(
            {
                "id": a.id,
                "nama": a.nama,
                "scope": a.scope,
                "source": "env" if is_env else "web",
                "active": True,
                "flood_wait_seconds": rem,
                "status": "floodwait" if rem > 0 else "siap",
            }
        )
    return out


# ----- Kelola Worker langsung dari Web -----
@app.post("/api/workers/login/send-code", dependencies=[Depends(verify_api_key)])
async def worker_send_code(payload: WorkerSendCodeRequest):
    await _cleanup_expired_logins()
    nomor = payload.phone.replace(" ", "").strip()
    if not re.fullmatch(r"\+[1-9]\d{7,14}", nomor):
        raise HTTPException(
            status_code=400,
            detail="Format nomor salah. Gunakan format internasional seperti +628123456789.",
        )

    client = TelegramClient(StringSession(), API_ID, API_HASH)
    try:
        await client.connect()
        await client.send_code_request(nomor)
    except Exception as exc:
        try:
            await client.disconnect()
        except Exception:
            pass
        log.error("Gagal mengirim OTP worker (%s).", type(exc).__name__)
        raise HTTPException(
            status_code=400,
            detail="Gagal mengirim kode OTP. Periksa nomor telepon dan API_ID/API_HASH.",
        )

    login_id = uuid.uuid4().hex
    pending_logins[login_id] = {
        "client": client,
        "phone": nomor,
        "scope": payload.scope,
        "expires_at": time.time() + LOGIN_TTL_SECONDS,
    }
    return {
        "login_id": login_id,
        "message": "Kode OTP sudah dikirim ke aplikasi Telegram akun tersebut.",
    }


@app.post("/api/workers/login/verify-code", dependencies=[Depends(verify_api_key)])
async def worker_verify_code(payload: WorkerVerifyCodeRequest):
    await _cleanup_expired_logins()
    entry = pending_logins.get(payload.login_id)
    if not entry:
        raise HTTPException(status_code=404, detail="Sesi login sudah habis. Silakan ulangi.")

    code = payload.code.replace(" ", "").strip()
    try:
        await entry["client"].sign_in(entry["phone"], code)
    except SessionPasswordNeededError:
        return {"status": "need_2fa", "message": "Akun memakai verifikasi dua langkah (2FA)."}
    except PhoneCodeInvalidError:
        raise HTTPException(status_code=400, detail="Kode OTP salah. Coba lagi.")
    except PhoneCodeExpiredError:
        pending_logins.pop(payload.login_id, None)
        try:
            await entry["client"].disconnect()
        except Exception:
            pass
        raise HTTPException(status_code=400, detail="Kode OTP kedaluwarsa. Mulai ulang login.")
    except Exception as exc:
        log.warning("Verifikasi kode worker gagal (%s).", type(exc).__name__)
        raise HTTPException(status_code=400, detail="Verifikasi kode gagal. Coba ulangi.")

    worker = await _finalize_web_login(payload.login_id)
    return {"status": "ok", "worker": worker}


@app.post("/api/workers/login/verify-2fa", dependencies=[Depends(verify_api_key)])
async def worker_verify_2fa(payload: WorkerVerify2FARequest):
    await _cleanup_expired_logins()
    entry = pending_logins.get(payload.login_id)
    if not entry:
        raise HTTPException(status_code=404, detail="Sesi login sudah habis. Silakan ulangi.")

    try:
        await entry["client"].sign_in(password=payload.password)
    except PasswordHashInvalidError:
        raise HTTPException(status_code=400, detail="Password 2FA salah. Coba lagi.")
    except Exception as exc:
        log.warning("Verifikasi 2FA worker gagal (%s).", type(exc).__name__)
        raise HTTPException(status_code=400, detail="Verifikasi 2FA gagal. Coba ulangi.")

    worker = await _finalize_web_login(payload.login_id)
    return {"status": "ok", "worker": worker}


@app.delete("/api/workers/{worker_id}", dependencies=[Depends(verify_api_key)])
async def delete_worker(worker_id: int):
    if pool is None:
        raise HTTPException(status_code=503, detail="Pool belum siap.")
    akun = pool.akun.get(worker_id)
    if akun is None:
        raise HTTPException(status_code=404, detail="Worker tidak ditemukan.")
    if str(akun.path).startswith("env:"):
        raise HTTPException(
            status_code=400,
            detail="Worker ini diatur dari pengaturan server (env). Hapus dari panel hosting.",
        )

    await pool.lepas(worker_id)
    db.hapus_akun(worker_id)
    return {
        "ok": True,
        "message": "Worker dihapus. Untuk memutus total, cabut juga sesinya di Telegram > Settings > Devices.",
    }


# ----- Scans & Results -----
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
            detail="Belum ada akun worker aktif. Tambahkan akun lewat tab Worker.",
        )

    pilih = {k for k in payload.criteria if k in LABEL}
    if not pilih:
        raise HTTPException(status_code=400, detail="Pilih minimal satu kriteria valid.")

    raw_words: list[str] = []
    for w in payload.words:
        raw_words.extend(k.lower() for k in re.split(r"[\s,]+", w) if k)
    unique_words = list(dict.fromkeys(raw_words))
    valid_base = lambda k: re.fullmatch(r"[a-z]{4,32}", k) is not None
    ok = [k for k in unique_words if valid_base(k)]
    rejected = [k for k in unique_words if not valid_base(k)]
    if not ok:
        raise HTTPException(
            status_code=400,
            detail="Tidak ada kata valid. Gunakan huruf a-z sepanjang 4-32 karakter.",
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


@app.get("/")
async def serve_frontend():
    candidate = "telegram-scanner-web.html"
    if os.path.exists(candidate):
        return FileResponse(candidate)
    return {"message": "Telegram Username Scanner API aktif. Buka /api/health untuk status."}
