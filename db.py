import os
import sqlite3
import time
from datetime import datetime, timedelta, timezone

DB = os.getenv("DB_PATH", "scanner.db")
if os.path.dirname(DB):
    os.makedirs(os.path.dirname(DB), exist_ok=True)
WIB = timezone(timedelta(hours=7))


def _koneksi():
    c = sqlite3.connect(DB)
    c.row_factory = sqlite3.Row
    return c


def _ambil(sql, params=(), satu=False):
    c = _koneksi()
    try:
        cur = c.execute(sql, params)
        return cur.fetchone() if satu else cur.fetchall()
    finally:
        c.close()


def _tulis(sql, params=()):
    c = _koneksi()
    try:
        cur = c.execute(sql, params)
        c.commit()
        return cur.lastrowid
    finally:
        c.close()


def _tambah_kolom(c, tabel, kolom, definisi):
    ada = {r["name"] for r in c.execute(f"PRAGMA table_info({tabel})")}
    if kolom not in ada:
        c.execute(f"ALTER TABLE {tabel} ADD COLUMN {kolom} {definisi}")


def init():
    c = _koneksi()
    c.executescript("""
        CREATE TABLE IF NOT EXISTS pengaturan (
            kunci TEXT PRIMARY KEY,
            nilai TEXT
        );
        CREATE TABLE IF NOT EXISTS users (
            chat_id INTEGER PRIMARY KEY,
            username TEXT,
            nama TEXT,
            role TEXT DEFAULT 'basic',
            kriteria TEXT DEFAULT '',
            mode INTEGER DEFAULT 1,
            dibuat REAL
        );
        CREATE TABLE IF NOT EXISTS akun (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            nama TEXT,
            path TEXT,
            blocked_until REAL DEFAULT 0,
            scope TEXT DEFAULT 'public',
            session_str TEXT DEFAULT ''
        );
        CREATE TABLE IF NOT EXISTS scan (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            chat_id INTEGER,
            kata TEXT,
            kriteria TEXT,
            mode INTEGER,
            waktu REAL,
            status TEXT DEFAULT 'selesai',
            total INTEGER DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS hasil (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            scan_id INTEGER,
            kategori TEXT,
            username TEXT,
            status TEXT
        );
        CREATE TABLE IF NOT EXISTS pemakaian (
            chat_id INTEGER,
            tanggal TEXT,
            jumlah INTEGER DEFAULT 0,
            PRIMARY KEY (chat_id, tanggal)
        );
    """)
    # Migrasi untuk database dari versi sebelumnya
    _tambah_kolom(c, "akun", "scope", "TEXT DEFAULT 'public'")
    _tambah_kolom(c, "akun", "session_str", "TEXT DEFAULT ''")
    _tambah_kolom(c, "scan", "status", "TEXT DEFAULT 'selesai'")
    _tambah_kolom(c, "scan", "total", "INTEGER DEFAULT 0")
    c.commit()
    c.close()


# ----- pengaturan -----

def get_pengaturan(kunci, default=None):
    r = _ambil("SELECT nilai FROM pengaturan WHERE kunci = ?", (kunci,), satu=True)
    return r["nilai"] if r else default


def set_pengaturan(kunci, nilai):
    _tulis("INSERT OR REPLACE INTO pengaturan (kunci, nilai) VALUES (?, ?)", (kunci, str(nilai)))


# ----- users -----

def ambil_user(chat_id):
    return _ambil("SELECT * FROM users WHERE chat_id = ?", (chat_id,), satu=True)


def buat_user(chat_id, username, nama, role):
    _tulis(
        "INSERT INTO users (chat_id, username, nama, role, kriteria, mode, dibuat) "
        "VALUES (?, ?, ?, ?, '', 1, ?)",
        (chat_id, username, nama, role, time.time()),
    )


def set_user(chat_id, **kolom):
    izin = {"username", "nama", "role", "kriteria", "mode"}
    for k in kolom:
        if k not in izin:
            raise ValueError(f"kolom tidak dikenal: {k}")
    if not kolom:
        return
    sql = ", ".join(f"{k} = ?" for k in kolom)
    _tulis(f"UPDATE users SET {sql} WHERE chat_id = ?", (*kolom.values(), chat_id))


def daftar_user():
    return _ambil("SELECT * FROM users ORDER BY dibuat")


# ----- pemakaian kuota harian -----

def _hari_ini():
    return datetime.now(WIB).date().isoformat()


def pemakaian_hari_ini(chat_id):
    r = _ambil(
        "SELECT jumlah FROM pemakaian WHERE chat_id = ? AND tanggal = ?",
        (chat_id, _hari_ini()),
        satu=True,
    )
    return r["jumlah"] if r else 0


def tambah_pemakaian(chat_id, n):
    _tulis(
        "INSERT INTO pemakaian (chat_id, tanggal, jumlah) VALUES (?, ?, ?) "
        "ON CONFLICT(chat_id, tanggal) DO UPDATE SET jumlah = jumlah + excluded.jumlah",
        (chat_id, _hari_ini(), n),
    )


# ----- akun worker -----

def tambah_akun(nama, path, scope, session_str=""):
    return _tulis(
        "INSERT INTO akun (nama, path, scope, session_str) VALUES (?, ?, ?, ?)",
        (nama, path, scope, session_str),
    )


def daftar_akun():
    return _ambil("SELECT * FROM akun ORDER BY id")


def hapus_akun(akun_id):
    _tulis("DELETE FROM akun WHERE id = ?", (akun_id,))


def set_blokir(akun_id, sampai):
    _tulis("UPDATE akun SET blocked_until = ? WHERE id = ?", (sampai, akun_id))


# ----- scan -----

def tambah_scan(chat_id, kata, kriteria, mode, total):
    return _tulis(
        "INSERT INTO scan (chat_id, kata, kriteria, mode, waktu, status, total) "
        "VALUES (?, ?, ?, ?, ?, 'antri', ?)",
        (chat_id, kata, kriteria, mode, time.time(), total),
    )


def set_status(scan_id, status):
    _tulis("UPDATE scan SET status = ? WHERE id = ?", (status, scan_id))


def tandai_terhenti():
    _tulis("UPDATE scan SET status = 'terhenti' WHERE status = 'antri'")


def daftar_antri(chat_id=None):
    if chat_id is None:
        return _ambil("SELECT * FROM scan WHERE status = 'antri' ORDER BY id")
    return _ambil(
        "SELECT * FROM scan WHERE status = 'antri' AND chat_id = ? ORDER BY id", (chat_id,)
    )


def get_scan(scan_id):
    return _ambil("SELECT * FROM scan WHERE id = ?", (scan_id,), satu=True)


def daftar_scan(limit=20, chat_id=None):
    if chat_id is None:
        return _ambil("SELECT * FROM scan ORDER BY id DESC LIMIT ?", (limit,))
    return _ambil(
        "SELECT * FROM scan WHERE chat_id = ? ORDER BY id DESC LIMIT ?", (chat_id, limit)
    )


def tambah_hasil(scan_id, kategori, username, status):
    _tulis(
        "INSERT INTO hasil (scan_id, kategori, username, status) VALUES (?, ?, ?, ?)",
        (scan_id, kategori, username, status),
    )


def hasil_tersedia(scan_id):
    return _ambil(
        "SELECT * FROM hasil WHERE scan_id = ? AND status = 'tersedia' ORDER BY id",
        (scan_id,),
    )


def ringkas_status(scan_id):
    rows = _ambil(
        "SELECT status, COUNT(*) AS n FROM hasil WHERE scan_id = ? GROUP BY status",
        (scan_id,),
    )
    return {r["status"]: r["n"] for r in rows}
