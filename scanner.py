import asyncio
import logging
import os
import re
import string
import time
from dataclasses import dataclass

from dotenv import load_dotenv
from telethon import TelegramClient, functions
from telethon.errors import (
    ChannelInvalidError,
    ChannelPrivateError,
    ChannelsAdminPublicTooMuchError,
    ChatAdminRequiredError,
    FloodWaitError,
    UsernameInvalidError,
    UsernameNotOccupiedError,
    UsernameOccupiedError,
)

import db

load_dotenv()
_api_id = os.getenv("API_ID")
API_HASH = os.getenv("API_HASH")
if not _api_id or not API_HASH:
    raise RuntimeError("API_ID dan API_HASH wajib diisi pada file .env.")
try:
    API_ID = int(_api_id)
except ValueError as exc:
    raise RuntimeError("API_ID harus berupa angka.") from exc
JEDA = 10  # detik antar cek, per akun
HURUF = string.ascii_lowercase

log = logging.getLogger("scanner")

ORDER = [
    "on_point", "semi_on_point", "canon", "scanon", "tamping",
    "tamdal", "ganti_huruf", "kurang_huruf", "pindah_huruf",
]
LABEL = {
    "on_point": "On Point",
    "semi_on_point": "Semi On Point",
    "canon": "Canon",
    "scanon": "Scanon",
    "tamping": "Tamping",
    "tamdal": "Tamdal",
    "ganti_huruf": "Ganti Huruf",
    "kurang_huruf": "Kurang Huruf",
    "pindah_huruf": "Pindah Huruf",
}


def valid(u: str) -> bool:
    # Username Telegram: 5-32 karakter; scanner ini membatasi ke huruf a-z.
    return re.fullmatch(r"[a-z]{5,32}", u) is not None


def kandidat(kata: str, pilih: set) -> list[tuple[str, str]]:
    n = len(kata)
    semua = {
        "on_point": {kata},
        "semi_on_point": {kata[:i] + kata[i] + kata[i:] for i in range(n)},
        "canon": {
            kata[:i] + ("l" if c == "i" else "i") + kata[i + 1:]
            for i, c in enumerate(kata) if c in "il"
        },
        "scanon": {kata + "s"},
        "tamping": {c + kata for c in HURUF} | {kata + c for c in HURUF},
        "tamdal": {kata[:i] + c + kata[i:] for i in range(1, n) for c in HURUF},
        "ganti_huruf": {
            kata[:i] + c + kata[i + 1:] for i in range(n) for c in HURUF if c != kata[i]
        },
        "kurang_huruf": {kata[:i] + kata[i + 1:] for i in range(n)},
        "pindah_huruf": {
            kata[:i] + kata[i + 1] + kata[i] + kata[i + 2:]
            for i in range(n - 1) if kata[i] != kata[i + 1]
        },
    }
    sudah = set()
    hasil = []
    for key in ORDER:
        if key not in pilih:
            continue
        for u in sorted(semua[key]):
            if u in sudah or not valid(u):
                continue
            sudah.add(u)
            hasil.append((key, u))
    return hasil


async def dapatkan_channel_uji(client, paksa_baru=False):
    # Hanya gunakan supergroup yang memang dibuat oleh akun worker ini.
    # Grup bernama sama milik orang lain belum tentu mengizinkan CheckUsername.
    if not paksa_baru:
        async for dialog in client.iter_dialogs():
            entity = dialog.entity
            if (
                dialog.name == "scanner-base"
                and getattr(entity, "megagroup", False)
                and getattr(entity, "creator", False)
            ):
                return await client.get_input_entity(entity)

    hasil = await client(functions.channels.CreateChannelRequest(
        title="scanner-base", about="Private username-checking group", megagroup=True
    ))
    return await client.get_input_entity(hasil.chats[0])


async def cek(client, username, channel_uji) -> str:
    try:
        res = await client(functions.contacts.ResolveUsernameRequest(username=username))
    except UsernameNotOccupiedError:
        res = None
    except UsernameInvalidError:
        return "diblokir/invalid"

    if res is not None and (res.users or res.chats):
        entity = (res.users + res.chats)[0]
        jenis = "user" if hasattr(entity, "first_name") else "channel/grup"
        if getattr(entity, "scam", False) or getattr(entity, "fake", False):
            return f"dipakai {jenis} (scam/fake)"
        if getattr(entity, "restricted", False):
            return f"dipakai {jenis} (restricted)"
        return f"dipakai {jenis}"

    try:
        ok = await client(functions.channels.CheckUsernameRequest(
            channel=channel_uji, username=username
        ))
    except UsernameOccupiedError:
        return "dipakai (tidak bisa di-resolve)"
    except UsernameInvalidError:
        return "diblokir/invalid"
    except ChannelsAdminPublicTooMuchError:
        return "error (limit channel publik)"
    except (ChannelInvalidError, ChannelPrivateError, ChatAdminRequiredError):
        raise
    except Exception as exc:
        if type(exc).__name__ == "UsernamePurchaseAvailableError":
            return "fragment/lelang"
        raise
    return "tersedia" if ok else "tidak tersedia"


@dataclass
class Tugas:
    scan_id: int
    chat_id: int
    mode: int
    kata: str
    kategori: str
    username: str
    prio: int = 2        # 0 = owner/admin, 1 = vip, 2 = basic
    khusus: bool = False  # True = boleh dikerjakan worker private


class Akun:
    def __init__(self, id_, nama, path, scope="public"):
        self.id = id_
        self.nama = nama
        self.path = path
        self.scope = scope  # "public" atau "private"
        self.client = None
        self.channel_uji = None
        self.blocked_until = 0.0

    async def mulai(self, client=None):
        if client is None:
            client = TelegramClient(self.path, API_ID, API_HASH)
            await client.connect()
            if not await client.is_user_authorized():
                await client.disconnect()
                raise RuntimeError("sesi tidak valid, hapus akun ini lalu tambah ulang")
        self.client = client
        self.channel_uji = await dapatkan_channel_uji(client)

    async def putus(self):
        if self.client is not None:
            await self.client.disconnect()
            self.client = None


class Pool:
    def __init__(self, on_hasil, on_selesai, on_info, on_mulai=None, on_progress=None, on_skip=None):
        self.akun = {}          # id -> Akun
        self.tugas = {}         # id -> asyncio.Task
        self.antri = []         # kandidat yang belum diambil worker
        self.cond = asyncio.Condition()
        self.sisa = {}          # scan_id -> kandidat belum selesai (termasuk yang sedang dicek)
        self.batal = set()
        self.chat_scan = {}     # scan_id -> chat pemilik
        self.urutan_user = {}   # chat_id -> urutan scan milik user
        self.aktif_user = {}    # chat_id -> scan_id yang sedang berjalan
        self.dimulai = set()
        self.on_hasil = on_hasil
        self.on_selesai = on_selesai
        self.on_info = on_info
        self.on_mulai = on_mulai or self._noop
        self.on_progress = on_progress or self._noop
        self.on_skip = on_skip or self._noop

    async def _noop(self, *args):
        return None

    async def tambah(self, akun):
        self.akun[akun.id] = akun
        self.tugas[akun.id] = asyncio.create_task(self._pekerja(akun))

    async def lepas(self, akun_id):
        task = self.tugas.pop(akun_id, None)
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        akun = self.akun.pop(akun_id, None)
        if akun is not None:
            await akun.putus()

    async def masukkan(self, scan_id, daftar):
        async with self.cond:
            self.sisa[scan_id] = len(daftar)
            if daftar:
                chat = daftar[0].chat_id
                self.chat_scan[scan_id] = chat
                self.urutan_user.setdefault(chat, []).append(scan_id)
            self.antri.extend(daftar)
            self.cond.notify_all()

    async def lewati(self, scan_id):
        """Pindahkan target aktif ke belakang antrean milik chat yang sama."""
        chat = self.chat_scan.get(scan_id)
        if chat is None or scan_id not in self.sisa:
            return False
        async with self.cond:
            urutan = self.urutan_user.get(chat, [])
            if scan_id not in urutan:
                return False
            urutan.remove(scan_id)
            urutan.append(scan_id)
            if self.aktif_user.get(chat) == scan_id:
                self.aktif_user.pop(chat, None)
            self.cond.notify_all()
        try:
            await self.on_skip(scan_id)
        except Exception:
            log.exception("gagal memperbarui pesan progres saat skip")
        return True

    async def batalkan(self, scan_id):
        """Hapus target dari antrean; kandidat yang sedang dicek boleh selesai."""
        async with self.cond:
            if scan_id not in self.sisa:
                return 0
            chat = self.chat_scan.get(scan_id)
            dibuang = sum(1 for t in self.antri if t.scan_id == scan_id)
            self.antri = [t for t in self.antri if t.scan_id != scan_id]
            self.sisa[scan_id] -= dibuang
            self.batal.add(scan_id)
            if chat is not None:
                urutan = self.urutan_user.get(chat, [])
                if scan_id in urutan:
                    urutan.remove(scan_id)
                if self.aktif_user.get(chat) == scan_id:
                    self.aktif_user.pop(chat, None)
            habis = self.sisa[scan_id] <= 0
            if habis:
                self._bersihkan_scan(scan_id)
            self.cond.notify_all()
        try:
            await self.on_skip(scan_id)
        except Exception:
            log.exception("gagal menghapus pesan progres saat pembatalan")
        if habis:
            await self._panggil_selesai(scan_id)
        return dibuang

    def _bersihkan_scan(self, scan_id):
        self.sisa.pop(scan_id, None)
        self.batal.discard(scan_id)
        chat = self.chat_scan.pop(scan_id, None)
        self.dimulai.discard(scan_id)
        if chat is not None:
            if self.aktif_user.get(chat) == scan_id:
                self.aktif_user.pop(chat, None)
            urutan = self.urutan_user.get(chat, [])
            if scan_id in urutan:
                urutan.remove(scan_id)
            if not urutan:
                self.urutan_user.pop(chat, None)

    async def _panggil_selesai(self, scan_id):
        try:
            await self.on_selesai(scan_id)
        except Exception:
            log.exception("gagal kirim rekap")

    async def _kurangi(self, scan_id):
        selesai = False
        async with self.cond:
            if scan_id not in self.sisa:
                return
            self.sisa[scan_id] -= 1
            if self.sisa[scan_id] <= 0:
                self._bersihkan_scan(scan_id)
                selesai = True
            self.cond.notify_all()
        if selesai:
            await self._panggil_selesai(scan_id)

    async def _kembalikan(self, t):
        async with self.cond:
            if t.scan_id in self.sisa and t.scan_id not in self.batal:
                self.antri.insert(0, t)
            self.cond.notify_all()

    async def _ambil(self, khusus_saja):
        async with self.cond:
            while True:
                pilih = None
                for i, t in enumerate(self.antri):
                    if khusus_saja and not t.khusus:
                        continue
                    chat = t.chat_id
                    aktif = self.aktif_user.get(chat)
                    if aktif is not None:
                        if aktif != t.scan_id:
                            continue
                    else:
                        urutan = self.urutan_user.get(chat, [])
                        if not urutan or urutan[0] != t.scan_id:
                            continue
                    if pilih is None or t.prio < self.antri[pilih].prio:
                        pilih = i
                if pilih is not None:
                    t = self.antri.pop(pilih)
                    self.aktif_user.setdefault(t.chat_id, t.scan_id)
                    return t
                await self.cond.wait()

    async def _lapor(self, teks):
        try:
            await self.on_info(teks)
        except Exception:
            log.exception("gagal kirim info ke owner")

    async def _pekerja(self, akun):
        t = None
        try:
            while True:
                tunggu = akun.blocked_until - time.time()
                if tunggu > 0:
                    await asyncio.sleep(tunggu)

                t = await self._ambil(akun.scope == "private")
                if t.scan_id in self.batal:
                    await self._kurangi(t.scan_id)
                    t = None
                    continue

                if t.scan_id not in self.dimulai:
                    self.dimulai.add(t.scan_id)
                    try:
                        await self.on_mulai(t)
                    except Exception:
                        log.exception("gagal membuat pesan progres")
                try:
                    await self.on_progress(t)
                except Exception:
                    log.exception("gagal memperbarui kategori progres")

                try:
                    status = await cek(akun.client, t.username, akun.channel_uji)
                except (ChannelInvalidError, ChannelPrivateError, ChatAdminRequiredError) as e:
                    log.warning("scanner-base akun %s bermasalah (%s), membuat ulang...", akun.nama, type(e).__name__)
                    try:
                        akun.channel_uji = await dapatkan_channel_uji(akun.client, paksa_baru=True)
                        status = await cek(akun.client, t.username, akun.channel_uji)
                    except FloodWaitError as fw:
                        akun.blocked_until = time.time() + fw.seconds
                        db.set_blokir(akun.id, akun.blocked_until)
                        await self._kembalikan(t)
                        t = None
                        await self._lapor(
                            f"⚠️ Akun {akun.nama} kena FloodWait {fw.seconds} detik. "
                            "Worker lain tetap jalan."
                        )
                        continue
                    except Exception as e2:
                        log.warning("@%s error setelah buat ulang scanner-base: %s", t.username, e2)
                        status = f"error ({type(e2).__name__})"
                except FloodWaitError as e:
                    akun.blocked_until = time.time() + e.seconds
                    db.set_blokir(akun.id, akun.blocked_until)
                    await self._kembalikan(t)
                    t = None
                    await self._lapor(
                        f"⚠️ Akun {akun.nama} kena FloodWait {e.seconds} detik. "
                        "Worker lain tetap jalan."
                    )
                    continue
                except Exception as e:
                    log.warning("@%s error: %s", t.username, e)
                    status = f"error ({type(e).__name__})"

                try:
                    await self.on_hasil(t, status)
                except Exception:
                    log.exception("gagal simpan hasil")
                try:
                    await self.on_progress(t)
                except Exception:
                    log.exception("gagal memperbarui progres scan")

                await self._kurangi(t.scan_id)
                t = None
                await asyncio.sleep(JEDA)
        except asyncio.CancelledError:
            if t is not None:
                asyncio.get_running_loop().create_task(self._kembalikan(t))
            raise
