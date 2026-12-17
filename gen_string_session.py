"""
Helper satu kali untuk menghasilkan StringSession Telethon dari akun worker.
Jalankan di perangkat pribadi, lalu salin outputnya ke environment variable:
  WORKER_STRING_SESSION=<hasil>
atau format banyak akun:
  WORKER_STRING_SESSIONS=[{"nama":"Alpha","scope":"public","session":"<hasil>"}]

Jangan pernah mengunggah StringSession ke GitHub!
"""

import os
from dotenv import load_dotenv
from telethon.sync import TelegramClient
from telethon.sessions import StringSession

load_dotenv()

api_id = int(os.getenv("API_ID") or input("API_ID: ").strip())
api_hash = (os.getenv("API_HASH") or input("API_HASH: ").strip())

with TelegramClient(StringSession(), api_id, api_hash) as client:
    me = client.get_me()
    print("\n=== BERHASIL LOGIN ===")
    print(f"Akun: {me.first_name} (@{me.username or '-'})")
    print("\nSTRING_SESSION (simpan rahasia di env panel hosting):")
    print(client.session.save())
