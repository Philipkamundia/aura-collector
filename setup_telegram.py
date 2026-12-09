"""
Capture the Telegram chat id for AURA.

Alerts need both a bot token and a chat id. The bot token is configured, but
Telegram will not let a bot message a chat it has never heard from, so this
waits for you to send any message to the bot and then stores the id it came
from in .env.

Run:  python setup_telegram.py
Then: open Telegram and send /start to the bot.
"""
import os
import sys
import time

import requests

HERE = os.path.dirname(os.path.abspath(__file__))
ENV_PATH = os.path.join(HERE, ".env")


def load_env():
    if not os.path.exists(ENV_PATH):
        return
    with open(ENV_PATH, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())


def save_chat_id(chat_id: str):
    lines = []
    if os.path.exists(ENV_PATH):
        with open(ENV_PATH, encoding="utf-8") as f:
            lines = [l.rstrip("\n") for l in f
                     if l.strip() and not l.startswith("TELEGRAM_CHAT_ID")]
    lines.append(f"TELEGRAM_CHAT_ID={chat_id}")
    with open(ENV_PATH, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")


def main():
    load_env()
    token = os.environ.get("TELEGRAM_BOT_TOKEN", "")
    if not token:
        raise SystemExit("TELEGRAM_BOT_TOKEN is not set")

    me = requests.get(f"https://api.telegram.org/bot{token}/getMe", timeout=15).json()
    if not me.get("ok"):
        raise SystemExit(f"token rejected: {me.get('description')}")
    username = me["result"]["username"]
    print(f"Bot authenticated: @{username}")
    print(f"Existing TELEGRAM_CHAT_ID: {os.environ.get('TELEGRAM_CHAT_ID') or 'none'}")
    print("\nSend any message to @" + username + " now. Waiting up to 10 minutes…\n")

    offset = 0
    wait_min = float(sys.argv[1]) if len(sys.argv) > 1 else 10.0
    deadline = time.time() + 60 * wait_min
    print(f"(waiting {wait_min:.0f} minutes)")
    while time.time() < deadline:
        try:
            resp = requests.get(
                f"https://api.telegram.org/bot{token}/getUpdates",
                params={"timeout": 20, "offset": offset},
                timeout=30,
            ).json()
        except Exception as e:
            print(f"  poll error: {e}")
            time.sleep(3)
            continue
        if not resp.get("ok"):
            print(f"  getUpdates failed: {resp.get('description')}")
            time.sleep(3)
            continue
        for upd in resp.get("result", []):
            offset = upd["update_id"] + 1
            body = upd.get("message") or upd.get("edited_message") \
                or upd.get("my_chat_member") or {}
            chat = body.get("chat") or {}
            cid = chat.get("id")
            if not cid:
                continue
            kind = chat.get("type")
            name = chat.get("title") or chat.get("first_name") or "?"
            print(f"  saw message from {name} ({kind}) id={cid}")
            save_chat_id(str(cid))
            os.environ["TELEGRAM_CHAT_ID"] = str(cid)
            sent = requests.post(
                f"https://api.telegram.org/bot{token}/sendMessage",
                json={"chat_id": cid,
                      "text": "AURA linked. Alerts will arrive here."},
                timeout=15,
            ).json()
            print(f"\nSaved TELEGRAM_CHAT_ID={cid} to .env")
            print("Test message delivered:", bool(sent.get("ok")))
            return 0
        print("  …still waiting")
    print("\nTimed out — no message received.")
    return 1


if __name__ == "__main__":
    sys.exit(main())
