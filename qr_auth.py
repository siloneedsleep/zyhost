"""Discord Remote Auth v2 (QR Code Login) cho Acc phu tren zyhost."""
from __future__ import annotations

import base64
import json
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from typing import Any

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa

from crypto_utils import encrypt_silo_secret, redact_secret
from logger import ConsoleLogger
from streamer import MiniWebSocket, USER_AGENT, build_super_props
from sync_client import SILO_CONFIG_COLLECTION, SiloSyncClient

SILO_QR_COLLECTION = "silo_qr_sessions"
REMOTE_AUTH_HOST = "remote-auth-gateway.discord.gg"
REMOTE_AUTH_PATH = "/?v=2"
REMOTE_AUTH_LOGIN_URL = "https://discord.com/api/v9/users/@me/remote-auth/login"


def _decrypt_oaep(private_key: rsa.RSAPrivateKey, b64_ciphertext: str) -> bytes:
    raw = base64.b64decode(b64_ciphertext)
    return private_key.decrypt(
        raw,
        padding.OAEP(
            mgf=padding.MGF1(algorithm=hashes.SHA256()),
            algorithm=hashes.SHA256(),
            label=None,
        ),
    )


def _fetch_discord_fingerprint(super_props_b64: str) -> str:
    try:
        req = urllib.request.Request(
            "https://discord.com/api/v9/experiments",
            method="GET",
            headers={
                "accept": "*/*",
                "accept-language": "vi-VN,vi;q=0.9,en-US;q=0.8",
                "origin": "https://discord.com",
                "referer": "https://discord.com/login",
                "user-agent": USER_AGENT,
                "x-super-properties": super_props_b64,
            },
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        return str(data.get("fingerprint") or "").strip()
    except Exception:
        return ""


def _exchange_ticket_for_encrypted_token(ticket: str, super_props_b64: str) -> str:
    body = json.dumps({"ticket": ticket}).encode("utf-8")
    headers = {
        "accept": "*/*",
        "accept-language": "vi-VN,vi;q=0.9,en-US;q=0.8",
        "content-type": "application/json",
        "origin": "https://discord.com",
        "referer": "https://discord.com/login",
        "user-agent": USER_AGENT,
        "x-discord-locale": "vi",
        "x-discord-timezone": "Asia/Ho_Chi_Minh",
        "x-super-properties": super_props_b64,
    }
    fp = _fetch_discord_fingerprint(super_props_b64)
    if fp:
        headers["x-fingerprint"] = fp
    req = urllib.request.Request(
        REMOTE_AUTH_LOGIN_URL,
        data=body,
        method="POST",
        headers=headers,
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raw_err = ""
        try:
            raw_err = exc.read().decode("utf-8", errors="replace")
            err_json = json.loads(raw_err)
        except Exception:
            err_json = {}
        if isinstance(err_json, dict) and (err_json.get("captcha_key") or err_json.get("captcha_sitekey")):
            raise RuntimeError(
                "Discord yeu cau xac minh Captcha voi IP VPS nay — hay dung nut 'Dan Token' de dang nhap nhanh!"
            ) from exc
        detail = err_json.get("message") if isinstance(err_json, dict) and err_json.get("message") else raw_err[:160]
        raise RuntimeError(f"HTTP {exc.code}: {detail or exc.reason}") from exc
    enc = str(data.get("encrypted_token") or "").strip()
    if not enc:
        raise RuntimeError("Discord khong tra ve encrypted_token tu ticket QR.")
    return enc


def _parse_scanned_user_payload(raw_bytes: bytes) -> dict[str, Any]:
    # Format: "<id>:<discriminator>:<avatar_hash>:<username>"
    text = raw_bytes.decode("utf-8", errors="replace")
    parts = text.split(":", 3)
    uid = parts[0] if len(parts) > 0 else ""
    avatar_hash = parts[2] if len(parts) > 2 else ""
    username = parts[3] if len(parts) > 3 else "Discord User"
    avatar_url = None
    if uid and avatar_hash and avatar_hash != "0":
        ext = "gif" if avatar_hash.startswith("a_") else "png"
        avatar_url = f"https://cdn.discordapp.com/avatars/{uid}/{avatar_hash}.{ext}?size=128"
    return {
        "id": uid,
        "username": username,
        "avatar_url": avatar_url,
    }


class QrAuthManager:
    """Theo doi collection silo_qr_sessions va xu ly dang nhap QR cho acc phu."""

    def __init__(self, sync_client: SiloSyncClient, logger: ConsoleLogger) -> None:
        self.sync_client = sync_client
        self.logger = logger
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._active_sessions: set[str] = set()
        self._lock = threading.Lock()
        self._super_props_b64, _ = build_super_props()

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._poll_loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()

    def _poll_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                db = self.sync_client._get_db()
                if db is not None:
                    now = datetime.now(timezone.utc)
                    col = db[SILO_QR_COLLECTION]
                    pending = list(
                        col.find(
                            {
                                "status": "pending",
                                "expires_at": {"$gt": now},
                            }
                        ).limit(4)
                    )
                    for doc in pending:
                        sid = str(doc.get("_id") or "")
                        if not sid:
                            continue
                        with self._lock:
                            if sid in self._active_sessions:
                                continue
                            self._active_sessions.add(sid)
                        threading.Thread(
                            target=self._handle_session,
                            args=(doc,),
                            daemon=True,
                        ).start()
            except Exception:
                pass
            self._stop_event.wait(timeout=1.5)

    def _save_sub_account_token(self, user_id: str, slot: int, token: str) -> None:
        db = self.sync_client._get_db()
        if db is None:
            raise RuntimeError("Khong ket noi duoc MongoDB de luu token QR.")
        token_enc = encrypt_silo_secret(token)
        configs = db[SILO_CONFIG_COLLECTION]
        doc = configs.find_one({"_id": user_id}) or {}
        existing_subs = doc.get("sub_accounts") if isinstance(doc.get("sub_accounts"), list) else []

        next_subs: list[dict[str, Any]] = []
        for idx in (0, 1):
            found = next(
                (s for s in existing_subs if isinstance(s, dict) and int(s.get("slot", -1)) == idx),
                None,
            )
            base = dict(found) if found else {
                "slot": idx,
                "token_enc": None,
                "channel_id": "",
                "voice_camping_enabled": True,
                "follow_main_vc": True,
                "auto_stream": False,
                "voice_self_mute": True,
                "voice_self_deaf": False,
                "voice_self_video": False,
                "auto_watch_stream": True,
            }
            if idx == slot:
                base["token_enc"] = token_enc
                base["voice_camping_enabled"] = True
                base["follow_main_vc"] = True
                base["auto_watch_stream"] = True
            next_subs.append(base)

        now = datetime.now(timezone.utc)
        next_ver = int(doc.get("config_version") or 1) + 1
        configs.update_one(
            {"_id": user_id},
            {
                "$set": {
                    "id": user_id,
                    "sub_accounts": next_subs,
                    "config_version": next_ver,
                    "updated_at": now,
                }
            },
            upsert=True,
        )

    def _handle_session(self, doc: dict[str, Any]) -> None:
        sid = str(doc.get("_id") or "")
        user_id = str(doc.get("user_id") or "")
        slot = int(doc.get("slot", 0))
        ws: MiniWebSocket | None = None

        def _update(fields: dict[str, Any]) -> None:
            try:
                db = self.sync_client._get_db()
                if db is not None:
                    db[SILO_QR_COLLECTION].update_one(
                        {"_id": sid},
                        {"$set": {**fields, "updated_at": datetime.now(timezone.utc)}},
                    )
            except Exception:
                pass

        try:
            private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
            pub_der = private_key.public_key().public_bytes(
                encoding=serialization.Encoding.DER,
                format=serialization.PublicFormat.SubjectPublicKeyInfo,
            )
            encoded_pub = base64.b64encode(pub_der).decode("ascii")

            ws = MiniWebSocket(REMOTE_AUTH_HOST, path=REMOTE_AUTH_PATH, origin="https://discord.com")
            ws.connect()
            self.logger.info("qr-auth", f"[{user_id}] Bat dau phien QR cho Acc phu #{slot + 1}")

            hb_interval = 41.25
            last_hb = time.time()
            deadline = time.time() + 135.0
            last_cancel_check = time.time()

            while not self._stop_event.is_set() and time.time() < deadline and not ws.closed:
                now = time.time()
                if now - last_hb >= hb_interval:
                    ws.send(json.dumps({"op": "heartbeat"}))
                    last_hb = now

                if now - last_cancel_check >= 3.0:
                    last_cancel_check = now
                    try:
                        db = self.sync_client._get_db()
                        if db is not None:
                            cur = db[SILO_QR_COLLECTION].find_one({"_id": sid}, {"status": 1})
                            if not cur or cur.get("status") == "cancelled":
                                return
                    except Exception:
                        pass

                msg = ws.recv(timeout=1.0)
                if not msg:
                    continue
                op = msg.get("op")
                if op == "close":
                    _update({"status": "expired"})
                    return
                elif op == "hello":
                    hb_interval = max(10.0, float(msg.get("heartbeat_interval", 41250)) / 1000.0)
                    last_hb = time.time()
                    ws.send(json.dumps({"op": "init", "encoded_public_key": encoded_pub}))
                elif op == "nonce_proof":
                    enc_nonce = str(msg.get("encrypted_nonce") or "")
                    plain_nonce = _decrypt_oaep(private_key, enc_nonce)
                    # Remote Auth v2: gui thang plain_nonce dang base64url (khong bam SHA-256)
                    proof = base64.urlsafe_b64encode(plain_nonce).decode("ascii").rstrip("=")
                    ws.send(json.dumps({"op": "nonce_proof", "nonce": proof}))
                elif op == "pending_remote_init":
                    fp = str(msg.get("fingerprint") or "").strip()
                    if fp:
                        qr_url = f"https://discord.com/ra/{fp}"
                        _update({"status": "ready", "qr_url": qr_url})
                        self.logger.ok("qr-auth", f"[{user_id}] Da tao ma QR cho Acc phu #{slot + 1}")
                elif op == "pending_ticket":
                    enc_user = str(msg.get("encrypted_user_payload") or "")
                    scanned = None
                    if enc_user:
                        try:
                            scanned = _parse_scanned_user_payload(_decrypt_oaep(private_key, enc_user))
                        except Exception:
                            scanned = None
                    _update({"status": "scanned", "scanned_user": scanned})
                elif op == "pending_login":
                    ticket = str(msg.get("ticket") or "").strip()
                    if not ticket:
                        _update({"status": "failed", "error": "Discord khong tra ve ticket dang nhap."})
                        return
                    enc_token = _exchange_ticket_for_encrypted_token(ticket, self._super_props_b64)
                    plain_token = _decrypt_oaep(private_key, enc_token).decode("utf-8").strip()
                    if not plain_token:
                        _update({"status": "failed", "error": "Giai ma token QR that bai."})
                        return
                    self._save_sub_account_token(user_id, slot, plain_token)
                    _update({"status": "completed", "error": None})
                    self.logger.ok("qr-auth", f"[{user_id}] Dang nhap QR thanh cong cho Acc phu #{slot + 1}!")
                    return
                elif op == "cancel":
                    _update({"status": "cancelled", "error": "Nguoi dung da huy dang nhap tren dien thoai."})
                    return

            _update({"status": "expired"})
        except Exception as exc:
            err_msg = redact_secret(str(exc))
            self.logger.warn("qr-auth", f"Loi phien QR Acc phu #{slot + 1}: {err_msg}")
            _update({"status": "failed", "error": f"Loi tao/xac nhan ma QR: {err_msg}"})
        finally:
            if ws:
                try:
                    ws.close()
                except Exception:
                    pass
            with self._lock:
                self._active_sessions.discard(sid)
