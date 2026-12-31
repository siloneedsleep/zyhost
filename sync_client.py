"""Dong bo cau hinh & trang thai Silo Zone qua MongoDB chung va/hoac API Moonys."""
from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from crypto_utils import decrypt_silo_secret, redact_secret
from logger import ConsoleLogger

try:
    import certifi
except Exception:
    certifi = None

try:
    from pymongo import MongoClient
except Exception:
    MongoClient = None

SILO_CONFIG_COLLECTION = "silo_zone_config"
SILO_STATUS_COLLECTION = "silo_zone_status"
SILO_SUB_COLLECTION = "silo_zone_subscriptions"
SILO_DEFAULT_DOC_ID = "default"
SILO_DEFAULT_OWNER_ID = os.getenv("SILO_OWNER_USER_ID", "914831312295165982").strip() or "914831312295165982"


@dataclass
class SubAccountConfig:
    slot: int = 0
    token: str = ""
    channel_id: str = ""
    voice_camping_enabled: bool = True
    follow_main_vc: bool = True
    auto_stream: bool = False
    voice_self_mute: bool = True
    voice_self_deaf: bool = False
    voice_self_video: bool = False
    auto_watch_stream: bool = True


@dataclass
class SiloConfig:
    user_id: str = ""
    config_version: int = 0
    channel_id: str = ""
    auto_stream: bool = True
    voice_camping_enabled: bool = True
    voice_self_mute: bool = False
    voice_self_deaf: bool = False
    voice_self_video: bool = False
    auto_watch_stream: bool = True
    sub_accounts: list[SubAccountConfig] = field(default_factory=list)
    auto_stop_on_max_badge: bool = True
    alt_viewer_enabled: bool = False
    discord_token: str = ""
    alt_token: str = ""
    cf_cookie: str = ""
    voice_keeper_enabled: bool = False
    voice_keeper_channel_id: str = ""
    voice_keeper_self_mute: bool = True
    voice_keeper_self_deaf: bool = False
    voice_keeper_op20_enabled: bool = True
    voice_keeper_token: str = ""
    game_playtime_enabled: bool = False
    game_interval_minutes: int = 15
    game_batch_count: int = 1
    game_hours_per_game: float = 1.0
    game_fingerprints: list[str] = field(default_factory=list)
    game_claim_nonce: int = 0
    game_claim_count: int = 5
    game_claim_hours: float = 1.0
    presence_enabled: bool = True
    presence_status: str = "online"
    presence_type: int = 0
    presence_name: str = "Moonys Hub"
    presence_details: str = "Playground · AutoBadge 24/7"
    presence_state: str = "siloneedsleep.xyz/moonys"
    presence_large_image: str = ""
    presence_small_image: str = ""
    presence_application_id: str = ""
    presence_stream_url: str = ""
    presence_start_offset_seconds: int = 0
    presence_buttons: list[dict[str, str]] = field(default_factory=list)
    presence_engine: dict[str, Any] | None = None
    updated_at: str = ""

    def presence_signature(self) -> tuple[Any, ...]:
        btns = tuple(
            (str(b.get("label", "")).strip(), str(b.get("url", "")).strip())
            for b in self.presence_buttons[:2]
        )
        eng_json = (
            json.dumps(self.presence_engine, sort_keys=True, separators=(",", ":"))
            if isinstance(self.presence_engine, dict)
            else ""
        )
        return (
            self.presence_enabled,
            self.presence_status,
            self.presence_type,
            self.presence_name,
            self.presence_details,
            self.presence_state,
            self.presence_large_image,
            self.presence_small_image,
            self.presence_application_id,
            self.presence_stream_url,
            self.presence_start_offset_seconds,
            btns,
            eng_json,
        )


def _detect_max_badge_completion(
    total_stream_hours: float,
    total_game_hours: float,
    profile_badges: Any = None,
) -> tuple[bool, bool]:
    import re

    stream_maxed = float(total_stream_hours or 0.0) >= 5000.0
    game_maxed = float(total_game_hours or 0.0) >= 5000.0

    if isinstance(profile_badges, list):
        for badge in profile_badges:
            if not isinstance(badge, dict):
                continue
            bid = str(badge.get("id") or "").lower()
            desc = str(badge.get("description") or "").lower()
            combined = f"{bid} {desc}"

            if not stream_maxed and (
                "phenomenon" in combined
                or re.search(r"\b(stream|go_live|golive)[_-]?badge[_-]?10\b", bid)
                or (
                    re.search(r"\b(stream|go live|phát trực tiếp|phat truc tiep)\b", combined)
                    and re.search(r"(5[.,]?000|tier\s*10|cấp\s*10|cap\s*10)", combined)
                )
            ):
                stream_maxed = True

            if not game_maxed and (
                "bất diệt" in combined
                or "bat diet" in combined
                or "immortal" in combined
                or re.search(r"\b(game[_-]?playtime|playtime)[_-]?(badge[_-]?)?10\b", bid)
                or (
                    re.search(r"(playtime|thời gian chơi|thoi gian choi|game)", combined)
                    and re.search(r"(5[.,]?000|tier\s*10|cấp\s*10|cap\s*10)", combined)
                )
            ):
                game_maxed = True

    return stream_maxed, game_maxed


def _extract_snowflake(raw: str) -> str:
    val = (raw or "").strip()
    if not val:
        return ""
    import re

    m = re.search(r"channels/(?:\d+|@me)/(\d{17,20})", val)
    if m:
        return m.group(1)
    all_ids = re.findall(r"\d{17,20}", val)
    return all_ids[-1] if all_ids else val


class SiloSyncClient:
    """Uu tien MongoDB truc tiep (MONGO_URI); tu dong fallback sang API /api/silo-zone/sync."""

    def __init__(self, logger: ConsoleLogger) -> None:
        self.logger = logger
        self.mongo_uri = os.getenv("MONGO_URI", "").strip()
        self.mongo_db_name = (
            os.getenv("MONGO_DB_NAME", "").strip()
            or os.getenv("MONGO_DATABASE", "").strip()
            or "moonys"
        )
        self.sync_url = os.getenv("MOONYS_SYNC_URL", "").strip()
        self.sync_secret = os.getenv("SILO_SYNC_SECRET", "").strip()
        self.encryption_key = os.getenv("SILO_ENCRYPTION_KEY", "").strip()

        self._client: Any = None
        self._db: Any = None
        self._mongo_disabled_warned = False
        self._last_decrypt_error = ""
        self._mongo_fail_count = 0
        self._mongo_skip_until = 0.0
        self._mongo_warned_at = 0.0

    def _get_db(self) -> Any:
        if not self.mongo_uri:
            return None
        if MongoClient is None:
            if not self._mongo_disabled_warned:
                self.logger.warn("dong-bo", "Chua cai pymongo - chi dung API /api/silo-zone/sync")
                self._mongo_disabled_warned = True
            return None
        if self._db is None:
            kwargs: dict[str, Any] = {
                "maxPoolSize": 2,
                "minPoolSize": 0,
                "serverSelectionTimeoutMS": 6000,
                "connectTimeoutMS": 8000,
                "socketTimeoutMS": 15000,
                "retryWrites": True,
                "appName": "silo-zone-zyhost",
            }
            if certifi is not None and ("mongodb+srv://" in self.mongo_uri or "tls=true" in self.mongo_uri.lower()):
                kwargs["tlsCAFile"] = certifi.where()
            self._client = MongoClient(self.mongo_uri, **kwargs)
            self._db = self._client[self.mongo_db_name]
        return self._db

    def _decrypt_optional(self, enc_val: Any, env_fallback: str, field_name: str) -> str:
        if isinstance(enc_val, str) and enc_val.strip():
            try:
                return decrypt_silo_secret(enc_val.strip(), self.encryption_key)
            except Exception as exc:
                msg = f"Loi giai ma {field_name}: kiem tra SILO_ENCRYPTION_KEY ({exc})"
                if msg != self._last_decrypt_error:
                    self._last_decrypt_error = msg
                    self.logger.err("bao-mat", msg)
                return ""
        return env_fallback.strip()

    def _parse_config_doc(
        self,
        raw: dict[str, Any] | None,
        *,
        is_owner: bool = False,
    ) -> SiloConfig:
        doc = raw or {}
        raw_buttons = doc.get("presence_buttons")
        buttons: list[dict[str, str]] = []
        if isinstance(raw_buttons, list):
            for item in raw_buttons[:2]:
                if isinstance(item, dict):
                    lbl = str(item.get("label", "")).strip()[:32]
                    url = str(item.get("url", "")).strip()[:512]
                    if lbl and url.startswith(("https://", "http://")):
                        buttons.append({"label": lbl, "url": url})

        status_val = str(doc.get("presence_status", "online")).strip().lower()
        if status_val not in ("online", "idle", "dnd", "invisible"):
            status_val = "online"

        try:
            type_val = int(doc.get("presence_type", 0))
        except Exception:
            type_val = 0
        if type_val not in (0, 1, 2, 3, 4, 5):
            type_val = 0

        try:
            ver_val = max(1, int(doc.get("config_version", 1)))
        except Exception:
            ver_val = 1

        fallback_cid = os.getenv("STREAM_CHANNEL_ID", "") if is_owner else ""
        fallback_tok = os.getenv("DISCORD_TOKEN", "") if is_owner else ""
        fallback_alt = os.getenv("ALT_DISCORD_TOKEN", "") if is_owner else ""
        fallback_vk_tok = (
            os.getenv("VOICE_KEEPER_TOKEN", "") or os.getenv("ALT_DISCORD_TOKEN", "")
        ) if is_owner else ""
        fallback_vk_cid = os.getenv("VOICE_KEEPER_CHANNEL_ID", "") if is_owner else ""
        fallback_cf = os.getenv("CF_CLEARANCE_COOKIE", "") if is_owner else ""

        raw_cid = str(doc.get("channel_id", "") or fallback_cid).strip()
        raw_vk_cid = str(doc.get("voice_keeper_channel_id", "") or fallback_vk_cid).strip()
        updated_raw = doc.get("updated_at")
        updated_str = (
            updated_raw.isoformat()
            if isinstance(updated_raw, datetime)
            else str(updated_raw or "")
        )

        alt_tok_dec = self._decrypt_optional(
            doc.get("alt_token_enc"),
            fallback_alt,
            "alt_token_enc",
        ).strip().strip('"').strip("'").strip()
        vk_tok_dec = self._decrypt_optional(
            doc.get("voice_keeper_token_enc"),
            fallback_vk_tok,
            "voice_keeper_token_enc",
        ).strip().strip('"').strip("'").strip()
        main_tok_dec = self._decrypt_optional(
            doc.get("discord_token_enc"),
            fallback_tok,
            "discord_token_enc",
        ).strip().strip('"').strip("'").strip()

        parsed_subs: list[SubAccountConfig] = []
        raw_subs = doc.get("sub_accounts")
        if isinstance(raw_subs, list):
            for idx in (0, 1):
                found = next(
                    (s for s in raw_subs if isinstance(s, dict) and int(s.get("slot", -1)) == idx),
                    None,
                )
                if not found:
                    continue
                sub_tok = self._decrypt_optional(
                    found.get("token_enc"),
                    "",
                    f"sub_accounts[{idx}].token_enc",
                ).strip().strip('"').strip("'").strip()
                parsed_subs.append(
                    SubAccountConfig(
                        slot=idx,
                        token=sub_tok,
                        channel_id=_extract_snowflake(str(found.get("channel_id") or "")),
                        voice_camping_enabled=bool(found.get("voice_camping_enabled", True)),
                        follow_main_vc=bool(found.get("follow_main_vc", True)),
                        auto_stream=bool(found.get("auto_stream", False)),
                        voice_self_mute=bool(found.get("voice_self_mute", True)),
                        voice_self_deaf=bool(found.get("voice_self_deaf", False)),
                        voice_self_video=bool(found.get("voice_self_video", False)),
                        auto_watch_stream=bool(found.get("auto_watch_stream", True)),
                    )
                )

        return SiloConfig(
            user_id=str(doc.get("id") or doc.get("_id") or ""),
            config_version=ver_val,
            channel_id=_extract_snowflake(raw_cid),
            auto_stream=bool(doc.get("auto_stream", True)),
            voice_camping_enabled=bool(
                doc.get("voice_camping_enabled", doc.get("auto_stream", True))
            ),
            voice_self_mute=bool(doc.get("voice_self_mute", False)),
            voice_self_deaf=bool(doc.get("voice_self_deaf", False)),
            voice_self_video=bool(doc.get("voice_self_video", False)),
            auto_watch_stream=bool(doc.get("auto_watch_stream", True)),
            sub_accounts=parsed_subs,
            auto_stop_on_max_badge=bool(doc.get("auto_stop_on_max_badge", True)),
            alt_viewer_enabled=bool(doc.get("alt_viewer_enabled", False)),
            discord_token=main_tok_dec,
            alt_token=alt_tok_dec,
            cf_cookie=self._decrypt_optional(
                doc.get("cf_cookie_enc"),
                fallback_cf,
                "cf_cookie_enc",
            ),
            voice_keeper_enabled=bool(doc.get("voice_keeper_enabled", False)),
            voice_keeper_channel_id=_extract_snowflake(raw_vk_cid),
            voice_keeper_self_mute=bool(doc.get("voice_keeper_self_mute", True)),
            voice_keeper_self_deaf=bool(doc.get("voice_keeper_self_deaf", False)),
            voice_keeper_op20_enabled=bool(doc.get("voice_keeper_op20_enabled", True)),
            voice_keeper_token=vk_tok_dec,
            game_playtime_enabled=bool(doc.get("game_playtime_enabled", False)),
            game_interval_minutes=max(1, min(120, int(doc.get("game_interval_minutes", 15) or 15))),
            game_batch_count=max(1, min(250, int(doc.get("game_batch_count", 1) or 1))),
            game_hours_per_game=max(0.25, min(48.0, float(doc.get("game_hours_per_game", 1.0) or 1.0))),
            game_fingerprints=[
                ln.strip()
                for ln in self._decrypt_optional(
                    doc.get("game_fingerprint_enc"),
                    "",
                    "game_fingerprint_enc",
                ).splitlines()
                if ln.strip()
            ],
            game_claim_nonce=max(0, int(doc.get("game_claim_nonce", 0) or 0)),
            game_claim_count=max(1, min(500, int(doc.get("game_claim_count", 5) or 5))),
            game_claim_hours=max(0.25, min(48.0, float(doc.get("game_claim_hours", 1.0) or 1.0))),
            presence_enabled=bool(doc.get("presence_enabled", True)),
            presence_status=status_val,
            presence_type=type_val,
            presence_name=str(doc.get("presence_name", "Moonys Hub") or "")[:128],
            presence_details=str(doc.get("presence_details", "") or "")[:128],
            presence_state=str(doc.get("presence_state", "") or "")[:128],
            presence_large_image=str(doc.get("presence_large_image", "") or "")[:512],
            presence_small_image=str(doc.get("presence_small_image", "") or "")[:512],
            presence_application_id=str(doc.get("presence_application_id", "") or "")[:32],
            presence_stream_url=str(doc.get("presence_stream_url", "") or "")[:256],
            presence_start_offset_seconds=max(
                -1,
                min(315_360_000, int(doc.get("presence_start_offset_seconds", 0) or 0)),
            ),
            presence_buttons=buttons,
            presence_engine=(
                doc.get("presence_engine")
                if isinstance(doc.get("presence_engine"), dict)
                else None
            ),
            updated_at=updated_str,
        )

    def sync_heartbeat(self, payload: dict[str, Any]) -> tuple[SiloConfig | None, float | None, str]:
        """Gui heartbeat + nhan config moi nhat. Tra ve (config, total_stream_hours, mode)."""
        safe_payload = dict(payload)
        if safe_payload.get("last_error"):
            safe_payload["last_error"] = redact_secret(str(safe_payload["last_error"]))

        # Uu tien MongoDB truc tiep
        api_ok = bool(self.sync_url and self.sync_secret)
        mongo_on = bool(self.mongo_uri and MongoClient is not None)
        if mongo_on and api_ok and time.time() < self._mongo_skip_until:
            mongo_on = False
        if mongo_on:
            try:
                db = self._get_db()
                if db is not None:
                    now = datetime.now(timezone.utc)
                    statuses = db[SILO_STATUS_COLLECTION]
                    configs = db[SILO_CONFIG_COLLECTION]

                    delta_sec = float(safe_payload.get("delta_counted_seconds") or 0.0)
                    delta_hours = (delta_sec / 3600.0) if (0.0 < delta_sec <= 3600.0) else 0.0
                    delta_game_hours = float(safe_payload.get("delta_game_hours") or 0.0)
                    if not (0.0 < delta_game_hours <= 5000.0):
                        delta_game_hours = 0.0
                    delta_games = int(safe_payload.get("delta_games_claimed") or 0)
                    if not (0 < delta_games <= 500):
                        delta_games = 0

                    set_fields: dict[str, Any] = {
                        "id": SILO_DEFAULT_DOC_ID,
                        "is_online": bool(safe_payload.get("is_online", True)),
                        "stream_active": bool(safe_payload.get("stream_active", False)),
                        "viewers": max(0, int(safe_payload.get("viewers", 0) or 0)),
                        "counted_session_seconds": max(
                            0, int(safe_payload.get("counted_session_seconds", 0) or 0)
                        ),
                        "alt_viewer_online": bool(
                            safe_payload.get("voice_keeper_online")
                            or safe_payload.get("alt_viewer_online", False)
                        ),
                        "voice_keeper_online": bool(safe_payload.get("voice_keeper_online", False)),
                        "voice_keeper_watching_stream": bool(
                            safe_payload.get("voice_keeper_watching_stream", False)
                        ),
                        "voice_keeper_user_tag": safe_payload.get("voice_keeper_user_tag"),
                        "voice_keeper_channel_name": safe_payload.get("voice_keeper_channel_name"),
                        "voice_keeper_error": safe_payload.get("voice_keeper_error"),
                        "game_active": bool(safe_payload.get("game_active", False)),
                        "current_presence": safe_payload.get("current_presence"),
                        "last_error": safe_payload.get("last_error"),
                        "last_game_error": safe_payload.get("last_game_error"),
                        "last_heartbeat_at": now,
                    }
                    if safe_payload.get("last_game_name"):
                        set_fields["last_game_name"] = str(safe_payload["last_game_name"])[:128]
                    if isinstance(safe_payload.get("profile_badges"), list) and safe_payload["profile_badges"]:
                        set_fields["profile_badges"] = safe_payload["profile_badges"][:30]
                    if safe_payload.get("last_game_sync_at"):
                        try:
                            set_fields["last_game_sync_at"] = datetime.fromisoformat(
                                str(safe_payload["last_game_sync_at"]).replace("Z", "+00:00")
                            )
                        except Exception:
                            pass
                    if safe_payload.get("last_processed_claim_nonce") is not None:
                        set_fields["last_processed_claim_nonce"] = int(
                            safe_payload["last_processed_claim_nonce"]
                        )

                    existing = statuses.find_one(
                        {"_id": SILO_DEFAULT_DOC_ID}, {"total_stream_hours": 1}
                    )
                    if existing is not None:
                        inc_fields: dict[str, Any] = {}
                        if delta_hours > 0:
                            inc_fields["total_stream_hours"] = delta_hours
                        if delta_game_hours > 0:
                            inc_fields["total_game_hours"] = delta_game_hours
                        if delta_games > 0:
                            inc_fields["total_games_claimed"] = delta_games
                        update_op: dict[str, Any] = {"$set": set_fields}
                        if inc_fields:
                            update_op["$inc"] = inc_fields
                        statuses.update_one({"_id": SILO_DEFAULT_DOC_ID}, update_op)
                    else:
                        set_fields["total_stream_hours"] = delta_hours
                        set_fields["total_game_hours"] = delta_game_hours
                        set_fields["total_games_claimed"] = delta_games
                        statuses.update_one(
                            {"_id": SILO_DEFAULT_DOC_ID},
                            {"$set": set_fields},
                            upsert=True,
                        )

                    cfg_doc = configs.find_one({"_id": SILO_DEFAULT_DOC_ID})
                    st_doc = statuses.find_one(
                        {"_id": SILO_DEFAULT_DOC_ID}, {"total_stream_hours": 1}
                    )
                    total_hours = float((st_doc or {}).get("total_stream_hours", 0.0) or 0.0)
                    self._mongo_fail_count = 0
                    return self._parse_config_doc(cfg_doc, is_owner=True), round(total_hours, 3), "mongodb"
            except Exception as exc:
                self._mongo_fail_count += 1
                now_t = time.time()
                if now_t - self._mongo_warned_at > 120:
                    self._mongo_warned_at = now_t
                    short = redact_secret(str(exc), (self.mongo_uri,)).split(", Timeout")[0][:160]
                    hint = (
                        "chuyen sang API, thu lai MongoDB sau 5 phut"
                        if api_ok
                        else "them IP host vao Atlas Network Access (0.0.0.0/0) hoac dat MOONYS_SYNC_URL + SILO_SYNC_SECRET"
                    )
                    self.logger.warn("dong-bo", f"MongoDB loi ({short}) - {hint}")
                if api_ok and self._mongo_fail_count >= 2:
                    self._mongo_skip_until = now_t + 300
                    self._mongo_fail_count = 0
                try:
                    if self._client is not None:
                        self._client.close()
                except Exception:
                    pass
                self._client = None
                self._db = None

        # Fallback: HTTP POST /api/silo-zone/sync
        if self.sync_url and self.sync_secret:
            try:
                body = json.dumps(safe_payload).encode("utf-8")
                target_url = self.sync_url
                headers = {
                    "Content-Type": "application/json",
                    "Authorization": f"Bearer {self.sync_secret}",
                    "User-Agent": "SiloZone-zyhost/1.0",
                }
                data = None
                for _ in range(4):
                    req = urllib.request.Request(
                        target_url,
                        method="POST",
                        data=body,
                        headers=headers,
                    )
                    try:
                        with urllib.request.urlopen(req, timeout=12) as resp:
                            data = json.loads(resp.read().decode("utf-8"))
                        break
                    except urllib.error.HTTPError as exc:
                        if exc.code in (301, 302, 307, 308):
                            loc = exc.headers.get("Location") if exc.headers else None
                            if loc:
                                next_url = urllib.parse.urljoin(target_url, loc)
                                if exc.code in (301, 308):
                                    self.sync_url = next_url
                                target_url = next_url
                                continue
                        raise
                cfg_obj = data.get("config") if isinstance(data, dict) else None
                total_h = data.get("total_stream_hours") if isinstance(data, dict) else None
                return (
                    self._parse_config_doc(cfg_obj, is_owner=True),
                    float(total_h) if isinstance(total_h, (int, float)) else None,
                    "api",
                )
            except urllib.error.HTTPError as exc:
                self.logger.warn("dong-bo", f"API /api/silo-zone/sync tra HTTP {exc.code}")
            except Exception as exc:
                self.logger.warn("dong-bo", f"Loi goi API /api/silo-zone/sync: {exc}")

        return None, None, "none"

    def _post_sync_api(self, payload: dict[str, Any]) -> dict[str, Any] | None:
        if not (self.sync_url and self.sync_secret):
            return None
        try:
            body = json.dumps(payload).encode("utf-8")
            target_url = self.sync_url
            headers = {
                "Content-Type": "application/json",
                "Authorization": f"Bearer {self.sync_secret}",
                "User-Agent": "SiloZone-zyhost/1.0",
            }
            for _ in range(4):
                req = urllib.request.Request(
                    target_url,
                    method="POST",
                    data=body,
                    headers=headers,
                )
                try:
                    with urllib.request.urlopen(req, timeout=15) as resp:
                        parsed = json.loads(resp.read().decode("utf-8"))
                    return parsed if isinstance(parsed, dict) else None
                except urllib.error.HTTPError as exc:
                    if exc.code in (301, 302, 307, 308):
                        loc = exc.headers.get("Location") if exc.headers else None
                        if loc:
                            next_url = urllib.parse.urljoin(target_url, loc)
                            if exc.code in (301, 308):
                                self.sync_url = next_url
                            target_url = next_url
                            continue
                    raise
        except urllib.error.HTTPError as exc:
            self.logger.warn("dong-bo", f"API /api/silo-zone/sync tra HTTP {exc.code}")
        except Exception as exc:
            self.logger.warn("dong-bo", f"Loi goi API /api/silo-zone/sync: {exc}")
        return None

    def sync_heartbeat_multi(
        self,
        workers_payload: dict[str, dict[str, Any]],
    ) -> tuple[dict[str, SiloConfig] | None, dict[str, float], str]:
        """Dong bo multi-tenant cho toan bo user con han (+ Owner)."""
        safe_workers: dict[str, dict[str, Any]] = {}
        for uid, pl in workers_payload.items():
            copied = dict(pl)
            if copied.get("last_error"):
                copied["last_error"] = redact_secret(str(copied["last_error"]))
            if copied.get("voice_keeper_error"):
                copied["voice_keeper_error"] = redact_secret(str(copied["voice_keeper_error"]))
            safe_workers[uid] = copied

        api_ok = bool(self.sync_url and self.sync_secret)
        mongo_on = bool(self.mongo_uri and MongoClient is not None)
        if mongo_on and api_ok and time.time() < self._mongo_skip_until:
            mongo_on = False

        if mongo_on:
            try:
                db = self._get_db()
                if db is not None:
                    now = datetime.now(timezone.utc)
                    statuses = db[SILO_STATUS_COLLECTION]
                    configs = db[SILO_CONFIG_COLLECTION]
                    subs = db[SILO_SUB_COLLECTION]

                    for uid, safe_payload in safe_workers.items():
                        delta_sec = float(safe_payload.get("delta_counted_seconds") or 0.0)
                        delta_hours = (delta_sec / 3600.0) if (0.0 < delta_sec <= 3600.0) else 0.0
                        delta_game_hours = float(safe_payload.get("delta_game_hours") or 0.0)
                        if not (0.0 < delta_game_hours <= 5000.0):
                            delta_game_hours = 0.0
                        delta_games = int(safe_payload.get("delta_games_claimed") or 0)
                        if not (0 < delta_games <= 500):
                            delta_games = 0

                        set_fields: dict[str, Any] = {
                            "id": uid,
                            "is_online": bool(safe_payload.get("is_online", True)),
                            "voice_connected": bool(safe_payload.get("voice_connected", False)),
                            "voice_guild_name": safe_payload.get("voice_guild_name"),
                            "watching_stream": bool(safe_payload.get("watching_stream", False)),
                            "watching_stream_key": safe_payload.get("watching_stream_key"),
                            "stream_active": bool(safe_payload.get("stream_active", False)),
                            "viewers": max(0, int(safe_payload.get("viewers", 0) or 0)),
                            "counted_session_seconds": max(
                                0, int(safe_payload.get("counted_session_seconds", 0) or 0)
                            ),
                            "alt_viewer_online": bool(
                                safe_payload.get("voice_keeper_online")
                                or safe_payload.get("alt_viewer_online", False)
                            ),
                            "voice_keeper_online": bool(
                                safe_payload.get("voice_keeper_online", False)
                            ),
                            "voice_keeper_watching_stream": bool(
                                safe_payload.get("voice_keeper_watching_stream", False)
                            ),
                            "voice_keeper_user_tag": safe_payload.get("voice_keeper_user_tag"),
                            "voice_keeper_channel_name": safe_payload.get(
                                "voice_keeper_channel_name"
                            ),
                            "voice_keeper_error": safe_payload.get("voice_keeper_error"),
                            "game_active": bool(safe_payload.get("game_active", False)),
                            "current_presence": safe_payload.get("current_presence"),
                            "last_error": safe_payload.get("last_error"),
                            "last_game_error": safe_payload.get("last_game_error"),
                            "last_heartbeat_at": now,
                        }
                        if safe_payload.get("voice_joined_at"):
                            try:
                                set_fields["voice_joined_at"] = datetime.fromisoformat(
                                    str(safe_payload["voice_joined_at"]).replace("Z", "+00:00")
                                )
                            except Exception:
                                pass
                        elif safe_payload.get("voice_joined_at") is None:
                            set_fields["voice_joined_at"] = None
                        if isinstance(safe_payload.get("available_voice_channels"), list):
                            set_fields["available_voice_channels"] = safe_payload["available_voice_channels"][:200]
                        if isinstance(safe_payload.get("sub_statuses"), list):
                            set_fields["sub_statuses"] = safe_payload["sub_statuses"][:2]
                        if safe_payload.get("last_game_name"):
                            set_fields["last_game_name"] = str(safe_payload["last_game_name"])[:128]
                        if isinstance(safe_payload.get("profile_badges"), list) and safe_payload["profile_badges"]:
                            set_fields["profile_badges"] = safe_payload["profile_badges"][:30]
                        if safe_payload.get("last_game_sync_at"):
                            try:
                                set_fields["last_game_sync_at"] = datetime.fromisoformat(
                                    str(safe_payload["last_game_sync_at"]).replace("Z", "+00:00")
                                )
                            except Exception:
                                pass
                        if safe_payload.get("last_processed_claim_nonce") is not None:
                            set_fields["last_processed_claim_nonce"] = int(
                                safe_payload["last_processed_claim_nonce"]
                            )

                        existing = statuses.find_one({"_id": uid}, {"total_stream_hours": 1})
                        if existing is not None:
                            inc_fields: dict[str, Any] = {}
                            if delta_hours > 0:
                                inc_fields["total_stream_hours"] = delta_hours
                            if delta_game_hours > 0:
                                inc_fields["total_game_hours"] = delta_game_hours
                            if delta_games > 0:
                                inc_fields["total_games_claimed"] = delta_games
                            update_op: dict[str, Any] = {"$set": set_fields}
                            if inc_fields:
                                update_op["$inc"] = inc_fields
                            statuses.update_one({"_id": uid}, update_op)
                        else:
                            set_fields["total_stream_hours"] = delta_hours
                            set_fields["total_game_hours"] = delta_game_hours
                            set_fields["total_games_claimed"] = delta_games
                            statuses.update_one({"_id": uid}, {"$set": set_fields}, upsert=True)

                    active_ids: set[str] = {SILO_DEFAULT_OWNER_ID}
                    for sdoc in subs.find({"expires_at": {"$gt": now}}, {"_id": 1, "user_id": 1}):
                        suid = str(sdoc.get("user_id") or sdoc.get("_id") or "").strip()
                        if suid.isdigit():
                            active_ids.add(suid)

                    active_list = sorted(active_ids)
                    cfg_map: dict[str, SiloConfig] = {}
                    hours_map: dict[str, float] = {}
                    for uid in active_list:
                        cdoc = configs.find_one({"_id": uid})
                        if cdoc is None and uid == SILO_DEFAULT_OWNER_ID:
                            cdoc = configs.find_one({"_id": SILO_DEFAULT_DOC_ID})
                        parsed = self._parse_config_doc(
                            cdoc, is_owner=(uid == SILO_DEFAULT_OWNER_ID)
                        )
                        parsed.user_id = uid
                        stdoc = statuses.find_one(
                            {"_id": uid},
                            {
                                "total_stream_hours": 1,
                                "total_game_hours": 1,
                                "profile_badges": 1,
                            },
                        )
                        stream_h = round(
                            float((stdoc or {}).get("total_stream_hours", 0.0) or 0.0), 3
                        )
                        game_h = round(
                            float((stdoc or {}).get("total_game_hours", 0.0) or 0.0), 3
                        )

                        if parsed.auto_stop_on_max_badge and (
                            parsed.auto_stream or parsed.game_playtime_enabled
                        ):
                            stream_maxed, game_maxed = _detect_max_badge_completion(
                                stream_h,
                                game_h,
                                (stdoc or {}).get("profile_badges"),
                            )
                            cfg_patch: dict[str, Any] = {}
                            st_patch: dict[str, Any] = {}
                            if stream_maxed and parsed.auto_stream:
                                cfg_patch["auto_stream"] = False
                                parsed.auto_stream = False
                                st_patch["last_error"] = (
                                    "Da dat Full Huy hieu Stream (Cap 10 · 5.000h) — tu dong tat Auto Stream de bao ve tai khoan."
                                )
                                self.logger.ok(
                                    "bao-ve",
                                    f"[{uid}] Da dat Full Huy hieu Stream (5.000h) — tu dong tat Auto Stream!",
                                )
                            if game_maxed and parsed.game_playtime_enabled:
                                cfg_patch["game_playtime_enabled"] = False
                                parsed.game_playtime_enabled = False
                                st_patch["last_game_error"] = (
                                    "Da dat Full Huy hieu Thoi gian choi (Cap 10 · 5.000h) — tu dong tat cay game de bao ve tai khoan."
                                )
                                self.logger.ok(
                                    "bao-ve",
                                    f"[{uid}] Da dat Full Huy hieu Game Playtime (5.000h) — tu dong tat cay game!",
                                )
                            if cfg_patch:
                                parsed.config_version += 1
                                cfg_patch["config_version"] = parsed.config_version
                                cfg_patch["updated_at"] = now
                                configs.update_one(
                                    {"_id": uid}, {"$set": cfg_patch}, upsert=True
                                )
                                if st_patch:
                                    statuses.update_one({"_id": uid}, {"$set": st_patch})

                        cfg_map[uid] = parsed
                        hours_map[uid] = stream_h
                    self._mongo_fail_count = 0
                    return cfg_map, hours_map, "mongodb"
            except Exception as exc:
                self._mongo_fail_count += 1
                now_t = time.time()
                if now_t - self._mongo_warned_at > 120:
                    self._mongo_warned_at = now_t
                    short = redact_secret(str(exc), (self.mongo_uri,)).split(", Timeout")[0][:160]
                    hint = (
                        "chuyen sang API, thu lai MongoDB sau 5 phut"
                        if api_ok
                        else "them IP host vao Atlas Network Access (0.0.0.0/0) hoac dat MOONYS_SYNC_URL + SILO_SYNC_SECRET"
                    )
                    self.logger.warn("dong-bo", f"MongoDB loi ({short}) - {hint}")
                if api_ok and self._mongo_fail_count >= 2:
                    self._mongo_skip_until = now_t + 300
                    self._mongo_fail_count = 0
                try:
                    if self._client is not None:
                        self._client.close()
                except Exception:
                    pass
                self._client = None
                self._db = None

        data = self._post_sync_api({"workers": safe_workers})
        if data is not None:
            raw_configs = data.get("configs")
            raw_hours = data.get("total_stream_hours_map")
            cfg_map = {}
            hours_map = {}
            if isinstance(raw_configs, dict):
                for uid, cobj in raw_configs.items():
                    uid_str = str(uid)
                    parsed = self._parse_config_doc(
                        cobj if isinstance(cobj, dict) else None,
                        is_owner=(uid_str == SILO_DEFAULT_OWNER_ID),
                    )
                    parsed.user_id = uid_str
                    cfg_map[uid_str] = parsed
                if isinstance(raw_hours, dict):
                    for uid, hval in raw_hours.items():
                        if isinstance(hval, (int, float)):
                            hours_map[str(uid)] = round(float(hval), 3)
                return cfg_map, hours_map, "api"
            single_cfg = data.get("config")
            if isinstance(single_cfg, dict):
                parsed = self._parse_config_doc(single_cfg, is_owner=True)
                parsed.user_id = SILO_DEFAULT_OWNER_ID
                cfg_map[SILO_DEFAULT_OWNER_ID] = parsed
                total_h = data.get("total_stream_hours")
                if isinstance(total_h, (int, float)):
                    hours_map[SILO_DEFAULT_OWNER_ID] = round(float(total_h), 3)
                return cfg_map, hours_map, "api"

        return None, {}, "none"

    def close(self) -> None:
        if self._client is not None:
            try:
                self._client.close()
            except Exception:
                pass
            self._client = None
            self._db = None
