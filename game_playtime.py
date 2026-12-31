"""Engine headless cay Huy hieu Thoi gian choi game (Discord /api/v9/science).

Ke thua logic cot loi tu https://github.com/siloneedsleep/autobadge (games.py),
chay song song 24/7 tren Pterodactyl Linux khong can input().
"""
from __future__ import annotations

import json
import os
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Sequence

from crypto_utils import redact_secret
from logger import ConsoleLogger
from streamer import USER_AGENT, build_super_props
from sync_client import SiloConfig

REST_IDENTITY_URL = "https://discord.com/api/v9/users/@me?with_analytics_token=true"
TELEMETRY_INGEST_URL = "https://discord.com/api/v9/science"
DISCORD_CATALOG_URL = "https://cdn.discordapp.com/detectables/games.json"

DISPATCH_BATCH_LIMIT = 50
NETWORK_COOLDOWN_SEC = 0.3
ANALYTICS_TOKEN_MAX_AGE = 12 * 3600
CATALOG_CACHE_PATH = Path(tempfile.gettempdir()) / "silo_discord_games_catalog.json"
CATALOG_CACHE_TTL_SEC = 24 * 3600


@dataclass(frozen=True)
class DetectableTitle:
    title_id: str
    display_name: str
    binary_name: str


def _normalize_cookie_header(raw_cookie: str) -> str:
    val = (raw_cookie or "").strip()
    if not val:
        return ""
    if "=" not in val:
        return f"cf_clearance={val}"
    return val


def _identify_windows_binary(game_record: dict[str, Any]) -> str:
    for target in game_record.get("executables", []):
        if isinstance(target, dict) and target.get("os") == "win32" and target.get("name"):
            return str(target["name"])
    return "game.exe"


def _parse_catalog(raw_json: str) -> list[DetectableTitle]:
    payload = json.loads(raw_json)
    catalog: list[DetectableTitle] = []
    seen: set[str] = set()
    if not isinstance(payload, list):
        return catalog
    for item in payload:
        if not isinstance(item, dict):
            continue
        rid = str(item.get("id", ""))
        if not rid.isdigit() or rid in seen:
            continue
        exes = item.get("executables", [])
        if not isinstance(exes, list):
            continue
        if not any(isinstance(e, dict) and e.get("os") == "win32" and e.get("name") for e in exes):
            continue
        seen.add(rid)
        catalog.append(
            DetectableTitle(rid, str(item.get("name", "Unknown Game")), _identify_windows_binary(item))
        )
    return catalog


class GamePlaytimeEngine:
    """Chay ngam song song trong zyhost: ho tro ca tu dong 24/7 lan gui nhanh 1-click tu web."""

    def __init__(self, logger: ConsoleLogger, user_id: str = "") -> None:
        self.logger = logger
        self.user_id = str(user_id or "").strip()
        self._lock = threading.RLock()
        self._stop_event = threading.Event()
        self._wake_event = threading.Event()

        self.config: SiloConfig | None = None
        self._token_for_analytics = ""
        self._analytics_token = ""
        self._analytics_fetched_at = 0.0

        self._super_props_b64, _ = build_super_props()
        self._hb_session_id = str(uuid.uuid4())
        self._launch_sig = str(uuid.uuid4())
        self._seq = 0

        self._catalog: list[DetectableTitle] = []
        self._catalog_cursor = 0
        self._fp_cursor = 0

        self._pending_game_hours = 0.0
        self._pending_games_claimed = 0
        self.last_game_name: str | None = None
        self.last_game_sync_at: str | None = None
        self.last_game_error: str | None = None
        self.last_processed_claim_nonce: int | None = None

        self._next_auto_run_ts = 0.0
        self._auth_blocked_version = -1
        self._thread: threading.Thread | None = None

        raw_sync_url = os.getenv("MOONYS_SYNC_URL", "").strip()
        self._sync_secret = os.getenv("SILO_SYNC_SECRET", "").strip()
        self._science_proxy_url = ""
        if raw_sync_url and self._sync_secret:
            if raw_sync_url.rstrip("/").endswith("/sync"):
                self._science_proxy_url = raw_sync_url.rstrip("/")[:-5] + "/science"
            else:
                self._science_proxy_url = raw_sync_url.rstrip("/") + "/science"

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        self._wake_event.set()

    def seed_processed_nonce(self, nonce: int | None) -> None:
        with self._lock:
            if self.last_processed_claim_nonce is None and nonce is not None:
                self.last_processed_claim_nonce = max(0, int(nonce))

    def set_gateway_analytics_token(self, analytics_token: str, discord_token: str) -> None:
        """Nhan analytics_token truc tiep tu Gateway READY (khong can goi REST -> tranh HTTP 429)."""
        atoken = (analytics_token or "").strip()
        if not atoken:
            return
        with self._lock:
            self._analytics_token = atoken
            self._token_for_analytics = discord_token
            self._analytics_fetched_at = time.time()
            if self.last_game_error and "analytics_token" in self.last_game_error:
                self.last_game_error = None
            self._wake_event.set()
        self.logger.ok("game", "Da nhan analytics_token truc tiep tu Gateway READY (khong bi 429)")

    def apply_config(self, cfg: SiloConfig) -> None:
        with self._lock:
            old = self.config
            self.config = cfg
            if self.last_processed_claim_nonce is None:
                # Khoi tao lan dau: khong tu ban lai lenh cu truoc khi khoi dong container
                self.last_processed_claim_nonce = cfg.game_claim_nonce
            if self._token_for_analytics != cfg.discord_token:
                self._analytics_token = ""
                self._analytics_fetched_at = 0.0
                self._token_for_analytics = cfg.discord_token
            if old is None or old.config_version != cfg.config_version:
                self._auth_blocked_version = -1
                if cfg.game_playtime_enabled and (old is None or not old.game_playtime_enabled):
                    # Vua bat tu dong -> chay luot dau sau 5 giay
                    self._next_auto_run_ts = time.time() + 5.0
            self._wake_event.set()

    def build_status_fields(self, is_online: bool = True) -> dict[str, Any]:
        with self._lock:
            delta_h = self._pending_game_hours
            delta_g = self._pending_games_claimed
            self._pending_game_hours = 0.0
            self._pending_games_claimed = 0
            enabled = bool(self.config and self.config.game_playtime_enabled)
            has_creds = bool(self.config and self.config.discord_token)
            active = bool(is_online and enabled and has_creds and self._auth_blocked_version == -1)
            out: dict[str, Any] = {
                "game_active": active,
                "delta_game_hours": round(delta_h, 4),
                "delta_games_claimed": delta_g,
                "last_game_error": self.last_game_error,
            }
            if self.last_game_name:
                out["last_game_name"] = self.last_game_name
            if self.last_game_sync_at:
                out["last_game_sync_at"] = self.last_game_sync_at
            if self.last_processed_claim_nonce is not None:
                out["last_processed_claim_nonce"] = self.last_processed_claim_nonce
            return out

    def _next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def _ensure_catalog(self) -> list[DetectableTitle]:
        if self._catalog:
            return self._catalog
        try:
            if CATALOG_CACHE_PATH.exists():
                age = time.time() - CATALOG_CACHE_PATH.stat().st_mtime
                if age < CATALOG_CACHE_TTL_SEC:
                    titles = _parse_catalog(CATALOG_CACHE_PATH.read_text(encoding="utf-8"))
                    if titles:
                        self._catalog = titles
                        self.logger.ok("game", f"Da tai {len(titles)} tua game tu cache")
                        return self._catalog
        except Exception:
            pass

        try:
            req = urllib.request.Request(DISCORD_CATALOG_URL, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=25) as resp:
                raw = resp.read().decode("utf-8")
            titles = _parse_catalog(raw)
            if titles:
                self._catalog = titles
                try:
                    CATALOG_CACHE_PATH.write_text(raw, encoding="utf-8")
                except Exception:
                    pass
                self.logger.ok("game", f"Da tai danh muc {len(titles)} tua game Discord")
                return self._catalog
        except Exception as exc:
            self.logger.warn("game", f"Khong the tai danh muc game Discord: {exc}")
        return self._catalog

    def _call_science_proxy(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]] | None:
        if not self._science_proxy_url or not self._sync_secret:
            return None
        req_payload = dict(payload)
        if self.user_id and "user_id" not in req_payload:
            req_payload["user_id"] = self.user_id
        body = json.dumps(req_payload).encode("utf-8")
        target_url = self._science_proxy_url
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {self._sync_secret}",
            "User-Agent": "SiloZone-zyhost/1.0",
        }
        for _ in range(4):
            req = urllib.request.Request(target_url, data=body, method="POST", headers=headers)
            try:
                with urllib.request.urlopen(req, timeout=20) as resp:
                    data = json.loads(resp.read().decode("utf-8"))
                if isinstance(data, dict):
                    return int(data.get("status") or 0), data
                return None
            except urllib.error.HTTPError as exc:
                if exc.code in (301, 302, 307, 308):
                    loc = exc.headers.get("Location") if exc.headers else None
                    if loc:
                        next_url = urllib.parse.urljoin(target_url, loc)
                        if exc.code in (301, 308):
                            self._science_proxy_url = next_url
                        target_url = next_url
                        continue
                self.logger.warn("game", f"Proxy Vercel /science tra HTTP {exc.code}")
                return None
            except Exception as exc:
                self.logger.warn("game", f"Loi goi proxy Vercel /science: {exc}")
                return None
        return None

    def _ensure_analytics_token(self, token: str, cookie: str = "") -> str:
        now = time.time()
        with self._lock:
            if (
                self._analytics_token
                and self._token_for_analytics == token
                and (now - self._analytics_fetched_at) < ANALYTICS_TOKEN_MAX_AGE
            ):
                return self._analytics_token

        proxy_res = self._call_science_proxy(
            {
                "action": "analytics_token",
                "user_agent": USER_AGENT,
                "super_properties": self._super_props_b64,
            }
        )
        if proxy_res is not None:
            p_status, p_data = proxy_res
            atoken = str(p_data.get("analytics_token") or "")
            if p_status == 200 and atoken:
                with self._lock:
                    self._analytics_token = atoken
                    self._token_for_analytics = token
                    self._analytics_fetched_at = now
                return atoken
            if p_status == 429:
                raise urllib.error.HTTPError(
                    self._science_proxy_url, 429, "Too Many Requests", {}, None
                )
            if p_status in (401, 403):
                raise urllib.error.HTTPError(
                    self._science_proxy_url, p_status, "Unauthorized", {}, None
                )

        headers = {
            "authorization": token,
            "user-agent": USER_AGENT,
            "x-super-properties": self._super_props_b64,
        }
        norm_cookie = _normalize_cookie_header(cookie)
        if norm_cookie:
            headers["cookie"] = norm_cookie
        req = urllib.request.Request(REST_IDENTITY_URL, headers=headers)
        with urllib.request.urlopen(req, timeout=15) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        atoken = str(data.get("analytics_token") or "")
        if not atoken:
            raise RuntimeError("Discord khong tra ve analytics_token")
        with self._lock:
            self._analytics_token = atoken
            self._token_for_analytics = token
            self._analytics_fetched_at = now
        return atoken

    def _pick_titles(self, count: int) -> list[DetectableTitle]:
        catalog = self._ensure_catalog()
        if not catalog:
            return []
        take = max(1, min(count, len(catalog)))
        picked: list[DetectableTitle] = []
        for _ in range(take):
            picked.append(catalog[self._catalog_cursor % len(catalog)])
            self._catalog_cursor = (self._catalog_cursor + 1) % len(catalog)
        return picked

    def _build_session_events(
        self, title: DetectableTitle, duration_ms: int, fingerprint: str
    ) -> list[dict[str, Any]]:
        session_id = str(uuid.uuid4())
        now_ms = int(time.time() * 1000)
        origin_ms = max(0, now_ms - duration_ms)

        def hb(dur: int, is_init: bool, is_final: bool, ts_ms: int) -> dict[str, Any]:
            return {
                "type": "running_game_heartbeat",
                "properties": {
                    "client_track_timestamp": ts_ms,
                    "client_heartbeat_session_id": self._hb_session_id,
                    "event_sequence_number": self._next_seq(),
                    "game_id": title.title_id,
                    "game_name": title.display_name,
                    "game_metadata": None,
                    "game_executable": title.binary_name,
                    "game_detection_enabled": True,
                    "initial_heartbeat": is_init,
                    "final_heartbeat": is_final,
                    "game_session_id": session_id,
                    "duration_tracked_ms": dur,
                    "rtc_connection_id": None,
                    "media_session_id": None,
                    "launch_signature": self._launch_sig,
                    "client_app_state": "focused",
                    "client_send_timestamp": ts_ms,
                },
            }

        launch_props: dict[str, Any] = {
            "client_track_timestamp": origin_ms,
            "client_heartbeat_session_id": self._hb_session_id,
            "event_sequence_number": self._next_seq(),
            "game": title.display_name,
            "game_id": title.title_id,
            "verified": True,
            "elevated": False,
            "is_launcher": False,
            "game_platform": "desktop",
            "detection_method": "verified_game",
            "is_overlay_enabled": False,
            "is_overlay_game_enabled": True,
            "is_overlay_game_source": "OOP_DEFAULT_DATABASE",
            "fullscreen_type": "UNKNOWN",
            "hardware_display_count": 1,
            "overlay_method": "Disabled",
            "activity_status_enabled": True,
            "activity_status_shared_guilds": [],
            "current_user_status": "online",
            "game_detection_enabled": True,
            "executable_path": title.binary_name,
            "voice_channel_id": None,
            "voice_channel_type": None,
            "voice_channel_bitrate": None,
            "voice_channel_guild_id": None,
            "hidden_by_distributor": False,
            "game_metadata": None,
            "client_performance_cpu": None,
            "client_performance_memory": None,
            "cpu_core_count": None,
            "accessibility_features": 0,
            "rendered_locale": "en-US",
            "launch_signature": self._launch_sig,
            "client_rtc_state": None,
            "client_app_state": "focused",
            "client_send_timestamp": now_ms,
        }
        if fingerprint:
            launch_props["executable_fingerprint"] = fingerprint

        return [
            hb(0, True, False, origin_ms),
            {"type": "launch_game", "properties": launch_props},
            hb(duration_ms, False, True, now_ms),
        ]

    def _post_batch(self, token: str, cookie: str, analytics_token: str, events: Sequence[dict[str, Any]]) -> int:
        # Uu tien chuyen tiep qua Vercel /api/silo-zone/science de tranh IP Pterodactyl bi Discord 429
        proxy_res = self._call_science_proxy(
            {
                "action": "science",
                "analytics_token": analytics_token,
                "events": list(events),
                "user_agent": USER_AGENT,
                "super_properties": self._super_props_b64,
            }
        )
        if proxy_res is not None:
            p_status, _ = proxy_res
            if p_status > 0:
                return p_status

        envelope = {"token": analytics_token, "events": list(events)}
        body = json.dumps(envelope).encode("utf-8")
        norm_cookie = _normalize_cookie_header(cookie)
        headers = {
            "accept": "*/*",
            "accept-language": "en-US",
            "authorization": token,
            "content-type": "application/json",
            "origin": "https://discord.com",
            "referer": "https://discord.com/channels/@me",
            "user-agent": USER_AGENT,
            "x-debug-options": "bugReporterEnabled",
            "x-discord-locale": "en-US",
            "x-discord-timezone": "UTC",
            "x-super-properties": self._super_props_b64,
        }
        if norm_cookie:
            headers["cookie"] = norm_cookie
        req = urllib.request.Request(
            TELEMETRY_INGEST_URL,
            data=body,
            method="POST",
            headers=headers,
        )
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                return resp.status
        except urllib.error.HTTPError as err:
            if err.code == 403 and norm_cookie:
                # Thu gui lai khong kem cookie neu cf_clearance bi lech IP / het han
                retry_headers = {k: v for k, v in headers.items() if k != "cookie"}
                try:
                    req2 = urllib.request.Request(
                        TELEMETRY_INGEST_URL,
                        data=body,
                        method="POST",
                        headers=retry_headers,
                    )
                    with urllib.request.urlopen(req2, timeout=15) as resp2:
                        return resp2.status
                except urllib.error.HTTPError as err2:
                    return err2.code
                except Exception:
                    return err.code
            return err.code
        except Exception:
            return 0

    def _run_batch(self, cfg: SiloConfig, count: int, hours_per_game: float, reason: str) -> None:
        if not cfg.discord_token:
            self.last_game_error = "Chua co Main Discord Token de gui gio choi game."
            return

        try:
            analytics_token = self._ensure_analytics_token(cfg.discord_token, cfg.cf_cookie)
        except urllib.error.HTTPError as exc:
            if exc.code == 429:
                retry_after = 120.0
                try:
                    retry_after = max(60.0, float(exc.headers.get("Retry-After", "120")))
                except Exception:
                    pass
                self._next_auto_run_ts = time.time() + retry_after
                self.last_game_error = f"Tam bi gioi han toc do (HTTP 429) — tu dong thu lai sau {int(retry_after)}s."
                self.logger.warn("game", self.last_game_error)
            else:
                self.last_game_error = f"Khong lay duoc analytics_token (HTTP {exc.code})"
                self.logger.err("game", self.last_game_error)
            return
        except Exception as exc:
            self.last_game_error = f"Khong lay duoc analytics_token ({redact_secret(str(exc), (cfg.discord_token,))})"
            self.logger.err("game", self.last_game_error)
            return

        titles = self._pick_titles(count)
        if not titles:
            self.last_game_error = "Khong tai duoc danh muc game Discord."
            return

        duration_ms = max(60_000, int(hours_per_game * 3600 * 1000))
        accepted = 0
        last_title_name = titles[-1].display_name
        fps = cfg.game_fingerprints
        fp_info = f" · xoay tua {len(fps)} EF" if fps else ""
        self.logger.info(
            "game",
            f"Bat dau gui ({reason}): {len(titles)} game x {hours_per_game:g}h{fp_info}...",
        )

        for idx in range(0, len(titles), DISPATCH_BATCH_LIMIT):
            if self._stop_event.is_set():
                break
            chunk = titles[idx : idx + DISPATCH_BATCH_LIMIT]
            events: list[dict[str, Any]] = []
            for title in chunk:
                fp = ""
                if fps:
                    fp = fps[self._fp_cursor % len(fps)]
                    self._fp_cursor = (self._fp_cursor + 1) % len(fps)
                events.extend(self._build_session_events(title, duration_ms, fp))

            status_code = 0
            for attempt in range(3):
                status_code = self._post_batch(cfg.discord_token, cfg.cf_cookie, analytics_token, events)
                if status_code == 429 and attempt < 2:
                    wait_s = 12.0 * (attempt + 1)
                    self.logger.warn("game", f"HTTP 429 tai chunk {idx // DISPATCH_BATCH_LIMIT + 1} — cho {int(wait_s)}s roi gui tiep...")
                    if self._stop_event.wait(timeout=wait_s):
                        break
                    continue
                break

            if status_code == 204:
                accepted += len(chunk)
                last_title_name = chunk[-1].display_name
                self.last_game_error = None
            elif status_code in (401, 403):
                self._auth_blocked_version = cfg.config_version
                self.last_game_error = (
                    f"Discord tu choi /api/v9/science (HTTP {status_code}) — Cookie cf_clearance hoac Token da het han."
                )
                self.logger.err("game", self.last_game_error)
                break
            elif status_code == 429:
                self.last_game_error = "Tam bi gioi han toc do (HTTP 429) — se tu thu lai luot sau."
                self.logger.warn("game", self.last_game_error)
                break
            else:
                self.last_game_error = f"Gui telemetry game tra HTTP {status_code}."
                self.logger.warn("game", self.last_game_error)
                break

            time.sleep(NETWORK_COOLDOWN_SEC)

        if accepted > 0:
            added_hours = accepted * hours_per_game
            with self._lock:
                self._pending_game_hours += added_hours
                self._pending_games_claimed += accepted
                self.last_game_name = last_title_name
                self.last_game_sync_at = datetime.now(timezone.utc).isoformat()
            self.logger.ok(
                "game",
                f"Da ghi nhan {accepted}/{len(titles)} game (+{added_hours:.2f}h · gan nhat: {last_title_name})",
            )

    def _loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                self._wake_event.wait(timeout=5.0)
                self._wake_event.clear()
                if self._stop_event.is_set():
                    break

                with self._lock:
                    cfg = self.config
                    processed_nonce = self.last_processed_claim_nonce

                if cfg is None:
                    continue

                # 1. Uu tien xu ly lenh gui nhanh 1-click tu web
                if (
                    processed_nonce is not None
                    and cfg.game_claim_nonce > processed_nonce
                    and self._auth_blocked_version != cfg.config_version
                ):
                    with self._lock:
                        self.last_processed_claim_nonce = cfg.game_claim_nonce
                    self._run_batch(cfg, cfg.game_claim_count, cfg.game_claim_hours, reason="gui-nhanh")
                    continue

                # 2. Tu dong cay dinh ky 24/7
                if cfg.game_playtime_enabled and self._auth_blocked_version != cfg.config_version:
                    now = time.time()
                    if self._next_auto_run_ts <= 0:
                        self._next_auto_run_ts = now + 3.0
                    if now >= self._next_auto_run_ts:
                        self._next_auto_run_ts = now + max(1, cfg.game_interval_minutes) * 60.0
                        self._run_batch(
                            cfg,
                            cfg.game_batch_count,
                            cfg.game_hours_per_game,
                            reason=f"tu-dong/{cfg.game_interval_minutes}p",
                        )
            except Exception as exc:
                self.last_game_error = f"Loi noi bo engine game: {exc}"
                self.logger.err("game", self.last_game_error)
                time.sleep(10.0)
