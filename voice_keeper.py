"""Engine giu Voice 24/7 cho 1 tai khoan Discord + tu dong mo Opcode 20 (STREAM_WATCH) chong da phong."""
from __future__ import annotations

import json
import random
import threading
import time
from typing import Any

from crypto_utils import redact_secret
from logger import ConsoleLogger
from streamer import (
    GATEWAY_URL,
    MiniWebSocket,
    VoiceConnection,
    _discord_api_get,
    _user_id_from_token,
    build_super_props,
)
from sync_client import SiloConfig


class VoiceKeeperWorker:
    """Giu 1 tai khoan Discord trong kenh thoai 24/7 voi Voice RTC + tu dong mo Opcode 20."""

    def __init__(self, logger: ConsoleLogger, account_uid: str = "") -> None:
        self.logger = logger
        self.account_uid = str(account_uid or "").strip()
        self.super_props, self.props_dict = build_super_props()

        self._lock = threading.RLock()
        self.config: SiloConfig | None = None
        self.active_token = ""
        self.stop_event = threading.Event()
        self.session_alive = False

        self.ws: MiniWebSocket | None = None
        self.voice_conn: VoiceConnection | None = None
        self.stream_watch_conn: VoiceConnection | None = None

        self.gateway_online = False
        self.gateway_session_id = ""
        self.sequence: int | None = None
        self.heartbeat_interval = 41.25

        self.user_id = ""
        self.user_tag = ""
        self.display_name = ""

        self.guild_id = ""
        self.channel_id = ""
        self.channel_name = ""
        self.voice_session_id = ""
        self.voice_connected = False

        # Op 20 STREAM_WATCH state
        self._external_stream_key = ""
        self._channel_streamers: set[str] = set()
        self._watched_key = ""
        self._watch_rtc_server_id = ""
        self._watching_stream = False
        self._last_stream_ping_at = 0.0
        self._last_op20_attempt_at = 0.0

        # Voice retry / reconnect state
        self._rejoining_voice = False
        self._voice_join_attempts = 0
        self._voice_next_retry_at = 0.0

        # Cache channel_id -> (guild_id, channel_name)
        self.channel_cache: dict[str, tuple[str, str]] = {}
        # Cache guild_id -> {user_id: (channel_id, self_stream)}
        self.guild_voice_states: dict[str, dict[str, tuple[str, bool]]] = {}

        self.last_error: str | None = None
        self._token_invalid = False
        self._gw_thread: threading.Thread | None = None

    def _target_channel_id(self, cfg: SiloConfig | None = None) -> str:
        c = cfg or self.config
        if not c:
            return ""
        return (c.voice_keeper_channel_id or c.channel_id or "").strip()

    def build_status_fields(self, *, is_online_override: bool | None = None) -> dict[str, Any]:
        online = (
            bool(self.voice_connected and self.gateway_online)
            if is_online_override is None
            else bool(is_online_override)
        )
        watching = bool(
            online
            and self._watching_stream
            and self._watched_key
        )
        return {
            "alt_viewer_online": online,
            "voice_keeper_online": online,
            "voice_keeper_watching_stream": watching,
            "voice_keeper_user_tag": self.user_tag or None,
            "voice_keeper_channel_name": self.channel_name or None,
            "voice_keeper_error": self.last_error,
        }

    def is_gateway_online(self) -> bool:
        return bool(self.gateway_online and self.session_alive)

    def set_external_stream_key(self, stream_key: str) -> None:
        """Nhan stream_key truc tiep tu SiloZoneWorker khi cung phong thoai."""
        cleaned = (stream_key or "").strip()
        with self._lock:
            prev = self._external_stream_key
            self._external_stream_key = cleaned
        if cleaned == prev:
            return
        if not self.gateway_online or not self.voice_connected:
            return
        if cleaned:
            self._ensure_op20_watch(force=True)
        elif self._watched_key and self._watched_key == prev:
            self._stop_op20_watch(send_op19=False)
            self._ensure_op20_watch(force=False)

    def apply_config(self, new_cfg: SiloConfig) -> None:
        old_cfg = self.config
        self.config = new_cfg

        want_active = bool(new_cfg.voice_keeper_enabled and new_cfg.voice_keeper_token)
        if not want_active:
            if self.session_alive or self.active_token:
                self.logger.info("giu-voice", "Da tat che do Giu Voice 24/7 — roi kenh thoai.")
                self._stop_gateway_session(leave_vc=True)
                self.active_token = ""
                self._token_invalid = False
                self.last_error = None
            elif new_cfg.voice_keeper_enabled and not new_cfg.voice_keeper_token:
                self.last_error = "Chua cau hinh Discord Token cho acc Giu Voice."
            else:
                self.last_error = None
            return

        # Chong 2 phien voice cua CUNG 1 tai khoan tu da nhau (4006 Session is no longer valid)
        main_uid = _user_id_from_token(new_cfg.discord_token) if new_cfg.discord_token else ""
        vk_uid = _user_id_from_token(new_cfg.voice_keeper_token)
        if main_uid and vk_uid and main_uid == vk_uid and new_cfg.auto_stream and new_cfg.channel_id:
            if self.session_alive or self.active_token:
                self._stop_gateway_session(leave_vc=True)
                self.active_token = ""
            self.last_error = (
                "Token Giu Voice dang trung voi Main Token (cung 1 tai khoan) trong khi Auto Stream dang bat. "
                "Hay dien token 1 acc phu khac, hoac tat Auto Stream neu chi muon giu voice cho acc nay."
            )
            self.logger.warn("giu-voice", self.last_error)
            return

        token_changed = new_cfg.voice_keeper_token != self.active_token
        if token_changed:
            self.logger.info(
                "giu-voice",
                "Phat hien token acc Giu Voice thay doi — dang khoi dong lai phien Gateway...",
            )
            self._stop_gateway_session(leave_vc=True)
            self._token_invalid = False
            self.last_error = None
            self.active_token = new_cfg.voice_keeper_token
            self._start_gateway_session()
            return

        if self._token_invalid:
            return

        if not self.session_alive:
            self._start_gateway_session()
            return

        old_target = self._target_channel_id(old_cfg)
        new_target = self._target_channel_id(new_cfg)

        if old_target != new_target:
            self._voice_join_attempts = 0
            self._voice_next_retry_at = 0.0
            self._sync_voice_state()
            return

        # Hot-reload mute/deaf without leaving VC
        if old_cfg is not None and (
            old_cfg.voice_keeper_self_mute != new_cfg.voice_keeper_self_mute
            or old_cfg.voice_keeper_self_deaf != new_cfg.voice_keeper_self_deaf
        ):
            if self.voice_connected and self.guild_id and self.channel_id:
                self._send_voice_state_update(self.guild_id, self.channel_id)

        # Hot-reload Op 20 toggle
        if old_cfg is None or old_cfg.voice_keeper_op20_enabled != new_cfg.voice_keeper_op20_enabled:
            if new_cfg.voice_keeper_op20_enabled:
                self._ensure_op20_watch(force=True)
            else:
                self._stop_op20_watch(send_op19=True)

    def _start_gateway_session(self) -> None:
        if self.session_alive:
            return
        self.session_alive = True
        self.user_id = _user_id_from_token(self.active_token)
        self._gw_thread = threading.Thread(target=self._gateway_loop, daemon=True)
        self._gw_thread.start()

    def _stop_gateway_session(self, leave_vc: bool = True) -> None:
        self.session_alive = False
        self.gateway_online = False
        if leave_vc:
            self._leave_vc_and_watch()
        else:
            self._close_stream_watch_conn()
            self._close_voice_conn()
        if self.ws:
            self.ws.close()
            self.ws = None

    def _close_voice_conn(self) -> None:
        self.voice_connected = False
        if self.voice_conn:
            try:
                self.voice_conn.close()
            except Exception:
                pass
            self.voice_conn = None

    def _close_stream_watch_conn(self) -> None:
        if self.stream_watch_conn:
            try:
                self.stream_watch_conn.close()
            except Exception:
                pass
            self.stream_watch_conn = None

    def _stop_op20_watch(self, *, send_op19: bool = True) -> None:
        watched = self._watched_key
        if send_op19 and watched and self.ws and not self.ws.closed:
            try:
                self.ws.send(json.dumps({"op": 19, "d": {"stream_key": watched}}))
            except Exception:
                pass
        self._close_stream_watch_conn()
        self._watched_key = ""
        self._watch_rtc_server_id = ""
        self._watching_stream = False

    def _leave_vc_and_watch(self) -> None:
        self._stop_op20_watch(send_op19=True)
        if self.ws and not self.ws.closed and self.guild_id:
            try:
                self._send_voice_state_update(self.guild_id, None)
            except Exception:
                pass
        self._close_voice_conn()
        self._voice_join_attempts = 0
        self._voice_next_retry_at = 0.0
        self.guild_id = ""
        self.channel_id = ""
        self.channel_name = ""
        self._channel_streamers.clear()

    def _send_voice_state_update(self, guild_id: str, channel_id: str | None) -> None:
        if not self.ws or self.ws.closed or not guild_id:
            return
        cfg = self.config
        self_mute = bool(cfg.voice_keeper_self_mute) if cfg else True
        self_deaf = bool(cfg.voice_keeper_self_deaf) if cfg else False
        self.ws.send(
            json.dumps(
                {
                    "op": 4,
                    "d": {
                        "guild_id": guild_id,
                        "channel_id": channel_id,
                        "self_mute": self_mute,
                        "self_deaf": self_deaf,
                        "self_video": False,
                    },
                }
            )
        )

    def _lookup_channel(self, channel_id: str) -> tuple[bool, str, str]:
        if not channel_id or not channel_id.isdigit():
            return False, "", ""
        cached = self.channel_cache.get(channel_id)
        if cached:
            return True, cached[0], cached[1]
        code, data = _discord_api_get(
            f"https://discord.com/api/v9/channels/{channel_id}",
            self.active_token,
            self.super_props,
        )
        if code != 200 or not isinstance(data, dict):
            return False, "", ""
        if data.get("type") not in (2, 13):
            return False, "", ""
        gid = str(data.get("guild_id") or "")
        name = str(data.get("name") or "voice")
        if gid:
            self.channel_cache[channel_id] = (gid, name)
        return bool(gid), gid, name

    def _ingest_guilds(self, guilds: list[dict[str, Any]]) -> None:
        if not isinstance(guilds, list):
            return
        for g in guilds:
            if not isinstance(g, dict):
                continue
            gid = str(g.get("id") or "")
            if not gid:
                continue
            for ch in g.get("channels") or []:
                if isinstance(ch, dict) and ch.get("type") in (2, 13):
                    cid_str = str(ch.get("id") or "")
                    if cid_str:
                        self.channel_cache[cid_str] = (gid, str(ch.get("name") or "voice"))
            vstates = g.get("voice_states")
            if isinstance(vstates, list):
                gmap: dict[str, tuple[str, bool]] = {}
                for vs in vstates:
                    if not isinstance(vs, dict):
                        continue
                    uid = str(vs.get("user_id") or "")
                    cid = str(vs.get("channel_id") or "")
                    streaming = bool(vs.get("self_stream"))
                    if uid and cid:
                        gmap[uid] = (cid, streaming)
                self.guild_voice_states[gid] = gmap
        self._refresh_channel_streamers()

    def _refresh_channel_streamers(self) -> None:
        self._channel_streamers.clear()
        if not self.guild_id or not self.channel_id:
            return
        gmap = self.guild_voice_states.get(self.guild_id, {})
        for uid, (cid, streaming) in gmap.items():
            if cid == self.channel_id and streaming and uid != self.user_id:
                self._channel_streamers.add(uid)

    def _pick_stream_key_to_watch(self) -> str:
        """Chon stream_key hop le trong cung kenh thoai de mo Opcode 20."""
        if not self.guild_id or not self.channel_id:
            return ""
        # 1. Uu tien stream tu tai khoan chinh neu dang Go Live chung phong
        with self._lock:
            ext = self._external_stream_key
        if ext:
            parts = ext.split(":")
            if (
                len(parts) >= 4
                and parts[0] == "guild"
                and parts[1] == self.guild_id
                and parts[2] == self.channel_id
                and parts[3] != self.user_id
            ):
                return ext
        # 2. Bat ky thanh vien nao dang Go Live (self_stream=True) trong kenh thoai
        if self._channel_streamers:
            streamer_uid = sorted(self._channel_streamers)[0]
            return f"guild:{self.guild_id}:{self.channel_id}:{streamer_uid}"
        return ""

    def _ensure_op20_watch(self, *, force: bool = False) -> None:
        cfg = self.config
        if (
            not cfg
            or not cfg.voice_keeper_enabled
            or not cfg.voice_keeper_op20_enabled
            or not self.gateway_online
            or not self.voice_connected
            or not self.ws
            or self.ws.closed
        ):
            return

        target_key = self._pick_stream_key_to_watch()
        if not target_key:
            return

        now = time.time()
        if not force and self._watched_key == target_key and self._watching_stream:
            # Kiem tra Stream RTC viewer con song khong
            if self.stream_watch_conn is None or not (
                self.stream_watch_conn.closed or not self.stream_watch_conn.running
            ):
                return
        if not force and (now - self._last_op20_attempt_at) < 5.0:
            return

        self._last_op20_attempt_at = now
        try:
            self.ws.send(json.dumps({"op": 20, "d": {"stream_key": target_key}}))
            self._watched_key = target_key
            self._watching_stream = True
            self._last_stream_ping_at = now
            self.logger.ok(
                "giu-voice",
                f"Da mo Opcode 20 STREAM_WATCH ({self.user_tag or 'acc'}) -> {target_key}",
            )
        except Exception as exc:
            self.logger.warn("giu-voice", f"Loi gui Opcode 20: {exc}")

    def _sync_voice_state(self, *, force_reset: bool = False) -> None:
        cfg = self.config
        if not cfg or not self.ws or self.ws.closed or not self.gateway_online:
            return

        target_cid = self._target_channel_id(cfg)
        if not cfg.voice_keeper_enabled or not target_cid:
            self._leave_vc_and_watch()
            if cfg.voice_keeper_enabled and not target_cid:
                self.last_error = "Chua co Channel ID kenh thoai de Giu Voice."
            return

        if self.channel_id and self.channel_id != target_cid:
            self._leave_vc_and_watch()

        ok, gid, cname = self._lookup_channel(target_cid)
        if not ok:
            self.last_error = (
                f"Acc Giu Voice khong truy cap duoc kenh {target_cid} (kiem tra quyen Connect / sai ID)."
            )
            self.logger.err("giu-voice", self.last_error)
            return

        self.guild_id = gid
        self.channel_id = target_cid
        self.channel_name = cname
        if self._voice_join_attempts == 0:
            self.last_error = None
        self._refresh_channel_streamers()
        self._join_voice_channel(force_reset=force_reset)

    def _join_voice_channel(self, *, force_reset: bool = False) -> None:
        if not self.ws or self.ws.closed or not self.guild_id or not self.channel_id:
            return
        try:
            self._rejoining_voice = True
            if force_reset:
                self._send_voice_state_update(self.guild_id, None)
                time.sleep(0.6)
            self._send_voice_state_update(self.guild_id, self.channel_id)
            self.logger.ok(
                "giu-voice",
                f"Dang vao kenh thoai #{self.channel_name} ({self.channel_id}) [{self.user_tag or 'acc'}]",
            )
        except Exception as exc:
            self.logger.warn("giu-voice", f"Loi gui Op 4 vao kenh thoai: {exc}")

    def _send_identify(self) -> None:
        if not self.ws or self.ws.closed:
            return
        self.ws.send(
            json.dumps(
                {
                    "op": 2,
                    "d": {
                        "token": self.active_token,
                        "capabilities": 16381,
                        "properties": self.props_dict,
                        "presence": {
                            "status": "online",
                            "since": 0,
                            "activities": [],
                            "afk": False,
                        },
                    },
                }
            )
        )

    def _sleep_interruptible(self, seconds: float) -> None:
        deadline = time.time() + max(0.0, seconds)
        while time.time() < deadline and self.session_alive and not self.stop_event.is_set():
            time.sleep(0.25)

    def _watchdog_check(self) -> None:
        if not self.gateway_online or not self.config or not self.config.voice_keeper_enabled:
            return

        if self.voice_conn and (self.voice_conn.closed or not self.voice_conn.running):
            self.voice_connected = False
            self._watching_stream = False

        if self.stream_watch_conn and (
            self.stream_watch_conn.closed or not self.stream_watch_conn.running
        ):
            self._close_stream_watch_conn()
            self._watching_stream = False

        target_cid = self._target_channel_id()
        if not target_cid:
            return

        if not self.voice_connected:
            now_ts = time.time()
            if now_ts < self._voice_next_retry_at:
                return
            self._voice_join_attempts += 1
            if self._voice_join_attempts == 1:
                delay = 15.0
            elif self._voice_join_attempts == 2:
                delay = 30.0
            elif self._voice_join_attempts == 3:
                delay = 60.0
            else:
                delay = 180.0
            self._voice_next_retry_at = now_ts + delay
            if self._voice_join_attempts <= 3:
                self.logger.warn(
                    "giu-voice",
                    f"Chua vao duoc kenh thoai (lan {self._voice_join_attempts}) — reset voice va thu lai...",
                )
            else:
                self.last_error = (
                    f"Acc Giu Voice chua vao duoc #{self.channel_name or target_cid} "
                    "(kiem tra quyen Connect / kenh day nguoi / thiet bi khac dang chiem VC)."
                )
                self.logger.warn(
                    "giu-voice",
                    f"Van chua vao duoc kenh #{self.channel_name or target_cid} — thu lai sau {int(delay)}s.",
                )
            self._sync_voice_state(force_reset=True)
            return

        # Dang trong kenh thoai -> duy tri Opcode 20 STREAM_WATCH
        if self.config.voice_keeper_op20_enabled:
            if not self._watching_stream:
                self._ensure_op20_watch(force=False)
            elif self._watched_key and self.ws and not self.ws.closed:
                now_ts = time.time()
                if now_ts - self._last_stream_ping_at >= 45.0:
                    self._last_stream_ping_at = now_ts
                    try:
                        self.ws.send(
                            json.dumps({"op": 21, "d": {"stream_key": self._watched_key}})
                        )
                    except Exception:
                        pass

    def _handle_dispatch(self, event_type: str | None, d: dict[str, Any]) -> None:
        if event_type == "READY":
            self.gateway_session_id = str(d.get("session_id", ""))
            u = d.get("user") or {}
            self.user_id = str(u.get("id", self.user_id))
            username = str(u.get("username", ""))
            global_name = u.get("global_name") or username
            self.user_tag = f"@{username}" if username else ""
            self.display_name = str(global_name or username)
            self.gateway_online = True
            self.last_error = None
            self._ingest_guilds(d.get("guilds", []))
            self.logger.ok(
                "giu-voice",
                f"Gateway READY: {self.display_name} ({self.user_tag})",
            )
            self._voice_join_attempts = 0
            self._voice_next_retry_at = 0.0
            self._sync_voice_state()

        elif event_type == "READY_SUPPLEMENTAL":
            self._ingest_guilds(d.get("guilds", []))
            if not self.voice_connected and not self._rejoining_voice and self._target_channel_id():
                self._sync_voice_state()
            elif self.voice_connected:
                self._ensure_op20_watch(force=False)

        elif event_type == "GUILD_CREATE":
            self._ingest_guilds([d])
            if self.voice_connected:
                self._ensure_op20_watch(force=False)

        elif event_type in ("CHANNEL_CREATE", "CHANNEL_UPDATE"):
            cid_str = str(d.get("id") or "")
            gid_str = str(d.get("guild_id") or "")
            if cid_str and gid_str and d.get("type") in (2, 13):
                self.channel_cache[cid_str] = (gid_str, str(d.get("name") or "voice"))

        elif event_type == "VOICE_STATE_UPDATE":
            vs_uid = str(d.get("user_id") or "")
            vs_cid = str(d.get("channel_id") or "")
            vs_gid = str(d.get("guild_id") or "")
            vs_streaming = bool(d.get("self_stream"))

            if vs_gid and vs_uid:
                gmap = self.guild_voice_states.setdefault(vs_gid, {})
                if vs_cid:
                    gmap[vs_uid] = (vs_cid, vs_streaming)
                else:
                    gmap.pop(vs_uid, None)

            if vs_uid == self.user_id:
                vs_session = str(d.get("session_id") or "")
                if vs_session:
                    self.voice_session_id = vs_session
                other_client_took_over = bool(
                    vs_session and self.gateway_session_id and vs_session != self.gateway_session_id
                )
                if vs_cid and vs_cid == self.channel_id and not other_client_took_over:
                    self._rejoining_voice = False
                elif not self._rejoining_voice and self.voice_connected:
                    if other_client_took_over:
                        self.logger.warn(
                            "giu-voice",
                            "Thiet bi Discord khac dang chiem voice cua acc Giu Voice — watchdog se vao lai.",
                        )
                    elif vs_cid and vs_cid != self.channel_id:
                        self.logger.warn(
                            "giu-voice",
                            f"Acc Giu Voice bi chuyen sang kenh {vs_cid} — watchdog se keo ve #{self.channel_name}.",
                        )
                    else:
                        self.logger.warn(
                            "giu-voice",
                            "Acc Giu Voice bi da khoi kenh thoai — watchdog se tu vao lai!",
                        )
                    self._stop_op20_watch(send_op19=False)
                    self._close_voice_conn()
            elif self.channel_id and vs_gid == self.guild_id:
                if vs_cid == self.channel_id and vs_streaming:
                    self._channel_streamers.add(vs_uid)
                    if self.voice_connected:
                        self._ensure_op20_watch(force=False)
                else:
                    was_streamer = vs_uid in self._channel_streamers
                    self._channel_streamers.discard(vs_uid)
                    if was_streamer and self._watched_key.endswith(f":{vs_uid}"):
                        self._stop_op20_watch(send_op19=False)
                        self._ensure_op20_watch(force=False)

        elif event_type == "VOICE_SERVER_UPDATE":
            self._rejoining_voice = False
            token = d.get("token", "")
            endpoint = d.get("endpoint") or ""
            v_guild = str(d.get("guild_id") or self.guild_id)
            if not endpoint or not token or not self.channel_id:
                return
            self._close_voice_conn()
            vc = VoiceConnection(
                endpoint=endpoint,
                server_id=v_guild,
                user_id=self.user_id,
                session_id=self.voice_session_id or self.gateway_session_id,
                token=token,
                logger=self.logger,
                label="giu-voice-vc",
                is_stream=False,
                channel_id=self.channel_id,
            )
            if vc.connect():
                vc.start_heartbeat()
                vc.send_speaking(False)
                vc.start_silence_pump()
                self.voice_conn = vc
                self.voice_connected = True
                self._voice_join_attempts = 0
                self._voice_next_retry_at = 0.0
                self.last_error = None
                self.logger.ok(
                    "giu-voice",
                    f"Da bat tay Voice RTC thanh cong tai #{self.channel_name} ({self.user_tag or 'acc'})",
                )
                time.sleep(0.8)
                self._ensure_op20_watch(force=True)
            else:
                self.logger.warn("giu-voice", "Bat tay Voice RTC that bai, watchdog se thu lai...")

        elif event_type == "STREAM_CREATE":
            key = str(d.get("stream_key") or "")
            rtc_sid = str(d.get("rtc_server_id") or "")
            if key and key == self._watched_key and rtc_sid:
                self._watch_rtc_server_id = rtc_sid
            elif key and self.guild_id and self.channel_id:
                parts = key.split(":")
                if (
                    len(parts) >= 4
                    and parts[0] == "guild"
                    and parts[1] == self.guild_id
                    and parts[2] == self.channel_id
                    and parts[3] != self.user_id
                ):
                    self._channel_streamers.add(parts[3])
                    if self.voice_connected:
                        self._ensure_op20_watch(force=False)

        elif event_type == "STREAM_SERVER_UPDATE":
            s_key = str(d.get("stream_key") or "")
            token = d.get("token", "")
            endpoint = d.get("endpoint") or ""
            if not endpoint or not token or not s_key or s_key != self._watched_key:
                return
            self._close_stream_watch_conn()
            target_server = self._watch_rtc_server_id or str(
                d.get("rtc_server_id") or d.get("guild_id") or self.guild_id
            )
            sc = VoiceConnection(
                endpoint=endpoint,
                server_id=target_server,
                user_id=self.user_id,
                session_id=self.voice_session_id or self.gateway_session_id,
                token=token,
                logger=self.logger,
                label="giu-voice-op20",
                is_stream=True,
                stream_key=s_key,
                channel_id=self.channel_id,
                is_viewer=True,
            )
            self.stream_watch_conn = sc

            def _connect_viewer_rtc() -> None:
                try:
                    if sc.closed or not sc.connect():
                        return
                    if sc is not self.stream_watch_conn or sc.closed:
                        sc.close()
                        return
                    sc.start_heartbeat()
                    self._watching_stream = True
                    self.logger.ok(
                        "giu-voice",
                        f"Da ket noi Stream RTC viewer (Op 20) cho {self.user_tag or 'acc'}",
                    )
                except Exception as exc:
                    if not sc.closed:
                        self.logger.warn("giu-voice", f"Ket noi Stream RTC viewer bi gian doan: {exc}")

            threading.Thread(target=_connect_viewer_rtc, daemon=True).start()

        elif event_type == "STREAM_DELETE":
            key = str(d.get("stream_key") or "")
            if key and key == self._watched_key:
                self._stop_op20_watch(send_op19=False)
                parts = key.split(":")
                if len(parts) >= 4:
                    self._channel_streamers.discard(parts[3])
                self._ensure_op20_watch(force=False)

    def _gateway_loop(self) -> None:
        # Stagger 1.5 - 3.0s de tranh trung mili-giay voi Gateway acc chinh
        self._sleep_interruptible(random.uniform(1.5, 3.0))
        backoff = 5.0
        last_hb = time.time()
        last_watchdog = time.time()

        while self.session_alive and not self.stop_event.is_set():
            try:
                if not self.ws or self.ws.closed:
                    self.gateway_online = False
                    self._close_stream_watch_conn()
                    self._close_voice_conn()
                    self._watching_stream = False
                    self.logger.info("giu-voice", "Dang ket noi Gateway cho acc Giu Voice...")
                    ws = MiniWebSocket(GATEWAY_URL, path="/?v=9&encoding=json")
                    ws.connect()
                    self.ws = ws
                    last_hb = time.time()
                    backoff = 5.0

                now = time.time()
                if now - last_hb > self.heartbeat_interval and self.ws and not self.ws.closed:
                    self.ws.send(json.dumps({"op": 1, "d": self.sequence}))
                    last_hb = now

                if now - last_watchdog >= 15.0:
                    last_watchdog = now
                    self._watchdog_check()

                msg = self.ws.recv(timeout=1.0)
                if not msg:
                    continue

                if msg.get("op") == "close":
                    code = msg.get("code")
                    reason = msg.get("reason", "")
                    self.gateway_online = False
                    if code == 4004:
                        self._token_invalid = True
                        self.last_error = "Token acc Giu Voice khong hop le (Gateway close 4004)."
                        self.logger.err("giu-voice", self.last_error)
                        self.session_alive = False
                        break
                    self.logger.warn(
                        "giu-voice",
                        f"Mat ket noi Gateway ({code}: {reason}) — ket noi lai sau {int(backoff)}s",
                    )
                    self._sleep_interruptible(backoff)
                    backoff = min(60.0, backoff * 2.0)
                    continue

                op, seq, t, d = msg.get("op"), msg.get("s"), msg.get("t"), msg.get("d") or {}
                if seq is not None:
                    self.sequence = seq

                if op == 10:
                    self.heartbeat_interval = d.get("heartbeat_interval", 41250) / 1000.0
                    last_hb = time.time()
                    self.ws.send(json.dumps({"op": 1, "d": self.sequence}))
                    if self.gateway_session_id and self.sequence is not None:
                        self.ws.send(
                            json.dumps(
                                {
                                    "op": 6,
                                    "d": {
                                        "token": self.active_token,
                                        "session_id": self.gateway_session_id,
                                        "seq": self.sequence,
                                    },
                                }
                            )
                        )
                    else:
                        self._send_identify()
                elif op == 1:
                    self.ws.send(json.dumps({"op": 1, "d": self.sequence}))
                    last_hb = now
                elif op == 7:
                    self.logger.warn("giu-voice", "Discord yeu cau Reconnect (op 7)")
                    self.ws.close()
                elif op == 9:
                    if not d:
                        self.gateway_session_id = ""
                        self.sequence = None
                    time.sleep(1.5)
                    self._send_identify()
                elif op == 0:
                    if t == "RESUMED":
                        self.gateway_online = True
                        self.logger.ok("giu-voice", "Khoi phuc phien thanh cong (RESUMED)")
                        if not self.voice_connected:
                            self._sync_voice_state()
                        else:
                            self._ensure_op20_watch(force=True)
                    else:
                        self._handle_dispatch(t, d)
            except Exception as exc:
                self.gateway_online = False
                if not self.session_alive or self.stop_event.is_set():
                    break
                self.logger.warn(
                    "giu-voice",
                    f"Loi mang ({redact_secret(str(exc), (self.active_token,))}) — thu lai sau {int(backoff)}s",
                )
                if self.ws:
                    self.ws.close()
                    self.ws = None
                self._sleep_interruptible(backoff)
                backoff = min(60.0, backoff * 2.0)

    def shutdown(self) -> None:
        self.stop_event.set()
        self._stop_gateway_session(leave_vc=True)
