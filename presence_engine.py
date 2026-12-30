"""AutoPresence Engine 2-track (Rich Presence + Custom Status) cho zyhost.

Ho tro day du 5 che do van hanh (off / static / loop / random / schedule),
lich trinh theo mui gio (daily / weekly + wrap-around qua nua dem),
hien thi song song Custom Status (type 4 + Unicode/Custom Emoji) va Rich Presence
(type 0/1/2/3/5 + status_display_type, platform, details_url, state_url,
large_url, small_url, party, countdown + timestamp_repeat, buttons).
"""
from __future__ import annotations

import random
import re
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

try:
    from zoneinfo import ZoneInfo
except Exception:
    ZoneInfo = None  # type: ignore[assignment]

CUSTOM_EMOJI_RE = re.compile(r"^<(a?):([a-zA-Z0-9_]{1,32}):(\d{17,20})>$")
VALID_ONLINE_STATUSES = {"online", "idle", "dnd", "invisible"}
VALID_MODES = {"off", "static", "loop", "random", "schedule"}


def parse_discord_emoji(raw: str) -> dict[str, Any] | None:
    val = (raw or "").strip()
    if not val:
        return None
    m = CUSTOM_EMOJI_RE.match(val)
    if m:
        return {
            "id": m.group(3),
            "name": m.group(2),
            "animated": m.group(1) == "a",
        }
    return {"name": val[:64]}


def _now_in_tz(tz_name: str, now_utc: datetime) -> datetime:
    name = (tz_name or "Asia/Ho_Chi_Minh").strip()
    if ZoneInfo is not None:
        try:
            return now_utc.astimezone(ZoneInfo(name))
        except Exception:
            pass
    # Safe fallback for minimal Linux containers without tzdata
    if name in ("Asia/Ho_Chi_Minh", "Asia/Bangkok", "Asia/Jakarta"):
        return now_utc.astimezone(timezone(timedelta(hours=7)))
    if name in ("Asia/Singapore", "Asia/Shanghai", "Asia/Taipei"):
        return now_utc.astimezone(timezone(timedelta(hours=8)))
    if name in ("Asia/Tokyo", "Asia/Seoul"):
        return now_utc.astimezone(timezone(timedelta(hours=9)))
    return now_utc


def resolve_scheduled_config_id(
    schedule: dict[str, Any] | None,
    now_utc: datetime | None = None,
) -> str | None:
    if not isinstance(schedule, dict):
        return None
    now_dt = _now_in_tz(str(schedule.get("timezone") or "Asia/Ho_Chi_Minh"), now_utc or datetime.now(timezone.utc))
    hhmm = f"{now_dt.hour:02d}:{now_dt.minute:02d}"
    # JS getDay(): 0=Sun..6=Sat; Python weekday(): 0=Mon..6=Sun -> (py + 1) % 7
    js_weekday = (now_dt.weekday() + 1) % 7
    repeat = str(schedule.get("repeat") or "daily")

    if repeat == "daily":
        raw_slots = schedule.get("daily_slots")
        if not isinstance(raw_slots, list) or not raw_slots:
            return None
        slots = sorted(
            [s for s in raw_slots if isinstance(s, dict) and s.get("time") and s.get("config_id")],
            key=lambda s: str(s["time"]),
        )
        if not slots:
            return None
        chosen = None
        for s in slots:
            if str(s["time"]) <= hhmm:
                chosen = s
        return str((chosen or slots[-1])["config_id"])

    weekly = schedule.get("weekly_slots")
    if not isinstance(weekly, dict):
        return None
    for offset in range(7):
        day_key = str((js_weekday - offset + 7) % 7)
        raw_day = weekly.get(day_key)
        if not isinstance(raw_day, list) or not raw_day:
            continue
        slots = sorted(
            [s for s in raw_day if isinstance(s, dict) and s.get("time") and s.get("config_id")],
            key=lambda s: str(s["time"]),
        )
        if not slots:
            continue
        if offset == 0:
            chosen = None
            for s in slots:
                if str(s["time"]) <= hhmm:
                    chosen = s
            if chosen:
                return str(chosen["config_id"])
        else:
            return str(slots[-1]["config_id"])
    return None


class AutoPresenceEngine:
    """Quan ly state xoay tua, lich trinh va build payload Opcode 3 cho 1 worker."""

    def __init__(self) -> None:
        self.engine_cfg: dict[str, Any] | None = None
        self.rich_index: int = 0
        self.status_index: int = 0
        self.last_rich_rotate_at: float = 0.0
        self.last_status_rotate_at: float = 0.0
        self.active_rich_id: str | None = None
        self.active_status_id: str | None = None
        self.active_rich_started_ms: int = int(time.time() * 1000)
        self.active_rich_end_ms: int | None = None
        self.last_sent_key: tuple[Any, ...] | None = None

    def configure(self, engine_cfg: dict[str, Any] | None) -> None:
        self.engine_cfg = engine_cfg if isinstance(engine_cfg, dict) else None
        now = time.time()
        self.last_rich_rotate_at = now
        self.last_status_rotate_at = now
        self.rich_index = 0
        self.status_index = 0
        self.last_sent_key = None

    def _pick_slot(
        self,
        *,
        mode: str,
        static_id: str,
        slots: list[dict[str, Any]],
        schedule: dict[str, Any] | None,
        rotation_seconds: int,
        is_rich: bool,
        now_ts: float,
        now_utc: datetime,
    ) -> dict[str, Any] | None:
        if mode == "off" or not slots:
            return None
        by_id = {str(s.get("id") or ""): s for s in slots if isinstance(s, dict)}
        valid_slots = [s for s in slots if isinstance(s, dict)]
        if not valid_slots:
            return None

        if mode == "static":
            return by_id.get(static_id) or valid_slots[0]

        if mode == "schedule":
            sched_id = resolve_scheduled_config_id(schedule, now_utc)
            if sched_id and sched_id in by_id:
                return by_id[sched_id]
            return by_id.get(static_id) or valid_slots[0]

        interval = max(15, min(86400, int(rotation_seconds or 60)))
        last_rot = self.last_rich_rotate_at if is_rich else self.last_status_rotate_at
        cur_idx = self.rich_index if is_rich else self.status_index
        cur_active_id = self.active_rich_id if is_rich else self.active_status_id

        if cur_active_id is None or cur_active_id not in by_id:
            chosen = valid_slots[0]
            if is_rich:
                self.rich_index = 0
                self.last_rich_rotate_at = now_ts
            else:
                self.status_index = 0
                self.last_status_rotate_at = now_ts
            return chosen

        if now_ts - last_rot >= interval and len(valid_slots) > 1:
            if mode == "loop":
                next_idx = (cur_idx + 1) % len(valid_slots)
            else:  # random
                candidates = [i for i in range(len(valid_slots)) if i != cur_idx]
                next_idx = random.choice(candidates) if candidates else 0
            if is_rich:
                self.rich_index = next_idx
                self.last_rich_rotate_at = now_ts
            else:
                self.status_index = next_idx
                self.last_status_rotate_at = now_ts
            return valid_slots[next_idx]

        return by_id.get(cur_active_id) or valid_slots[cur_idx % len(valid_slots)]

    def evaluate(
        self,
        *,
        now_ts: float | None = None,
        now_utc: datetime | None = None,
    ) -> tuple[bool, dict[str, Any] | None, dict[str, Any] | None, str]:
        """Tra ve (changed, active_rich_slot, active_status_slot, online_status)."""
        cfg = self.engine_cfg
        if not cfg:
            return False, None, None, "online"

        ts = time.time() if now_ts is None else now_ts
        dt = datetime.now(timezone.utc) if now_utc is None else now_utc

        rich_mode = str(cfg.get("rich_mode") or "off")
        if rich_mode not in VALID_MODES:
            rich_mode = "off"
        status_mode = str(cfg.get("status_mode") or "off")
        if status_mode not in VALID_MODES:
            status_mode = "off"

        rich_slots = cfg.get("rich_slots") if isinstance(cfg.get("rich_slots"), list) else []
        status_slots = cfg.get("status_slots") if isinstance(cfg.get("status_slots"), list) else []

        rich_slot = self._pick_slot(
            mode=rich_mode,
            static_id=str(cfg.get("rich_static_id") or ""),
            slots=rich_slots,
            schedule=cfg.get("rich_schedule"),
            rotation_seconds=int(cfg.get("rich_rotation_seconds") or 60),
            is_rich=True,
            now_ts=ts,
            now_utc=dt,
        )
        status_slot = self._pick_slot(
            mode=status_mode,
            static_id=str(cfg.get("status_static_id") or ""),
            slots=status_slots,
            schedule=cfg.get("status_schedule"),
            rotation_seconds=int(cfg.get("status_rotation_seconds") or 60),
            is_rich=False,
            now_ts=ts,
            now_utc=dt,
        )

        new_rich_id = str(rich_slot.get("id")) if rich_slot else None
        new_status_id = str(status_slot.get("id")) if status_slot else None

        timer_cycle = 0
        now_ms = int(ts * 1000)
        if new_rich_id != self.active_rich_id:
            self.active_rich_id = new_rich_id
            if rich_slot:
                ts_mode = str(rich_slot.get("timestamp_mode") or "elapsed")
                if ts_mode == "none":
                    self.active_rich_started_ms = now_ms
                    self.active_rich_end_ms = None
                elif ts_mode == "countdown":
                    dur = max(10, int(rich_slot.get("end_offset_seconds") or 180))
                    self.active_rich_started_ms = now_ms
                    self.active_rich_end_ms = now_ms + dur * 1000
                else:
                    off = max(0, int(rich_slot.get("start_offset_seconds") or 0))
                    self.active_rich_started_ms = max(1000, now_ms - off * 1000)
                    self.active_rich_end_ms = None
            else:
                self.active_rich_end_ms = None
        elif (
            rich_slot
            and str(rich_slot.get("timestamp_mode") or "") == "countdown"
            and bool(rich_slot.get("timestamp_repeat"))
            and self.active_rich_end_ms is not None
            and now_ms >= self.active_rich_end_ms
        ):
            dur = max(10, int(rich_slot.get("end_offset_seconds") or 180))
            self.active_rich_started_ms = now_ms
            self.active_rich_end_ms = now_ms + dur * 1000
            timer_cycle = now_ms

        self.active_status_id = new_status_id

        default_online = str(cfg.get("default_online_status") or "online")
        if default_online not in VALID_ONLINE_STATUSES:
            default_online = "online"
        online_status = default_online
        if status_slot:
            st_val = str(status_slot.get("online_status") or "")
            if st_val in VALID_ONLINE_STATUSES:
                online_status = st_val

        key = (online_status, new_rich_id, new_status_id, timer_cycle)
        changed = key != self.last_sent_key
        if changed:
            self.last_sent_key = key
        return changed, rich_slot, status_slot, online_status

    def build_gateway_payload(
        self,
        *,
        rich_slot: dict[str, Any] | None,
        status_slot: dict[str, Any] | None,
        online_status: str,
        resolve_image: Callable[[str, str], str],
        fallback_app_id: str = "",
    ) -> dict[str, Any]:
        activities: list[dict[str, Any]] = []

        # Track 2: Custom Status (type 4) — runs simultaneously with Rich Presence!
        if status_slot:
            st_text = str(status_slot.get("text") or "").strip()[:128]
            emoji_obj = parse_discord_emoji(str(status_slot.get("emoji") or ""))
            if st_text or emoji_obj:
                custom_act: dict[str, Any] = {
                    "name": "Custom Status",
                    "type": 4,
                }
                if st_text:
                    custom_act["state"] = st_text
                if emoji_obj:
                    custom_act["emoji"] = emoji_obj
                activities.append(custom_act)

        # Track 1: Rich Presence (type 0/1/2/3/5)
        if rich_slot:
            atype = int(rich_slot.get("activity_type") or 0)
            if atype not in (0, 1, 2, 3, 5):
                atype = 0
            act: dict[str, Any] = {
                "name": (str(rich_slot.get("name") or "Moonys Hub").strip() or "Moonys Hub")[:128],
                "type": atype,
            }
            app_id = str(rich_slot.get("application_id") or fallback_app_id or "").strip()
            if app_id.isdigit():
                act["application_id"] = app_id

            display_type = rich_slot.get("status_display_type")
            if isinstance(display_type, int) and display_type in (0, 1, 2):
                act["status_display_type"] = display_type

            platform = str(rich_slot.get("platform") or "").strip()
            if platform:
                act["platform"] = platform

            details = str(rich_slot.get("details") or "").strip()[:128]
            if details:
                act["details"] = details
            details_url = str(rich_slot.get("details_url") or "").strip()[:512]
            if details_url.startswith(("https://", "http://")):
                act["details_url"] = details_url

            state = str(rich_slot.get("state") or "").strip()[:128]
            if state:
                act["state"] = state
            state_url = str(rich_slot.get("state_url") or "").strip()[:512]
            if state_url.startswith(("https://", "http://")):
                act["state_url"] = state_url

            if atype == 1:
                stream_url = str(rich_slot.get("stream_url") or "").strip()[:256]
                if stream_url.startswith(("https://", "http://")):
                    act["url"] = stream_url

            ts_mode = str(rich_slot.get("timestamp_mode") or "elapsed")
            if ts_mode != "none":
                ts_obj: dict[str, int] = {"start": self.active_rich_started_ms}
                if ts_mode == "countdown" and self.active_rich_end_ms:
                    ts_obj["end"] = self.active_rich_end_ms
                act["timestamps"] = ts_obj

            party_size = max(0, int(rich_slot.get("party_size") or 0))
            party_max = max(0, int(rich_slot.get("party_max") or 0))
            if party_size > 0 and party_max >= party_size:
                act["party"] = {
                    "id": f"moonys-{str(rich_slot.get('id') or 'party')}",
                    "size": [party_size, party_max],
                }

            assets: dict[str, str] = {}
            large_raw = str(rich_slot.get("large_image") or "").strip()
            small_raw = str(rich_slot.get("small_image") or "").strip()
            large_key = resolve_image(large_raw, app_id) if large_raw else ""
            small_key = resolve_image(small_raw, app_id) if small_raw else ""
            if large_key:
                assets["large_image"] = large_key
                ltext = str(rich_slot.get("large_text") or "").strip()[:128]
                if ltext:
                    assets["large_text"] = ltext
                elif act["name"]:
                    assets["large_text"] = act["name"]
                lurl = str(rich_slot.get("large_url") or "").strip()[:512]
                if lurl.startswith(("https://", "http://")):
                    assets["large_url"] = lurl
            if small_key:
                assets["small_image"] = small_key
                stext = str(rich_slot.get("small_text") or "").strip()[:128]
                if stext:
                    assets["small_text"] = stext
                surl = str(rich_slot.get("small_url") or "").strip()[:512]
                if surl.startswith(("https://", "http://")):
                    assets["small_url"] = surl
            if assets:
                act["assets"] = assets

            raw_btns = rich_slot.get("buttons") if isinstance(rich_slot.get("buttons"), list) else []
            valid_btns = [
                b
                for b in raw_btns[:2]
                if isinstance(b, dict)
                and str(b.get("label") or "").strip()
                and str(b.get("url") or "").strip().startswith(("https://", "http://"))
            ]
            if valid_btns:
                act["buttons"] = [str(b["label"]).strip()[:32] for b in valid_btns]
                act["metadata"] = {
                    "button_urls": [str(b["url"]).strip()[:512] for b in valid_btns]
                }

            activities.append(act)

        return {
            "status": online_status,
            "since": 0,
            "activities": activities,
            "afk": online_status == "idle",
        }
