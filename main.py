#!/usr/bin/env python3
"""Entrypoint headless 24/7 cho Pterodactyl Daemon (Python 3.11/3.12 Linux) — Multi-Tenant Pool."""
from __future__ import annotations

import copy
import os
import signal
import sys
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent
load_dotenv(ROOT / ".env", override=False)

from game_playtime import GamePlaytimeEngine
from logger import ConsoleLogger
from qr_auth import QrAuthManager
from streamer import HAS_DAVE, SiloZoneWorker, resolve_ffmpeg_binary
from sync_client import SILO_DEFAULT_OWNER_ID, SiloConfig, SiloSyncClient, SubAccountConfig


@dataclass
class _UserSlot:
    user_id: str
    worker: SiloZoneWorker
    game_engine: GamePlaytimeEngine
    sub_workers: dict[int, SiloZoneWorker] = field(default_factory=dict)
    sub_cfgs: dict[int, SubAccountConfig] = field(default_factory=dict)
    last_main_vc_cid: str = ""
    last_main_stream_key: str = ""
    last_config_version: int = -1
    last_stream_allowed: bool = True


def main() -> int:
    logger = ConsoleLogger()
    logger.banner()

    video_env = os.getenv("VIDEO_PATH", "assets/video.mp4").strip() or "assets/video.mp4"
    video_path = str((ROOT / video_env).resolve()) if not os.path.isabs(video_env) else video_env

    try:
        sync_interval = max(8, min(30, int(os.getenv("SYNC_INTERVAL_SECONDS", "12").strip())))
    except Exception:
        sync_interval = 12

    try:
        max_streams = max(1, min(20, int(os.getenv("MAX_CONCURRENT_STREAMS", "4").strip())))
    except Exception:
        max_streams = 4

    ffmpeg_bin = resolve_ffmpeg_binary()
    logger.info("he-thong", f"Python {sys.version.split()[0]} · Platform: {sys.platform} · Multi-Tenant Pool")
    logger.info("he-thong", f"DAVE E2EE: {'CO' if HAS_DAVE else 'KHONG (chi fallback)'} · Gioi han Go Live dong thoi: {max_streams}")
    logger.info("he-thong", f"FFmpeg: {ffmpeg_bin or 'KHONG TIM THAY (se dung silence pump)'}")
    logger.info("he-thong", f"Video nguon: {video_path} ({'san sang' if os.path.exists(video_path) else 'khong ton tai'})")

    sync_client = SiloSyncClient(logger)
    if not sync_client.mongo_uri and not (sync_client.sync_url and sync_client.sync_secret):
        logger.err(
            "dong-bo",
            "Chua cau hinh MONGO_URI hoac cap (MOONYS_SYNC_URL + SILO_SYNC_SECRET). Vui long kiem tra bien moi truong.",
        )

    stop_event = threading.Event()
    slots: dict[str, _UserSlot] = {}
    qr_auth = QrAuthManager(sync_client, logger)
    qr_auth.start()

    def _build_sub_silo_config(
        sub: SubAccountConfig,
        main_worker: SiloZoneWorker,
        cfg_version: int,
    ) -> SiloConfig:
        effective_cid = sub.channel_id
        effective_camp = sub.voice_camping_enabled
        if sub.follow_main_vc:
            if main_worker.voice_connected and main_worker.channel_id:
                effective_cid = main_worker.channel_id
                effective_camp = True
            elif not effective_cid:
                effective_camp = False
        return SiloConfig(
            user_id=f"sub-{sub.slot}",
            config_version=cfg_version,
            channel_id=effective_cid,
            auto_stream=sub.auto_stream,
            voice_camping_enabled=effective_camp,
            voice_self_mute=sub.voice_self_mute,
            voice_self_deaf=sub.voice_self_deaf,
            voice_self_video=sub.voice_self_video,
            auto_watch_stream=sub.auto_watch_stream,
            discord_token=sub.token,
            presence_enabled=False,
        )

    def _sync_sub_workers(slot: _UserSlot, cfg_version: int) -> None:
        for s_idx, sub_cfg in list(slot.sub_cfgs.items()):
            if not sub_cfg.token:
                old_sw = slot.sub_workers.pop(s_idx, None)
                if old_sw:
                    old_sw.shutdown()
                continue
            if slot.worker.active_token and sub_cfg.token == slot.worker.active_token:
                old_sw = slot.sub_workers.pop(s_idx, None)
                if old_sw:
                    old_sw.shutdown()
                logger.warn("pool", f"Acc phu #{s_idx + 1} trung token voi acc chinh — bo qua de tranh da session.")
                continue
            sw = slot.sub_workers.get(s_idx)
            if sw is None:
                sw = SiloZoneWorker(
                    logger,
                    video_path=video_path,
                    account_uid=f"{slot.user_id}:sub{s_idx}",
                    is_sub_account=True,
                    shared_channel_cache=slot.worker.channel_cache,
                )
                slot.sub_workers[s_idx] = sw
            sub_silo_cfg = _build_sub_silo_config(sub_cfg, slot.worker, cfg_version)
            sw.apply_config(sub_silo_cfg)
            if sub_cfg.follow_main_vc and slot.worker.stream_key:
                sw.notify_external_stream_key(slot.worker.stream_key)
        for s_idx in list(slot.sub_workers.keys()):
            if s_idx not in slot.sub_cfgs:
                old_sw = slot.sub_workers.pop(s_idx)
                old_sw.shutdown()

    def _handle_signal(signum: int, _frame: object) -> None:
        if stop_event.is_set():
            return
        sig_name = signal.Signals(signum).name if hasattr(signal, "Signals") else str(signum)
        logger.warn("tat-may", f"Nhan tin hieu {sig_name} — dang dung toan bo worker va luu gio stream...")
        stop_event.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            signal.signal(sig, _handle_signal)
        except Exception:
            pass

    def _stop_slot(uid: str, reason: str) -> dict[str, Any]:
        slot = slots.pop(uid)
        logger.info("pool", f"Dung worker cho user {uid} ({reason})")
        slot.game_engine.stop()
        sub_statuses: list[dict[str, Any]] = []
        for s_idx, sw in list(slot.sub_workers.items()):
            sw.shutdown()
            sub_statuses.append(sw.build_sub_status_payload(s_idx, is_online_override=False))
        slot.sub_workers.clear()
        slot.worker.shutdown()
        pl = slot.worker.build_status_payload(is_online_override=False)
        pl.update(slot.game_engine.build_status_fields(is_online=False))
        pl["sub_statuses"] = sub_statuses
        return pl

    last_sync_ts = 0.0
    first_sync_done = False

    try:
        while not stop_event.is_set():
            for slot in list(slots.values()):
                slot.worker.tick_timer()
                # Tu dong dong bo Voice Camping #1 -> Acc phu (follow_main_vc + auto_watch_stream)
                cur_vc_cid = slot.worker.channel_id if slot.worker.voice_connected else ""
                cur_skey = slot.worker.stream_key if slot.worker.stream_connected else ""
                if cur_vc_cid != slot.last_main_vc_cid or cur_skey != slot.last_main_stream_key:
                    slot.last_main_vc_cid = cur_vc_cid
                    slot.last_main_stream_key = cur_skey
                    if slot.sub_cfgs:
                        _sync_sub_workers(slot, max(1, slot.last_config_version))

            now = time.time()
            if now - last_sync_ts >= sync_interval or not first_sync_done:
                last_sync_ts = now
                workers_payload: dict[str, dict[str, Any]] = {}
                for uid, slot in list(slots.items()):
                    pl = slot.worker.build_status_payload()
                    pl.update(slot.game_engine.build_status_fields(is_online=pl["is_online"]))
                    pl["sub_statuses"] = [
                        sw.build_sub_status_payload(s_idx)
                        for s_idx, sw in sorted(slot.sub_workers.items())
                    ]
                    workers_payload[uid] = pl

                cfg_map, hours_map, mode = sync_client.sync_heartbeat_multi(workers_payload)
                if cfg_map is not None:
                    if not first_sync_done:
                        logger.ok(
                            "dong-bo",
                            f"Ket noi {mode} thanh cong · {len(cfg_map)} tai khoan dang hoat dong",
                        )
                        first_sync_done = True

                    # 1. Dung worker cac tai khoan da het han goi Playground Pass
                    expired_payloads: dict[str, dict[str, Any]] = {}
                    for uid in list(slots.keys()):
                        if uid not in cfg_map:
                            expired_payloads[uid] = _stop_slot(uid, "het han Playground Pass")
                    if expired_payloads:
                        try:
                            sync_client.sync_heartbeat_multi(expired_payloads)
                        except Exception:
                            pass

                    # 2. Phan bo slot Go Live dong thoi (uu tien Owner truoc)
                    ordered_uids = sorted(
                        cfg_map.keys(),
                        key=lambda u: (0 if u == SILO_DEFAULT_OWNER_ID else 1, u),
                    )
                    stream_slots_used = 0
                    cleared_payloads: dict[str, dict[str, Any]] = {}

                    for uid in ordered_uids:
                        cfg = cfg_map[uid]
                        if not cfg.discord_token:
                            if uid in slots:
                                cleared_payloads[uid] = _stop_slot(uid, "chua cau hinh token")
                            continue

                        stream_allowed = True
                        if cfg.auto_stream and cfg.channel_id:
                            if stream_slots_used < max_streams:
                                stream_slots_used += 1
                            else:
                                stream_allowed = False

                        slot = slots.get(uid)
                        if slot is None:
                            worker = SiloZoneWorker(logger, video_path=video_path, account_uid=uid)
                            game_engine = GamePlaytimeEngine(logger, user_id=uid)
                            worker.on_analytics_token = game_engine.set_gateway_analytics_token
                            game_engine.start()
                            slot = _UserSlot(
                                user_id=uid,
                                worker=worker,
                                game_engine=game_engine,
                            )
                            slots[uid] = slot
                            logger.ok(
                                "pool",
                                f"Khoi dong worker cho user {uid} (tong gio: {hours_map.get(uid, 0.0):.2f}h)",
                            )

                        if (
                            cfg.config_version != slot.last_config_version
                            or stream_allowed != slot.last_stream_allowed
                        ):
                            effective_cfg = copy.copy(cfg)
                            if not stream_allowed and effective_cfg.auto_stream:
                                effective_cfg.auto_stream = False
                                logger.warn(
                                    "pool",
                                    f"User {uid} tam hoan Go Live vi da dat gioi han {max_streams} luong dong thoi (Presence & Game van chay).",
                                )
                            logger.info(
                                "cau-hinh",
                                f"[{uid}] Ap dung v{cfg.config_version} (stream={effective_cfg.auto_stream}, game={effective_cfg.game_playtime_enabled}, presence={effective_cfg.presence_enabled})",
                            )
                            slot.last_config_version = cfg.config_version
                            slot.last_stream_allowed = stream_allowed
                            slot.worker.apply_config(effective_cfg)
                            slot.game_engine.apply_config(effective_cfg)
                            slot.sub_cfgs = {s.slot: s for s in cfg.sub_accounts}
                            _sync_sub_workers(slot, cfg.config_version)

                    if cleared_payloads:
                        try:
                            sync_client.sync_heartbeat_multi(cleared_payloads)
                        except Exception:
                            pass
                elif not first_sync_done:
                    logger.warn("dong-bo", "Chua nhan duoc cau hinh tu Web Moonys — se thu lai...")
                    first_sync_done = True

            time.sleep(1.0)
    finally:
        qr_auth.stop()
        final_workers: dict[str, dict[str, Any]] = {}
        for uid in list(slots.keys()):
            final_workers[uid] = _stop_slot(uid, "tat container")
        if final_workers:
            try:
                sync_client.sync_heartbeat_multi(final_workers)
                logger.ok("tat-may", f"Da cap nhat is_online=false cho {len(final_workers)} worker.")
            except Exception as exc:
                logger.warn("tat-may", f"Khong the gui heartbeat cuoi: {exc}")
        sync_client.close()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
