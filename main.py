#!/usr/bin/env python3
"""Entrypoint headless 24/7 cho Pterodactyl Daemon (Python 3.11/3.12 Linux) — Multi-Tenant Pool."""
from __future__ import annotations

import copy
import os
import signal
import sys
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent
load_dotenv(ROOT / ".env", override=False)

from game_playtime import GamePlaytimeEngine
from logger import ConsoleLogger
from streamer import HAS_DAVE, SiloZoneWorker, resolve_ffmpeg_binary
from sync_client import SILO_DEFAULT_OWNER_ID, SiloConfig, SiloSyncClient
from voice_keeper import VoiceKeeperWorker


@dataclass
class _UserSlot:
    user_id: str
    worker: SiloZoneWorker
    game_engine: GamePlaytimeEngine
    voice_keeper: VoiceKeeperWorker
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
        slot.voice_keeper.shutdown()
        slot.worker.shutdown()
        pl = slot.worker.build_status_payload(is_online_override=False)
        pl.update(slot.game_engine.build_status_fields(is_online=False))
        pl.update(slot.voice_keeper.build_status_fields(is_online_override=False))
        return pl

    last_sync_ts = 0.0
    first_sync_done = False

    try:
        while not stop_event.is_set():
            for slot in list(slots.values()):
                slot.worker.tick_timer()

            now = time.time()
            if now - last_sync_ts >= sync_interval or not first_sync_done:
                last_sync_ts = now
                workers_payload: dict[str, dict[str, Any]] = {}
                for uid, slot in list(slots.items()):
                    pl = slot.worker.build_status_payload()
                    vk_fields = slot.voice_keeper.build_status_fields()
                    pl["is_online"] = bool(pl["is_online"] or slot.voice_keeper.is_gateway_online())
                    pl.update(slot.game_engine.build_status_fields(is_online=pl["is_online"]))
                    pl.update(vk_fields)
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
                        has_any_work = bool(
                            cfg.discord_token
                            or (cfg.voice_keeper_enabled and cfg.voice_keeper_token)
                        )
                        if not has_any_work:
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
                            voice_keeper = VoiceKeeperWorker(
                                logger,
                                account_uid=uid,
                                channel_cache_provider=worker.channel_cache,
                            )
                            worker.on_analytics_token = game_engine.set_gateway_analytics_token
                            worker.on_stream_key_change = voice_keeper.set_external_stream_key
                            game_engine.start()
                            slot = _UserSlot(
                                user_id=uid,
                                worker=worker,
                                game_engine=game_engine,
                                voice_keeper=voice_keeper,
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
                                f"[{uid}] Ap dung v{cfg.config_version} (stream={effective_cfg.auto_stream}, voice_keeper={effective_cfg.voice_keeper_enabled}, op20={effective_cfg.voice_keeper_op20_enabled}, game={effective_cfg.game_playtime_enabled}, presence={effective_cfg.presence_enabled})",
                            )
                            slot.last_config_version = cfg.config_version
                            slot.last_stream_allowed = stream_allowed
                            slot.worker.apply_config(effective_cfg)
                            slot.game_engine.apply_config(effective_cfg)
                            slot.voice_keeper.apply_config(effective_cfg)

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
