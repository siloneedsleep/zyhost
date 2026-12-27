#!/usr/bin/env python3
"""Entrypoint headless 24/7 cho Pterodactyl Daemon (Python 3.11/3.12 Linux)."""
from __future__ import annotations

import os
import signal
import sys
import time
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent
load_dotenv(ROOT / ".env", override=False)

from game_playtime import GamePlaytimeEngine
from logger import ConsoleLogger
from streamer import HAS_DAVE, SiloZoneWorker, resolve_ffmpeg_binary
from sync_client import SiloSyncClient


def main() -> int:
    logger = ConsoleLogger()
    logger.banner()

    video_env = os.getenv("VIDEO_PATH", "assets/video.mp4").strip() or "assets/video.mp4"
    video_path = str((ROOT / video_env).resolve()) if not os.path.isabs(video_env) else video_env

    try:
        sync_interval = max(8, min(30, int(os.getenv("SYNC_INTERVAL_SECONDS", "12").strip())))
    except Exception:
        sync_interval = 12

    ffmpeg_bin = resolve_ffmpeg_binary()
    logger.info("he-thong", f"Python {sys.version.split()[0]} · Platform: {sys.platform}")
    logger.info("he-thong", f"DAVE E2EE: {'CO' if HAS_DAVE else 'KHONG (chi fallback)'}")
    logger.info("he-thong", f"FFmpeg: {ffmpeg_bin or 'KHONG TIM THAY (se dung silence pump)'}")
    logger.info("he-thong", f"Video nguon: {video_path} ({'san sang' if os.path.exists(video_path) else 'khong ton tai'})")

    sync_client = SiloSyncClient(logger)
    worker = SiloZoneWorker(logger, video_path=video_path)
    game_engine = GamePlaytimeEngine(logger)
    worker.on_analytics_token = game_engine.set_gateway_analytics_token
    game_engine.start()

    if not sync_client.mongo_uri and not (sync_client.sync_url and sync_client.sync_secret):
        logger.err(
            "dong-bo",
            "Chua cau hinh MONGO_URI hoac cap (MOONYS_SYNC_URL + SILO_SYNC_SECRET). Vui long kiem tra bien moi truong.",
        )

    stopping = {"flag": False}

    def _handle_signal(signum: int, _frame: object) -> None:
        if stopping["flag"]:
            return
        stopping["flag"] = True
        sig_name = signal.Signals(signum).name if hasattr(signal, "Signals") else str(signum)
        logger.warn("tat-may", f"Nhan tin hieu {sig_name} — dang dung Go Live va luu gio stream...")
        worker.stop_event.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            signal.signal(sig, _handle_signal)
        except Exception:
            pass

    last_config_version = -1
    last_sync_ts = 0.0
    first_sync_done = False

    try:
        while not worker.stop_event.is_set():
            worker.tick_timer()
            now = time.time()

            if now - last_sync_ts >= sync_interval or not first_sync_done:
                last_sync_ts = now
                payload = worker.build_status_payload()
                payload.update(game_engine.build_status_fields(is_online=payload["is_online"]))
                cfg, total_hours, mode = sync_client.sync_heartbeat(payload)
                if cfg is not None:
                    if not first_sync_done:
                        logger.ok(
                            "dong-bo",
                            f"Ket noi {mode} thanh cong · config v{cfg.config_version} · tong gio stream: {(total_hours or 0.0):.2f}h",
                        )
                        first_sync_done = True
                    if cfg.config_version != last_config_version:
                        logger.info(
                            "cau-hinh",
                            f"Ap dung cau hinh v{cfg.config_version} (stream={cfg.auto_stream}, game={cfg.game_playtime_enabled}, presence={cfg.presence_enabled})",
                        )
                        last_config_version = cfg.config_version
                        worker.apply_config(cfg)
                        game_engine.apply_config(cfg)
                elif not first_sync_done:
                    logger.warn("dong-bo", "Chua nhan duoc cau hinh tu Web Moonys — se thu lai...")
                    first_sync_done = True

            time.sleep(1.0)
    finally:
        game_engine.stop()
        worker.shutdown()
        try:
            final_payload = worker.build_status_payload(is_online_override=False)
            final_payload.update(game_engine.build_status_fields(is_online=False))
            sync_client.sync_heartbeat(final_payload)
            logger.ok("tat-may", "Da cap nhat is_online=false va luu gio stream/game sach se.")
        except Exception as exc:
            logger.warn("tat-may", f"Khong the gui heartbeat cuoi: {exc}")
        sync_client.close()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
