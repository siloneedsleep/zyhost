"""Logger tieng Viet unbuffered cho Pterodactyl Console (Linux/Windows safe)."""
from __future__ import annotations

import os
import sys
import threading
import time


class ConsoleLogger:
    RED = "\x1b[91m"
    GREEN = "\x1b[92m"
    YELLOW = "\x1b[93m"
    CYAN = "\x1b[96m"
    MAGENTA = "\x1b[95m"
    WHITE = "\x1b[97m"
    GREY = "\x1b[90m"
    RESET = "\x1b[0m"

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._use_color = os.getenv("NO_COLOR", "").strip() == ""
        try:
            sys.stdout.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)
        except Exception:
            pass
        try:
            sys.stderr.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)
        except Exception:
            pass

    def _c(self, code: str) -> str:
        return code if self._use_color else ""

    def _emit(self, glyph: str, tag: str, message: str, color: str) -> None:
        stamp = time.strftime("%H:%M:%S")
        line = (
            f"[{stamp}] {self._c(color)}{glyph}{self._c(self.RESET)} "
            f"{self._c(self.WHITE)}{tag:<11}{self._c(self.RESET)} | {message}"
        )
        with self._lock:
            print(line, flush=True)

    def ok(self, tag: str, message: str) -> None:
        self._emit("OK ", tag, message, self.GREEN)

    def info(self, tag: str, message: str) -> None:
        self._emit("INF", tag, message, self.CYAN)

    def live(self, tag: str, message: str) -> None:
        self._emit("LIV", tag, message, self.MAGENTA)

    def warn(self, tag: str, message: str) -> None:
        self._emit("WRN", tag, message, self.YELLOW)

    def err(self, tag: str, message: str) -> None:
        self._emit("ERR", tag, message, self.RED)

    def banner(self) -> None:
        sep = "=" * 62
        with self._lock:
            print(f"{self._c(self.CYAN)}{sep}{self._c(self.RESET)}", flush=True)
            print(
                f"  {self._c(self.WHITE)}PLAYGROUND / SILO ZONE WORKER (zyhost) — AUTOBADGE & CUSTOM PRESENCE{self._c(self.RESET)}",
                flush=True,
            )
            print(
                f"  {self._c(self.GREY)}Che do Headless 24/7 cho Pterodactyl Linux · Log unbuffered{self._c(self.RESET)}",
                flush=True,
            )
            print(f"{self._c(self.CYAN)}{sep}{self._c(self.RESET)}", flush=True)
