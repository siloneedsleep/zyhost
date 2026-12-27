"""Headless Discord Go Live + Voice v8/v9 + DAVE E2EE + Alt Viewer Op20 + Custom Presence Op3.

Ke thua logic cot loi tu https://github.com/siloneedsleep/autobadge (stream.py)
va toi uu cho Pterodactyl Linux container (1 vCPU · 1 GB RAM · 2 GB Disk).
"""
from __future__ import annotations

import base64
import json
import os
import random
import select
import shutil
import socket
import ssl
import struct
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timezone
from typing import Any

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from crypto_utils import redact_secret
from logger import ConsoleLogger
from sync_client import SiloConfig

try:
    import dave

    HAS_DAVE = True
except Exception:
    dave = None
    HAS_DAVE = False

ME_URL = "https://discord.com/api/v9/users/@me?with_analytics_token=true"
PROPERTIES_URL = "https://cordapi.dolfi.es/api/v2/properties/windows"
GATEWAY_URL = "gateway.discord.gg"

CLIENT_VERSION = "1.0.9253"
CLIENT_BUILD_NUMBER = 594031
NATIVE_BUILD_NUMBER = 88414
OS_VERSION = "10.0.26200"
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) discord/1.0.9253 Chrome/148.0.7778.280 "
    "Electron/42.7.1 Safari/537.36"
)

OPUS_SILENCE = b"\xf8\xff\xfe"


def _env_int(name: str, default: int, min_val: int, max_val: int) -> int:
    try:
        return max(min_val, min(max_val, int(os.getenv(name, str(default)).strip())))
    except Exception:
        return default


def _local_props() -> dict[str, Any]:
    return {
        "os": "Windows",
        "browser": "Discord Client",
        "release_channel": "stable",
        "client_version": CLIENT_VERSION,
        "os_version": OS_VERSION,
        "os_arch": "x64",
        "app_arch": "x64",
        "system_locale": "vi",
        "has_client_mods": False,
        "browser_user_agent": USER_AGENT,
        "browser_version": "42.7.1",
        "os_sdk_version": "26200",
        "client_build_number": CLIENT_BUILD_NUMBER,
        "native_build_number": NATIVE_BUILD_NUMBER,
        "client_event_source": None,
        "client_app_state": "focused",
    }


def build_super_props() -> tuple[str, dict[str, Any]]:
    hb = str(uuid.uuid4())
    sig = str(uuid.uuid4())
    try:
        req = urllib.request.Request(
            PROPERTIES_URL,
            method="POST",
            data=b"{}",
            headers={"content-type": "application/json", "user-agent": USER_AGENT},
        )
        with urllib.request.urlopen(req, timeout=8) as resp:
            props = json.loads(resp.read().decode("utf-8"))["properties"]
    except Exception:
        props = _local_props()
    props["client_launch_id"] = str(uuid.uuid4())
    props["launch_signature"] = sig
    props["client_heartbeat_session_id"] = hb
    raw = json.dumps(props, separators=(",", ":")).encode("utf-8")
    return base64.b64encode(raw).decode("ascii"), props


def _user_id_from_token(token: str) -> str:
    try:
        first = token.split(".", 1)[0]
        pad = "=" * (-len(first) % 4)
        return base64.b64decode(first + pad).decode("utf-8")
    except Exception:
        return ""


def _discord_avatar_url(user_id: str, avatar_hash: str | None) -> str | None:
    if not user_id:
        return None
    if avatar_hash:
        ext = "gif" if avatar_hash.startswith("a_") else "png"
        return f"https://cdn.discordapp.com/avatars/{user_id}/{avatar_hash}.{ext}?size=256"
    try:
        idx = abs(int(user_id) >> 22) % 6
    except Exception:
        idx = 0
    return f"https://cdn.discordapp.com/embed/avatars/{idx}.png"


def _discord_api_get(url: str, token: str, super_props: str = "") -> tuple[int, dict[str, Any]]:
    headers = {"authorization": token, "user-agent": USER_AGENT}
    if super_props:
        headers["x-super-properties"] = super_props
    req = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        try:
            err_data = json.loads(exc.read().decode("utf-8"))
        except Exception:
            err_data = {"message": str(exc.reason)}
        return exc.code, err_data
    except Exception as exc:
        return 0, {"message": str(exc)}


def resolve_ffmpeg_binary() -> str | None:
    found = shutil.which("ffmpeg")
    if found:
        return found
    try:
        import imageio_ffmpeg

        return imageio_ffmpeg.get_ffmpeg_exe()
    except Exception:
        return None


def _format_timer(seconds: float | int) -> str:
    total = max(0, int(seconds))
    return f"{total // 3600:02d}h:{(total % 3600) // 60:02d}m:{total % 60:02d}s"


class MiniWebSocket:
    """Client WebSocket RFC 6455 thuan stdlib ho tro ca JSON text va binary frame."""

    def __init__(self, host: str, port: int = 443, path: str = "/", origin: str = "https://discord.com") -> None:
        raw = host.strip()
        if "://" in raw:
            parsed = urllib.parse.urlsplit(raw)
            self.host = parsed.hostname or raw
            self.port = parsed.port or port
        else:
            host_clean = raw.rstrip("/")
            if ":" in host_clean and "/" not in host_clean:
                h, p = host_clean.split(":", 1)
                self.host = h
                self.port = int(p) if p.isdigit() else port
            else:
                self.host = host_clean.split("/", 1)[0]
                self.port = port

        self.path = path
        self.origin = origin
        self.sock: ssl.SSLSocket | None = None
        self.closed = True
        self._buf = bytearray()
        self._lock = threading.RLock()

    def connect(self) -> None:
        raw_sock = socket.create_connection((self.host, self.port), timeout=15)
        ctx = ssl.create_default_context()
        self.sock = ctx.wrap_socket(raw_sock, server_hostname=self.host)
        sec_key = base64.b64encode(os.urandom(16)).decode("ascii")
        host_hdr = self.host if self.port == 443 else f"{self.host}:{self.port}"
        headers = [
            f"GET {self.path} HTTP/1.1",
            f"Host: {host_hdr}",
            "Upgrade: websocket",
            "Connection: Upgrade",
            f"Sec-WebSocket-Key: {sec_key}",
            "Sec-WebSocket-Version: 13",
            "Pragma: no-cache",
            "Cache-Control: no-cache",
        ]
        if self.origin:
            headers.append(f"Origin: {self.origin}")
        headers.append(f"User-Agent: {USER_AGENT}")
        self.sock.sendall(("\r\n".join(headers) + "\r\n\r\n").encode("utf-8"))

        header_data = b""
        while b"\r\n\r\n" not in header_data:
            chunk = self.sock.recv(4096)
            if not chunk:
                self.close()
                raise ConnectionError("failed handshake")
            header_data += chunk

        header_part, _, leftover = header_data.partition(b"\r\n\r\n")
        first_line = header_part.split(b"\r\n")[0].decode("utf-8", "ignore")
        if "101" not in first_line:
            self.close()
            raise ConnectionError(f"handshake rejected: {first_line}")
        self._buf = bytearray(leftover)
        self.closed = False

    def _send_frame(self, opcode: int, payload: bytes) -> None:
        with self._lock:
            if self.closed or not self.sock:
                raise ConnectionError("socket closed")
            try:
                length = len(payload)
                mask_key = os.urandom(4)
                header = bytearray([0x80 | opcode])
                if length <= 125:
                    header.append(0x80 | length)
                elif length <= 65535:
                    header.append(0x80 | 126)
                    header.extend(length.to_bytes(2, "big"))
                else:
                    header.append(0x80 | 127)
                    header.extend(length.to_bytes(8, "big"))
                header.extend(mask_key)
                masked = bytes(payload[i] ^ mask_key[i % 4] for i in range(length))
                self.sock.sendall(bytes(header) + masked)
            except Exception as exc:
                self.close()
                raise ConnectionError(f"socket write error: {exc}") from exc

    def send(self, data: str) -> None:
        self._send_frame(0x1, data.encode("utf-8"))

    def send_binary(self, data: bytes) -> None:
        self._send_frame(0x2, data)

    def _recv_exact(self, n: int) -> bytes:
        buf = bytearray()
        if self._buf:
            take = min(n, len(self._buf))
            buf.extend(self._buf[:take])
            del self._buf[:take]
        while len(buf) < n:
            if not self.sock:
                raise ConnectionError("socket closed")
            chunk = self.sock.recv(n - len(buf))
            if not chunk:
                raise ConnectionError("socket closed during read")
            buf.extend(chunk)
        return bytes(buf)

    def recv(self, timeout: float = 1.0) -> dict[str, Any] | None:
        if self.closed or not self.sock:
            return None
        try:
            if not self._buf and not self.sock.pending():
                r, _, _ = select.select([self.sock], [], [], timeout)
                if not r:
                    return None
            head = self._recv_exact(2)
        except Exception:
            self.close()
            return None

        opcode = head[0] & 0x0F
        if opcode == 0x8:
            code = 0
            reason = ""
            try:
                c_len = head[1] & 0x7F
                if c_len == 126:
                    c_len = int.from_bytes(self._recv_exact(2), "big")
                if c_len >= 2:
                    p = self._recv_exact(c_len)
                    code = struct.unpack(">H", p[:2])[0]
                    reason = p[2:].decode("utf-8", "ignore")
            except Exception:
                pass
            self.close()
            return {"op": "close", "code": code, "reason": reason}
        if opcode == 0x9:
            try:
                p_len = head[1] & 0x7F
                if p_len == 126:
                    p_len = int.from_bytes(self._recv_exact(2), "big")
                elif p_len == 127:
                    p_len = int.from_bytes(self._recv_exact(8), "big")
                ping_payload = self._recv_exact(p_len) if p_len else b""
                self._send_frame(0xA, ping_payload)
            except Exception:
                self.close()
            return {"op": "ping"}

        length = head[1] & 0x7F
        try:
            if length == 126:
                length = int.from_bytes(self._recv_exact(2), "big")
            elif length == 127:
                length = int.from_bytes(self._recv_exact(8), "big")
            payload = self._recv_exact(length)
            if opcode == 0xA:
                return {"op": "pong"}
            if opcode == 0x2:
                return {"op": "binary", "data": payload}
            return json.loads(payload.decode("utf-8"))
        except Exception:
            self.close()
            return None

    def close(self) -> None:
        self.closed = True
        with self._lock:
            if self.sock:
                try:
                    self.sock.close()
                except Exception:
                    pass
                self.sock = None


class MediaStreamPump:
    """Bom video H.264 + audio Opus tu FFmpeg (co fallback imageio-ffmpeg) len Discord UDP."""

    def __init__(self, voice_conn: "VoiceConnection", video_path: str, logger: ConsoleLogger) -> None:
        self.conn = voice_conn
        self.video_path = video_path
        self.logger = logger
        self.running = False
        self.v_proc: subprocess.Popen[bytes] | None = None
        self.a_proc: subprocess.Popen[bytes] | None = None
        self.v_thread: threading.Thread | None = None
        self.a_thread: threading.Thread | None = None
        self.width = _env_int("STREAM_WIDTH", 848, 320, 1920)
        self.height = _env_int("STREAM_HEIGHT", 480, 240, 1080)
        self.fps = _env_int("STREAM_FPS", 24, 10, 60)
        self.bitrate = os.getenv("STREAM_BITRATE", "900k").strip() or "900k"

    def _send_rtcp_sr(self, cipher: AESGCM, ssrc: int, rtp_ts: int, pkt_count: int, byte_count: int) -> None:
        if not self.conn.udp_sock:
            return
        ntp_now = time.time() + 2208988800.0
        ntp_msw = int(ntp_now)
        ntp_lsw = int((ntp_now - ntp_msw) * 0x100000000) & 0xFFFFFFFF
        header = struct.pack(">BBHI", 0x80, 200, 6, ssrc)
        payload = struct.pack(
            ">IIIII",
            ntp_msw,
            ntp_lsw,
            rtp_ts & 0xFFFFFFFF,
            pkt_count & 0xFFFFFFFF,
            byte_count & 0xFFFFFFFF,
        )
        with self.conn._nonce_lock:
            self.conn.nonce_counter += 1
            cnt = self.conn.nonce_counter
        nonce = struct.pack(">I", cnt) + b"\x00" * 8
        enc_sr = cipher.encrypt(nonce, payload, header)
        try:
            self.conn.udp_sock.sendto(
                header + enc_sr + struct.pack(">I", cnt),
                (self.conn.voice_ip, self.conn.voice_port),
            )
        except Exception:
            pass

    def start(self) -> bool:
        if not os.path.exists(self.video_path):
            self.logger.warn("ffmpeg", f"Khong tim thay {self.video_path} — chuyen sang silence pump")
            return False
        if not self.conn.secret_key or not self.conn.udp_sock:
            self.logger.warn("ffmpeg", "Thieu secret_key hoac UDP socket — chuyen sang silence pump")
            return False
        ffmpeg_bin = resolve_ffmpeg_binary()
        if not ffmpeg_bin:
            self.logger.warn("ffmpeg", "Khong tim thay ffmpeg / imageio-ffmpeg — chuyen sang silence pump")
            return False

        try:
            gop = max(self.fps, 24)
            v_cmd = [
                ffmpeg_bin,
                "-hide_banner",
                "-loglevel",
                "error",
                "-stream_loop",
                "-1",
                "-i",
                self.video_path,
                "-r",
                str(self.fps),
                "-vf",
                f"scale={self.width}:{self.height}",
                "-c:v",
                "libx264",
                "-preset",
                "ultrafast",
                "-tune",
                "zerolatency",
                "-threads",
                "1",
                "-b:v",
                self.bitrate,
                "-maxrate",
                self.bitrate,
                "-bufsize",
                "1800k",
                "-g",
                str(gop),
                "-keyint_min",
                str(gop),
                "-sc_threshold",
                "0",
                "-bf",
                "0",
                "-b_strategy",
                "0",
                "-flags",
                "+low_delay",
                "-force_key_frames",
                "expr:gte(t,n_forced*1)",
                "-profile:v",
                "baseline",
                "-level",
                "3.1",
                "-x264opts",
                f"b-pyramid=0:bframes=0:ref=1:no-scenecut=1:keyint={gop}:min-keyint={gop}",
                "-pix_fmt",
                "yuv420p",
                "-bsf:v",
                "h264_mp4toannexb,dump_extra=freq=keyframe,h264_metadata=aud=insert",
                "-an",
                "-f",
                "h264",
                "pipe:1",
            ]
            a_cmd = [
                ffmpeg_bin,
                "-hide_banner",
                "-loglevel",
                "error",
                "-stream_loop",
                "-1",
                "-i",
                self.video_path,
                "-vn",
                "-c:a",
                "libopus",
                "-ar",
                "48000",
                "-ac",
                "2",
                "-b:a",
                "64k",
                "-frame_duration",
                "20",
                "-f",
                "opus",
                "pipe:1",
            ]
            self.running = True
            self.v_proc = subprocess.Popen(
                v_cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, bufsize=524288
            )
            self.a_proc = subprocess.Popen(
                a_cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, bufsize=65536
            )
            self.v_thread = threading.Thread(target=self._pump_video, daemon=True)
            self.a_thread = threading.Thread(target=self._pump_audio, daemon=True)
            self.v_thread.start()
            self.a_thread.start()
            self.logger.ok(
                "ffmpeg",
                f"Dang phat {os.path.basename(self.video_path)} ({self.width}x{self.height}@{self.fps}fps, {self.bitrate})",
            )
            return True
        except Exception as exc:
            self.logger.err("ffmpeg", f"Khoi chay FFmpeg that bai: {exc}")
            self.stop()
            return False

    def _pump_video(self) -> None:
        cipher = AESGCM(self.conn.secret_key[:32])
        v_seq = random.randint(0, 0x7FFF)
        v_ts = random.randint(0, 0x7FFFFFFF)
        video_ssrc = self.conn.video_ssrc or (self.conn.ssrc + 1)
        buf = bytearray()
        cur_frame: list[bytes] = []
        next_time = time.monotonic()
        frame_interval = 1.0 / float(self.fps)
        ts_step = int(90000 / float(self.fps))
        v_pkts = 0
        v_bytes = 0
        last_sr = time.monotonic()

        def send_frame(nalus: list[bytes]) -> None:
            nonlocal v_seq, v_ts, next_time, v_pkts, v_bytes, last_sr
            if not nalus or not self.running or not self.conn.udp_sock:
                return

            if HAS_DAVE and self.conn.dave_encryptor and not self.conn.dave_encryptor.is_passthrough_mode():
                try:
                    annex_b = b"".join(b"\x00\x00\x00\x01" + n for n in nalus)
                    enc_frame = self.conn.dave_encryptor.encrypt(dave.MediaType.video, video_ssrc, annex_b)
                    if enc_frame is not None:
                        parsed_nalus: list[bytes] = []
                        ebuf = bytearray(enc_frame)
                        while True:
                            p4 = ebuf.find(b"\x00\x00\x00\x01", 4)
                            p3 = ebuf.find(b"\x00\x00\x01", 3)
                            poss = [x for x in (p4, p3) if x != -1]
                            if not poss:
                                sc = 4 if ebuf.startswith(b"\x00\x00\x00\x01") else (3 if ebuf.startswith(b"\x00\x00\x01") else 0)
                                rem = bytes(ebuf[sc:])
                                if rem:
                                    parsed_nalus.append(rem)
                                break
                            next_p = min(poss)
                            nal = bytes(ebuf[:next_p])
                            ebuf = ebuf[next_p:]
                            sc = 4 if nal.startswith(b"\x00\x00\x00\x01") else 3
                            rem = nal[sc:]
                            if rem:
                                parsed_nalus.append(rem)
                        if parsed_nalus:
                            nalus = parsed_nalus
                except Exception:
                    pass

            for n_idx, data in enumerate(nalus):
                is_last_nalu = n_idx == len(nalus) - 1
                hdr = data[0]
                ntype = hdr & 0x1F
                if len(data) <= 1100:
                    marker = 0x80 if is_last_nalu else 0x00
                    rtp_hdr = struct.pack(">BBHII", 0x90, marker | 101, v_seq & 0xFFFF, v_ts & 0xFFFFFFFF, video_ssrc)
                    pkt_hdr = rtp_hdr + b"\xbe\xde\x00\x01"
                    plaintext = b"\x51\x00\x00\x00" + data
                    with self.conn._nonce_lock:
                        self.conn.nonce_counter += 1
                        cnt = self.conn.nonce_counter
                    enc = cipher.encrypt(struct.pack(">I", cnt) + b"\x00" * 8, plaintext, pkt_hdr)
                    packet = pkt_hdr + enc + struct.pack(">I", cnt)
                    try:
                        self.conn.udp_sock.sendto(packet, (self.conn.voice_ip, self.conn.voice_port))
                        v_pkts += 1
                        v_bytes += len(packet)
                    except Exception:
                        pass
                    v_seq = (v_seq + 1) & 0xFFFF
                else:
                    fu_ind = (hdr & 0xE0) | 28
                    body = data[1:]
                    csize = 1100
                    total_chunks = (len(body) + csize - 1) // csize
                    for idx in range(total_chunks):
                        c = body[idx * csize : (idx + 1) * csize]
                        if idx == 0:
                            fu_hdr = 0x80 | ntype
                        elif idx == total_chunks - 1:
                            fu_hdr = 0x40 | ntype
                        else:
                            fu_hdr = ntype
                        is_last_pkt = is_last_nalu and (idx == total_chunks - 1)
                        marker = 0x80 if is_last_pkt else 0x00
                        rtp_hdr = struct.pack(">BBHII", 0x90, marker | 101, v_seq & 0xFFFF, v_ts & 0xFFFFFFFF, video_ssrc)
                        pkt_hdr = rtp_hdr + b"\xbe\xde\x00\x01"
                        plaintext = b"\x51\x00\x00\x00" + bytes([fu_ind, fu_hdr]) + c
                        with self.conn._nonce_lock:
                            self.conn.nonce_counter += 1
                            cnt = self.conn.nonce_counter
                        enc = cipher.encrypt(struct.pack(">I", cnt) + b"\x00" * 8, plaintext, pkt_hdr)
                        packet = pkt_hdr + enc + struct.pack(">I", cnt)
                        try:
                            self.conn.udp_sock.sendto(packet, (self.conn.voice_ip, self.conn.voice_port))
                            v_pkts += 1
                            v_bytes += len(packet)
                        except Exception:
                            pass
                        v_seq = (v_seq + 1) & 0xFFFF

            v_ts = (v_ts + ts_step) & 0xFFFFFFFF
            now = time.monotonic()
            if now - last_sr >= 1.0:
                self._send_rtcp_sr(cipher, video_ssrc, v_ts, v_pkts, v_bytes)
                last_sr = now
            delay = next_time - now
            if delay > 0:
                time.sleep(delay)
            elif delay < -0.15:
                next_time = now
            next_time += frame_interval

        while self.running and self.v_proc and self.v_proc.stdout:
            try:
                chunk = self.v_proc.stdout.read(4096)
                if not chunk:
                    break
                buf.extend(chunk)
                while True:
                    p4 = buf.find(b"\x00\x00\x00\x01", 4)
                    p3 = buf.find(b"\x00\x00\x01", 3)
                    positions = [p for p in (p4, p3) if p != -1]
                    if not positions:
                        break
                    next_pos = min(positions)
                    nalu = bytes(buf[:next_pos])
                    buf = buf[next_pos:]
                    sc_len = 4 if nalu.startswith(b"\x00\x00\x00\x01") else 3
                    data = nalu[sc_len:]
                    if not data:
                        continue
                    if (data[0] & 0x1F) == 9:
                        if cur_frame:
                            send_frame(cur_frame)
                            cur_frame = []
                    else:
                        cur_frame.append(data)
            except Exception:
                break
        if cur_frame:
            send_frame(cur_frame)

    def _pump_audio(self) -> None:
        cipher = AESGCM(self.conn.secret_key[:32])
        a_seq = random.randint(0, 0x7FFF)
        a_ts = random.randint(0, 0x7FFFFFFF)
        buf = bytearray()
        next_time = time.monotonic()
        a_pkts = 0
        a_bytes = 0
        last_a_sr = time.monotonic()
        while self.running and self.a_proc and self.a_proc.stdout and self.conn.udp_sock:
            try:
                chunk = self.a_proc.stdout.read(4096)
                if not chunk:
                    break
                buf.extend(chunk)
                while len(buf) >= 27:
                    if buf[:4] != b"OggS":
                        idx = buf.find(b"OggS")
                        if idx == -1:
                            buf.clear()
                            break
                        buf = buf[idx:]
                        if len(buf) < 27:
                            break
                    n_segs = buf[26]
                    if len(buf) < 27 + n_segs:
                        break
                    seg_table = buf[27 : 27 + n_segs]
                    body_len = sum(seg_table)
                    if len(buf) < 27 + n_segs + body_len:
                        break
                    body = buf[27 + n_segs : 27 + n_segs + body_len]
                    buf = buf[27 + n_segs + body_len :]
                    offset = 0
                    cur_pkt = bytearray()
                    for s in seg_table:
                        cur_pkt.extend(body[offset : offset + s])
                        offset += s
                        if s < 255:
                            p = bytes(cur_pkt)
                            cur_pkt = bytearray()
                            if p.startswith((b"OpusHead", b"OpusTags")):
                                continue
                            if HAS_DAVE and self.conn.dave_encryptor and not self.conn.dave_encryptor.is_passthrough_mode():
                                try:
                                    enc_p = self.conn.dave_encryptor.encrypt(dave.MediaType.audio, self.conn.ssrc, p)
                                    if enc_p is not None:
                                        p = enc_p
                                except Exception:
                                    pass
                            rtp = struct.pack(">BBHII", 0x80, 120, a_seq & 0xFFFF, a_ts & 0xFFFFFFFF, self.conn.ssrc)
                            with self.conn._nonce_lock:
                                self.conn.nonce_counter += 1
                                cnt = self.conn.nonce_counter
                            enc = cipher.encrypt(struct.pack(">I", cnt) + b"\x00" * 8, p, rtp)
                            packet = rtp + enc + struct.pack(">I", cnt)
                            try:
                                self.conn.udp_sock.sendto(packet, (self.conn.voice_ip, self.conn.voice_port))
                                a_pkts += 1
                                a_bytes += len(packet)
                            except Exception:
                                pass
                            a_seq = (a_seq + 1) & 0xFFFF
                            a_ts = (a_ts + 960) & 0xFFFFFFFF
                            now = time.monotonic()
                            if now - last_a_sr >= 1.0:
                                self._send_rtcp_sr(cipher, self.conn.ssrc, a_ts, a_pkts, a_bytes)
                                last_a_sr = now
                            delay = next_time - now
                            if delay > 0:
                                time.sleep(delay)
                            elif delay < -0.15:
                                next_time = now
                            next_time += 0.020
            except Exception:
                break

    @staticmethod
    def _stop_proc(proc: subprocess.Popen[bytes] | None) -> None:
        if not proc:
            return
        try:
            proc.terminate()
            proc.wait(timeout=1.5)
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass

    def stop(self) -> None:
        self.running = False
        self._stop_proc(self.v_proc)
        self._stop_proc(self.a_proc)
        self.v_proc = None
        self.a_proc = None


class VoiceConnection:
    """Quan ly Voice Gateway v8/v9 + UDP discovery + DAVE MLS E2EE."""

    def __init__(
        self,
        endpoint: str,
        server_id: str,
        user_id: str,
        session_id: str,
        token: str,
        logger: ConsoleLogger,
        label: str = "voice",
        is_stream: bool = False,
        stream_key: str = "",
        channel_id: str = "",
    ) -> None:
        raw_ep = endpoint.strip()
        parsed = urllib.parse.urlsplit(raw_ep if "://" in raw_ep else f"wss://{raw_ep}")
        self.host = parsed.hostname or raw_ep.replace("wss://", "").split("/", 1)[0].split(":", 1)[0]
        self.port = parsed.port or 443
        self.base_path = parsed.path.rstrip("/")
        self.base_query = parsed.query
        self.voice_version = 8
        self.seq_ack = -1
        self.server_id = server_id
        self.user_id = user_id
        self.session_id = session_id
        self.token = token
        self.logger = logger
        self.label = label
        self.is_stream = is_stream
        self.stream_key = stream_key
        self.channel_id = channel_id

        self.ws: MiniWebSocket | None = None
        self.udp_sock: socket.socket | None = None
        self.ssrc = 0
        self.video_ssrc = 0
        self.rtx_ssrc = 0
        self.voice_ip = ""
        self.voice_port = 0
        self.external_ip = ""
        self.external_port = 0
        self.secret_key = b""
        self.encryption_mode = ""
        self.heartbeat_interval = 13.75
        self.running = False
        self.closed = False
        self.nonce_counter = 0
        self._nonce_lock = threading.Lock()
        self._media_pump: MediaStreamPump | None = None
        self.connected_users: set[str] = set()
        self.dave_session: Any = None
        self.dave_encryptor: Any = None
        self.dave_protocol_version = 0

    def _init_dave(self) -> None:
        if not HAS_DAVE:
            return
        try:
            ver = self.dave_protocol_version if self.dave_protocol_version > 0 else 1
            if self.is_stream and str(self.server_id).isdigit():
                gid = int(self.server_id) - 1
            elif self.channel_id and str(self.channel_id).isdigit():
                gid = int(self.channel_id)
            elif str(self.server_id).isdigit():
                gid = int(self.server_id)
            else:
                gid = 0
            self.dave_session = dave.Session()
            self.dave_session.init(ver, gid, str(self.user_id))
            self.dave_encryptor = dave.Encryptor()
            self.dave_encryptor.set_passthrough_mode(True)
            if self.ssrc:
                self.dave_encryptor.assign_ssrc_to_codec(self.ssrc, dave.Codec.opus)
            self.dave_encryptor.assign_ssrc_to_codec(self.video_ssrc or (self.ssrc + 1), dave.Codec.h264)
            pkg = self.dave_session.get_marshalled_key_package()
            if pkg and self.ws and not self.ws.closed:
                self.ws.send_binary(bytes([26]) + pkg)
        except Exception:
            pass

    def _update_dave_ratchet(self) -> None:
        if not HAS_DAVE or not self.dave_session:
            return
        try:
            if self.dave_protocol_version == 0:
                if self.dave_encryptor:
                    self.dave_encryptor.set_passthrough_mode(True)
                return
            if self.dave_session.has_established_group():
                ratchet = self.dave_session.get_key_ratchet(str(self.user_id))
                if ratchet and self.dave_encryptor:
                    self.dave_encryptor.set_key_ratchet(ratchet)
                    self.dave_encryptor.set_passthrough_mode(False)
        except Exception:
            pass

    def _build_ws_path(self, version: int) -> str:
        base = self.base_path if self.base_path else "/"
        params = [(k, v) for k, v in urllib.parse.parse_qsl(self.base_query, keep_blank_values=True) if k != "v"]
        params.append(("v", str(version)))
        return f"{base}?{urllib.parse.urlencode(params)}"

    def connect(self) -> bool:
        last_exc: Exception | None = None
        for ver in (8, 9, 7):
            try:
                ws = MiniWebSocket(self.host, port=self.port, path=self._build_ws_path(ver))
                ws.connect()
                self.ws = ws
                self.voice_version = ver
                self.seq_ack = -1
                last_exc = None
                break
            except Exception as exc:
                last_exc = exc
                if "404" in str(exc):
                    continue
                break
        if last_exc is not None or not self.ws:
            self.logger.err(self.label, f"Ket noi voice WS that bai: {last_exc}")
            return False

        msg = self._recv_op(8, timeout=10)
        if not msg:
            self.logger.err(self.label, "Khong nhan duoc Hello tu voice server")
            return False
        self.heartbeat_interval = msg.get("d", {}).get("heartbeat_interval", 13750) / 1000.0

        identify_d: dict[str, Any] = {
            "server_id": self.server_id,
            "user_id": self.user_id,
            "session_id": self.session_id,
            "token": self.token,
            "max_dave_protocol_version": 1,
        }
        if self.voice_version >= 9 and self.channel_id:
            identify_d["channel_id"] = self.channel_id
        if self.is_stream:
            if self.stream_key:
                identify_d["stream_key"] = self.stream_key
            identify_d["video"] = True
            identify_d["streams"] = [{"type": "screen", "rid": "100", "quality": 100}]
        self.ws.send(json.dumps({"op": 0, "d": identify_d}))

        msg = self._recv_op(2, timeout=10)
        if not msg:
            self.logger.err(self.label, "Khong nhan duoc Ready tu voice server")
            return False

        d = msg.get("d", {})
        self.ssrc = d.get("ssrc", 0)
        streams = d.get("streams", [])
        if isinstance(streams, list) and streams:
            self.video_ssrc = streams[0].get("ssrc", self.ssrc + 1)
            self.rtx_ssrc = streams[0].get("rtx_ssrc", self.video_ssrc + 1)
        else:
            self.video_ssrc = self.ssrc + 1
            self.rtx_ssrc = self.ssrc + 2
        self.voice_ip = d.get("ip", "")
        self.voice_port = d.get("port", 0)
        modes = d.get("modes", [])
        for mode in (
            "aead_aes256_gcm_rtpsize",
            "aead_xchacha20_poly1305_rtpsize",
            "xsalsa20_poly1305_lite",
            "xsalsa20_poly1305",
        ):
            if mode in modes:
                self.encryption_mode = mode
                break
        if not self.encryption_mode and modes:
            self.encryption_mode = modes[0]

        if not self._udp_discovery():
            self.external_ip = "127.0.0.1"
            self.external_port = random.randint(10000, 60000)

        codecs: list[dict[str, Any]] = [
            {"name": "opus", "type": "audio", "priority": 1000, "payload_type": 120}
        ]
        if self.is_stream:
            codecs.extend(
                [
                    {
                        "name": "H264",
                        "type": "video",
                        "priority": 1000,
                        "payload_type": 101,
                        "rtx_payload_type": 102,
                        "encode": True,
                        "decode": True,
                    },
                    {
                        "name": "VP8",
                        "type": "video",
                        "priority": 2000,
                        "payload_type": 103,
                        "rtx_payload_type": 104,
                        "encode": True,
                        "decode": True,
                    },
                ]
            )

        self.ws.send(
            json.dumps(
                {
                    "op": 1,
                    "d": {
                        "protocol": "udp",
                        "data": {
                            "address": self.external_ip,
                            "port": self.external_port,
                            "mode": self.encryption_mode,
                        },
                        "codecs": codecs,
                    },
                }
            )
        )

        msg = self._recv_op(4, timeout=10)
        if msg:
            sd = msg.get("d", {})
            self.secret_key = bytes(sd.get("secret_key", []))
            self.encryption_mode = sd.get("mode", self.encryption_mode)
            self.dave_protocol_version = sd.get("dave_protocol_version", 0)
            self.logger.ok(
                self.label,
                f"San sang v{self.voice_version} (mode={self.encryption_mode}, dave={self.dave_protocol_version})",
            )
            if HAS_DAVE:
                self._init_dave()
        self.running = True
        return True

    def _recv_op(self, target_op: int, timeout: float = 10) -> dict[str, Any] | None:
        deadline = time.time() + timeout
        while time.time() < deadline and self.ws:
            msg = self.ws.recv(timeout=min(max(0.1, deadline - time.time()), 2.0))
            if msg is None:
                if self.ws.closed:
                    return None
                continue
            if msg.get("seq") is not None:
                try:
                    self.seq_ack = int(msg["seq"])
                except Exception:
                    pass
            if msg.get("op") == "close":
                self.logger.err(self.label, f"Voice server dong ket noi: {msg.get('code')} ({msg.get('reason')})")
                return None
            if msg.get("op") == target_op:
                return msg
            if msg.get("op") == 3:
                self._send_heartbeat()
        return None

    def _send_heartbeat(self) -> None:
        if self.ws and not self.ws.closed:
            try:
                nonce = int(time.time() * 1000)
                payload = (
                    {"op": 3, "d": {"t": nonce, "seq_ack": self.seq_ack}}
                    if self.voice_version >= 8
                    else {"op": 3, "d": nonce}
                )
                self.ws.send(json.dumps(payload))
            except Exception:
                pass

    def _udp_discovery(self) -> bool:
        try:
            self.udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            self.udp_sock.settimeout(5)
            packet = bytearray(74)
            struct.pack_into(">HHI", packet, 0, 0x0001, 70, self.ssrc)
            self.udp_sock.sendto(bytes(packet), (self.voice_ip, self.voice_port))
            data, _ = self.udp_sock.recvfrom(256)
            if len(data) < 74:
                return False
            ip_end = data.index(0, 8)
            self.external_ip = data[8:ip_end].decode("utf-8")
            self.external_port = struct.unpack_from(">H", data, 72)[0]
            return bool(self.external_ip)
        except Exception:
            if self.udp_sock:
                try:
                    self.udp_sock.close()
                except Exception:
                    pass
                self.udp_sock = None
            return False

    def start_heartbeat(self) -> None:
        def _loop() -> None:
            if str(self.user_id):
                self.connected_users.add(str(self.user_id))
            last_hb = time.time()
            while self.running and self.ws and not self.ws.closed:
                now = time.time()
                if now - last_hb >= self.heartbeat_interval:
                    self._send_heartbeat()
                    last_hb = now
                try:
                    msg = self.ws.recv(timeout=1.0)
                    if not msg:
                        continue
                    if msg.get("seq") is not None:
                        try:
                            self.seq_ack = int(msg["seq"])
                        except Exception:
                            pass
                    op = msg.get("op")
                    if op == 3:
                        self._send_heartbeat()
                        last_hb = time.time()
                    elif op == 11:
                        for uid in (msg.get("d") or {}).get("user_ids", []):
                            self.connected_users.add(str(uid))
                    elif op == 13:
                        self.connected_users.discard(str((msg.get("d") or {}).get("user_id", "")))
                    elif op == 21:
                        d = msg.get("d") or {}
                        t_id = d.get("transition_id")
                        self.dave_protocol_version = d.get("protocol_version", 1)
                        if not self.dave_session:
                            self._init_dave()
                        if t_id == 0:
                            self._init_dave()
                            self._update_dave_ratchet()
                        elif t_id is not None:
                            self.ws.send(json.dumps({"op": 23, "d": {"transition_id": t_id}}))
                    elif op == 22:
                        self._update_dave_ratchet()
                    elif op == 24:
                        self.dave_protocol_version = (msg.get("d") or {}).get("protocol_version", 1)
                        self._init_dave()
                    elif op == "binary":
                        raw = msg.get("data", b"")
                        if raw:
                            if not self.dave_session:
                                self._init_dave()
                            if self.voice_version >= 8 and len(raw) >= 3:
                                self.seq_ack = struct.unpack(">H", raw[:2])[0]
                                b_op = raw[2]
                                offset = 3
                            else:
                                b_op = raw[0] if raw[0] in (25, 26, 27, 28, 29, 30) else None
                                offset = 1
                            if b_op == 25 and self.dave_session:
                                try:
                                    self.dave_session.set_external_sender(raw[offset:])
                                except Exception:
                                    pass
                            elif b_op == 27 and self.dave_session:
                                try:
                                    commit = self.dave_session.process_proposals(raw[offset:], self.connected_users)
                                    if commit and self.ws and not self.ws.closed:
                                        self.ws.send_binary(bytes([28]) + commit)
                                except Exception:
                                    pass
                            elif b_op in (29, 30):
                                t_id = struct.unpack(">H", raw[offset : offset + 2])[0] if len(raw) >= offset + 2 else 0
                                if self.dave_session:
                                    try:
                                        if b_op == 29:
                                            self.dave_session.process_commit(raw[offset + 2 :])
                                        else:
                                            self.dave_session.process_welcome(raw[offset + 2 :], self.connected_users)
                                    except Exception:
                                        if t_id and self.ws and not self.ws.closed:
                                            self.ws.send(json.dumps({"op": 31, "d": {"transition_id": t_id}}))
                                        self._init_dave()
                                if t_id and self.ws and not self.ws.closed:
                                    self.ws.send(json.dumps({"op": 23, "d": {"transition_id": t_id}}))
                                self._update_dave_ratchet()
                    elif op == "close":
                        self.logger.warn(self.label, f"Dong ket noi voice: {msg.get('code')} ({msg.get('reason')})")
                        self.running = False
                        self.closed = True
                        break
                except Exception:
                    pass

        threading.Thread(target=_loop, daemon=True).start()

    def send_speaking(self, speaking: bool = True) -> None:
        if self.ws and not self.ws.closed:
            try:
                mask = (2 if speaking else 0) if self.is_stream else (1 if speaking else 0)
                self.ws.send(json.dumps({"op": 5, "d": {"speaking": mask, "delay": 0, "ssrc": self.ssrc}}))
            except Exception:
                pass

    def start_media_stream(self, video_path: str) -> bool:
        self.stop_media_stream()
        self._media_pump = MediaStreamPump(self, video_path, self.logger)
        return self._media_pump.start()

    def stop_media_stream(self) -> None:
        if self._media_pump:
            self._media_pump.stop()
            self._media_pump = None

    def start_silence_pump(self) -> None:
        if not self.udp_sock or not self.secret_key:
            return

        def _pump() -> None:
            seq = 0
            ts = 0
            cipher = AESGCM(self.secret_key[:32])
            while self.running and self.udp_sock:
                try:
                    if self._media_pump and self._media_pump.running:
                        time.sleep(1.0)
                        continue
                    if "aes256_gcm" in self.encryption_mode:
                        rtp_header = struct.pack(">BBHII", 0x80, 0x78, seq & 0xFFFF, ts & 0xFFFFFFFF, self.ssrc)
                        with self._nonce_lock:
                            self.nonce_counter += 1
                            cnt = self.nonce_counter
                        enc = cipher.encrypt(struct.pack(">I", cnt) + b"\x00" * 8, OPUS_SILENCE, rtp_header)
                        self.udp_sock.sendto(rtp_header + enc + struct.pack(">I", cnt), (self.voice_ip, self.voice_port))
                    seq = (seq + 1) & 0xFFFF
                    ts = (ts + 960) & 0xFFFFFFFF
                    time.sleep(1.0)
                except Exception:
                    break

        threading.Thread(target=_pump, daemon=True).start()

    def close(self) -> None:
        self.running = False
        self.closed = True
        self.stop_media_stream()
        if self.udp_sock:
            try:
                self.udp_sock.close()
            except Exception:
                pass
            self.udp_sock = None
        if self.ws:
            self.ws.close()


class ViewerEngine:
    """Acc phu tu vao kenh thoai, bat tay Voice RTC that va gui Opcode 20 STREAM_WATCH."""

    def __init__(self, token: str, logger: ConsoleLogger) -> None:
        self.token = token.strip()
        self.logger = logger
        self.super_props, self.props_dict = build_super_props()
        self.ws: MiniWebSocket | None = None
        self.voice_conn: VoiceConnection | None = None
        self.running = False
        self.connected = False
        self.voice_connected = False
        self.guild_id = ""
        self.channel_id = ""
        self.stream_key = ""
        self.user_id = _user_id_from_token(self.token)
        self.username = ""
        self.gateway_session_id = ""
        self.voice_session_id = ""
        self.heartbeat_interval = 41.25
        self.sequence: int | None = None
        self._watched_key = ""
        self._stop_event = threading.Event()

    def start(self, guild_id: str, channel_id: str) -> None:
        self.guild_id = guild_id
        self.channel_id = channel_id
        self.running = True
        self._stop_event.clear()
        threading.Thread(target=self._run, daemon=True).start()

    def watch(self, stream_key: str, force: bool = False) -> None:
        self.stream_key = stream_key
        if not self.ws or self.ws.closed or not stream_key or not self.connected:
            return
        if not force and self._watched_key == stream_key:
            return
        try:
            self.ws.send(json.dumps({"op": 20, "d": {"stream_key": stream_key}}))
            self._watched_key = stream_key
            self.logger.ok("acc-phu", f"Da gui Opcode 20 STREAM_WATCH ({self.username or 'alt'})")
        except Exception:
            pass

    def _sleep(self, seconds: float) -> None:
        self._stop_event.wait(timeout=max(0.0, seconds))

    def _close_voice(self) -> None:
        self.voice_connected = False
        if self.voice_conn:
            try:
                self.voice_conn.close()
            except Exception:
                pass
            self.voice_conn = None

    def _send_identify(self) -> None:
        if not self.ws or self.ws.closed:
            return
        self.ws.send(
            json.dumps(
                {
                    "op": 2,
                    "d": {
                        "token": self.token,
                        "capabilities": 16381,
                        "properties": self.props_dict,
                        "presence": {"status": "online", "since": 0, "activities": [], "afk": False},
                    },
                }
            )
        )

    def _join_vc(self) -> None:
        if not self.ws or self.ws.closed or not self.guild_id or not self.channel_id:
            return
        try:
            self.ws.send(
                json.dumps(
                    {
                        "op": 4,
                        "d": {
                            "guild_id": self.guild_id,
                            "channel_id": self.channel_id,
                            "self_mute": True,
                            "self_deaf": True,
                            "self_video": False,
                        },
                    }
                )
            )
        except Exception:
            pass

    def _run(self) -> None:
        # Stagger startup de tranh trung mili-giay voi tai khoan chinh
        self._sleep(random.uniform(2.0, 3.8))
        backoff = 10.0

        while self.running and not self._stop_event.is_set():
            try:
                self.ws = MiniWebSocket(GATEWAY_URL, path="/?v=9&encoding=json")
                self.ws.connect()
                last_hb = time.time()
                backoff = 10.0
                while self.running and not self._stop_event.is_set() and self.ws and not self.ws.closed:
                    now = time.time()
                    if now - last_hb > self.heartbeat_interval:
                        self.ws.send(json.dumps({"op": 1, "d": self.sequence}))
                        last_hb = now
                    msg = self.ws.recv(timeout=1.0)
                    if not msg:
                        continue
                    if msg.get("op") == "close":
                        code = msg.get("code")
                        reason = msg.get("reason", "")
                        self.logger.warn("acc-phu", f"Gateway dong ket noi (ma {code}: {reason})")
                        if code in (4004, 4010, 4011, 4012, 4013, 4014):
                            self.logger.err("acc-phu", f"Dung acc phu do loi xac thuc/quyen (ma {code})")
                            self.running = False
                        break

                    op, s, t, d = msg.get("op"), msg.get("s"), msg.get("t"), msg.get("d") or {}
                    if s is not None:
                        self.sequence = s

                    if op == 10:
                        self.heartbeat_interval = d.get("heartbeat_interval", 41250) / 1000.0
                        last_hb = time.time()
                        self._sleep(random.uniform(0.3, 0.7))
                        if self.gateway_session_id and self.sequence is not None:
                            self.ws.send(
                                json.dumps(
                                    {
                                        "op": 6,
                                        "d": {
                                            "token": self.token,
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
                        self.logger.warn("acc-phu", "Discord yeu cau Reconnect (op 7)")
                        self.ws.close()
                        break
                    elif op == 9:
                        if not d:
                            self.gateway_session_id = ""
                            self.sequence = None
                        self._sleep(random.uniform(2.0, 4.0))
                        self._send_identify()
                    elif op == 0:
                        if t == "READY":
                            self.gateway_session_id = str(d.get("session_id", ""))
                            u = d.get("user") or {}
                            self.user_id = str(u.get("id", self.user_id))
                            self.username = str(u.get("username", "alt"))
                            self.connected = True
                            self._watched_key = ""
                            self.logger.ok("acc-phu", f"Da ket noi ({self.username})")
                            self._sleep(random.uniform(1.0, 2.0))
                            self._join_vc()
                        elif t == "RESUMED":
                            self.connected = True
                            self.logger.ok("acc-phu", f"Khoi phuc phien thanh cong ({self.username or 'alt'})")
                            if not self.voice_connected:
                                self._join_vc()
                        elif t == "VOICE_STATE_UPDATE":
                            vs_uid = str(d.get("user_id") or "")
                            if vs_uid == self.user_id:
                                if d.get("session_id"):
                                    self.voice_session_id = str(d["session_id"])
                                if d.get("channel_id") is None:
                                    self._close_voice()
                                    self._watched_key = ""
                        elif t == "VOICE_SERVER_UPDATE":
                            v_token = d.get("token", "")
                            v_endpoint = d.get("endpoint") or ""
                            v_guild = str(d.get("guild_id") or self.guild_id)
                            if v_token and v_endpoint and self.channel_id:
                                self._close_voice()
                                vc = VoiceConnection(
                                    endpoint=v_endpoint,
                                    server_id=v_guild,
                                    user_id=self.user_id,
                                    session_id=self.voice_session_id or self.gateway_session_id,
                                    token=v_token,
                                    logger=self.logger,
                                    label="acc-phu-vc",
                                    is_stream=False,
                                    channel_id=self.channel_id,
                                )
                                if vc.connect():
                                    vc.start_heartbeat()
                                    vc.send_speaking(False)
                                    vc.start_silence_pump()
                                    self.voice_conn = vc
                                    self.voice_connected = True
                                    self.logger.ok("acc-phu", f"Da bat tay Voice RTC thanh cong ({self.username})")
                                    if self.stream_key:
                                        self._sleep(1.2)
                                        self.watch(self.stream_key, force=True)
                                else:
                                    self.logger.warn("acc-phu", "Bat tay Voice RTC that bai, se thu lai...")
                        elif t == "STREAM_CREATE":
                            key = d.get("stream_key", "")
                            if key and (not self.stream_key or key == self.stream_key):
                                self._sleep(1.0)
                                self.watch(key, force=True)
                        elif t == "STREAM_DELETE":
                            key = d.get("stream_key", "")
                            if key and key == self._watched_key:
                                self._watched_key = ""
            except Exception as exc:
                self.logger.warn("acc-phu", f"Loi ket noi acc phu: {exc}")
            self.connected = False
            self._close_voice()
            self._watched_key = ""
            if not self.running or self._stop_event.is_set():
                break
            self._sleep(backoff)
            backoff = min(60.0, backoff * 1.8)

    def stop(self) -> None:
        self.running = False
        self.connected = False
        self._stop_event.set()
        self._close_voice()
        if self.ws and not self.ws.closed:
            try:
                if self.guild_id:
                    self.ws.send(
                        json.dumps(
                            {
                                "op": 4,
                                "d": {
                                    "guild_id": self.guild_id,
                                    "channel_id": None,
                                    "self_mute": True,
                                    "self_deaf": True,
                                    "self_video": False,
                                },
                            }
                        )
                    )
            except Exception:
                pass
            self.ws.close()


class SiloZoneWorker:
    """Engine duy nhat: 1 ket noi Gateway cho ca AutoBadge Go Live lan Custom Presence (Op 3)."""

    def __init__(self, logger: ConsoleLogger, video_path: str) -> None:
        self.logger = logger
        self.video_path = video_path
        self.super_props, self.props_dict = build_super_props()

        self._lock = threading.RLock()
        self.config: SiloConfig | None = None
        self.active_token = ""
        self.stop_event = threading.Event()
        self.session_alive = False

        self.ws: MiniWebSocket | None = None
        self.voice_conn: VoiceConnection | None = None
        self.stream_conn: VoiceConnection | None = None
        self.viewer_engine: ViewerEngine | None = None

        self.gateway_online = False
        self.gateway_session_id = ""
        self.sequence: int | None = None
        self.heartbeat_interval = 41.25

        self.user_id = ""
        self.user_tag = ""
        self.display_name = ""
        self.avatar_url: str | None = None

        self.guild_id = ""
        self.channel_id = ""
        self.channel_name = ""
        self.voice_session_id = ""
        self.voice_connected = False

        self.stream_key = ""
        self.rtc_server_id = ""
        self.stream_connected = False
        self._rejoining_voice = False
        self._stream_recreate_attempts = 0
        self._presence_started_ms = int(time.time() * 1000)
        self._presence_started_iso = datetime.now(timezone.utc).isoformat()
        self._external_asset_cache: dict[tuple[str, str], str] = {}

        self.channel_members: set[str] = set()
        self.stream_viewer_ids: set[str] = set()
        self.counted_session_seconds = 0.0
        self._pending_delta_seconds = 0.0
        self._last_tick = time.time()
        self.last_error: str | None = None
        self._token_invalid = False

        self._gw_thread: threading.Thread | None = None

    def _resolve_external_image(self, raw_img: str, app_id: str, token: str) -> str:
        val = (raw_img or "").strip()
        if not val:
            return ""
        if val.startswith(("mp:external/", "mp:attachments/")):
            return val
        if not val.startswith(("https://", "http://")):
            return val
        # Ho tro link truc tiep Discord CDN (ke ca GIF) ma khong can application_id
        try:
            parsed = urllib.parse.urlsplit(val)
            host = (parsed.hostname or "").lower()
            if host in ("cdn.discordapp.com", "media.discordapp.net") and parsed.path.startswith("/attachments/"):
                return f"mp:{parsed.path.lstrip('/')}"
        except Exception:
            pass
        if not app_id or not app_id.isdigit() or not token:
            self.logger.warn("presence", "Can dien Application ID de Discord hien thi anh/GIF tu URL ngoai")
            return ""
        cache_key = (app_id, val)
        if cache_key in self._external_asset_cache:
            return self._external_asset_cache[cache_key]
        try:
            req = urllib.request.Request(
                f"https://discord.com/api/v9/applications/{app_id}/external-assets",
                method="POST",
                data=json.dumps({"urls": [val]}).encode("utf-8"),
                headers={
                    "authorization": token,
                    "content-type": "application/json",
                    "user-agent": USER_AGENT,
                    "x-super-properties": self.super_props,
                },
            )
            with urllib.request.urlopen(req, timeout=10) as resp:
                items = json.loads(resp.read().decode("utf-8"))
            if isinstance(items, list) and items and items[0].get("external_asset_path"):
                mp_path = f"mp:{items[0]['external_asset_path']}"
                self._external_asset_cache[cache_key] = mp_path
                return mp_path
        except Exception as exc:
            self.logger.warn("presence", f"Khong the proxy anh/GIF qua external-assets: {exc}")
        return ""

    def build_gateway_presence(self, cfg: SiloConfig | None) -> dict[str, Any]:
        if not cfg:
            return {"status": "online", "since": 0, "activities": [], "afk": False}

        status = cfg.presence_status if cfg.presence_status in ("online", "idle", "dnd", "invisible") else "online"
        if not cfg.presence_enabled:
            return {"status": status, "since": 0, "activities": [], "afk": False}

        activities: list[dict[str, Any]] = []
        atype = int(cfg.presence_type)
        if atype == 4:
            custom_text = (cfg.presence_state or cfg.presence_name or "Silo Zone").strip()[:128]
            activities.append({"name": "Custom Status", "type": 4, "state": custom_text})
        else:
            act: dict[str, Any] = {
                "name": (cfg.presence_name or "Moonys Hub").strip()[:128],
                "type": atype,
                "timestamps": {"start": self._presence_started_ms},
            }
            if cfg.presence_application_id and cfg.presence_application_id.isdigit():
                act["application_id"] = cfg.presence_application_id
            if cfg.presence_details.strip():
                act["details"] = cfg.presence_details.strip()[:128]
            if cfg.presence_state.strip():
                act["state"] = cfg.presence_state.strip()[:128]
            if atype == 1 and cfg.presence_stream_url.strip():
                act["url"] = cfg.presence_stream_url.strip()[:256]

            assets: dict[str, str] = {}
            large_key = self._resolve_external_image(
                cfg.presence_large_image, cfg.presence_application_id, self.active_token
            )
            small_key = self._resolve_external_image(
                cfg.presence_small_image, cfg.presence_application_id, self.active_token
            )
            if large_key:
                assets["large_image"] = large_key
                if cfg.presence_name.strip():
                    assets["large_text"] = cfg.presence_name.strip()[:128]
            if small_key:
                assets["small_image"] = small_key
            if assets:
                act["assets"] = assets

            valid_buttons = [
                b for b in cfg.presence_buttons[:2] if b.get("label") and b.get("url")
            ]
            if valid_buttons:
                act["buttons"] = [b["label"][:32] for b in valid_buttons]
                act["metadata"] = {"button_urls": [b["url"][:512] for b in valid_buttons]}
            activities.append(act)

        return {"status": status, "since": 0, "activities": activities, "afk": status == "idle"}

    def send_presence_update(self) -> None:
        if not self.ws or self.ws.closed or not self.gateway_online:
            return
        presence_payload = self.build_gateway_presence(self.config)
        try:
            self.ws.send(json.dumps({"op": 3, "d": presence_payload}))
            name_log = self.config.presence_name if (self.config and self.config.presence_enabled) else "tat"
            self.logger.ok("presence", f"Da gui Opcode 3 ({presence_payload['status']} · {name_log})")
        except Exception as exc:
            self.logger.warn("presence", f"Khong the gui Opcode 3: {exc}")

    def get_viewer_count(self) -> int:
        members = set(self.channel_members) | set(self.stream_viewer_ids)
        if self.user_id:
            members.discard(str(self.user_id))
        if self.viewer_engine and self.viewer_engine.running and self.viewer_engine.connected:
            if self.viewer_engine.user_id:
                members.add(str(self.viewer_engine.user_id))
            else:
                return max(len(members), 1)
        return len(members)

    def tick_timer(self) -> None:
        now = time.time()
        dt = max(0.0, min(10.0, now - self._last_tick))
        self._last_tick = now
        if self.stream_connected and self.get_viewer_count() > 0:
            with self._lock:
                self.counted_session_seconds += dt
                self._pending_delta_seconds += dt

    def drain_delta_seconds(self) -> float:
        with self._lock:
            delta = self._pending_delta_seconds
            self._pending_delta_seconds = 0.0
            return delta

    def build_status_payload(self, is_online_override: bool | None = None) -> dict[str, Any]:
        cfg = self.config
        online = self.gateway_online if is_online_override is None else is_online_override
        snap = {
            "presence_enabled": cfg.presence_enabled if cfg else True,
            "presence_status": cfg.presence_status if cfg else "online",
            "presence_type": cfg.presence_type if cfg else 0,
            "presence_name": cfg.presence_name if cfg else "Moonys Hub",
            "presence_details": cfg.presence_details if cfg else "",
            "presence_state": cfg.presence_state if cfg else "",
            "presence_large_image": cfg.presence_large_image if cfg else "",
            "presence_small_image": cfg.presence_small_image if cfg else "",
            "presence_application_id": cfg.presence_application_id if cfg else "",
            "presence_stream_url": cfg.presence_stream_url if cfg else "",
            "presence_buttons": cfg.presence_buttons if cfg else [],
            "user_id": self.user_id or None,
            "user_tag": self.user_tag or None,
            "display_name": self.display_name or None,
            "avatar_url": self.avatar_url,
            "channel_id": self.channel_id or (cfg.channel_id if cfg else None),
            "channel_name": self.channel_name or None,
            "started_at": self._presence_started_iso if online else None,
        }
        return {
            "is_online": online,
            "stream_active": bool(online and self.stream_connected),
            "viewers": self.get_viewer_count() if online else 0,
            "counted_session_seconds": int(self.counted_session_seconds),
            "delta_counted_seconds": self.drain_delta_seconds(),
            "alt_viewer_online": bool(
                online and self.viewer_engine and self.viewer_engine.running and self.viewer_engine.connected
            ),
            "current_presence": snap,
            "last_error": self.last_error,
        }

    def apply_config(self, new_cfg: SiloConfig) -> None:
        old_cfg = self.config
        self.config = new_cfg

        token_changed = new_cfg.discord_token != self.active_token
        if token_changed:
            self.logger.info("cau-hinh", "Phat hien token chinh thay doi — dang khoi dong lai phien Gateway...")
            self._stop_gateway_session(leave_vc=True)
            self._token_invalid = False
            self.last_error = None
            self.active_token = new_cfg.discord_token
            if self.active_token:
                self._start_gateway_session()
            else:
                self.last_error = "Chua cau hinh Main Discord Token tren trang /moonys/silo-zone."
                self.logger.warn("xac-thuc", self.last_error)
            return

        if not self.active_token:
            return

        if self._token_invalid:
            return

        if not self.session_alive:
            self._start_gateway_session()
            return

        # Hot-reload Custom Presence (0ms gian doan stream)
        if old_cfg is None or old_cfg.presence_signature() != new_cfg.presence_signature():
            self.send_presence_update()

        # Hot-reload stream target / auto_stream
        target_changed = (
            old_cfg is None
            or old_cfg.channel_id != new_cfg.channel_id
            or old_cfg.auto_stream != new_cfg.auto_stream
        )
        alt_changed = (
            old_cfg is None
            or old_cfg.alt_viewer_enabled != new_cfg.alt_viewer_enabled
            or old_cfg.alt_token != new_cfg.alt_token
        )

        if target_changed:
            self._sync_stream_state()
        elif alt_changed:
            self._sync_viewer_engine()

    def _lookup_channel(self, channel_id: str) -> tuple[bool, str, str]:
        if not channel_id or not channel_id.isdigit():
            return False, "", ""
        code, data = _discord_api_get(
            f"https://discord.com/api/v9/channels/{channel_id}",
            self.active_token,
            self.super_props,
        )
        if code != 200 or not isinstance(data, dict):
            return False, "", ""
        if data.get("type") not in (2, 13):
            return False, "", ""
        gid = str(data.get("guild_id", ""))
        name = str(data.get("name", "voice"))
        return bool(gid), gid, name

    def _sync_viewer_engine(self) -> None:
        cfg = self.config
        should_run = bool(
            cfg
            and cfg.alt_viewer_enabled
            and cfg.alt_token
            and cfg.auto_stream
            and self.guild_id
            and self.channel_id
            and self.session_alive
        )
        if not should_run:
            if self.viewer_engine:
                self.viewer_engine.stop()
                self.viewer_engine = None
            return

        if (
            self.viewer_engine
            and self.viewer_engine.running
            and self.viewer_engine.token == cfg.alt_token
            and self.viewer_engine.guild_id == self.guild_id
            and self.viewer_engine.channel_id == self.channel_id
        ):
            return

        if self.viewer_engine:
            self.viewer_engine.stop()
            self.viewer_engine = None

        self.logger.info("acc-phu", "Dang khoi dong acc phu tu dong xem stream (Opcode 20)...")
        self.viewer_engine = ViewerEngine(cfg.alt_token, self.logger)
        self.viewer_engine.start(self.guild_id, self.channel_id)
        if self.stream_key:
            self.viewer_engine.stream_key = self.stream_key

    def _sync_stream_state(self) -> None:
        cfg = self.config
        if not cfg or not self.ws or self.ws.closed or not self.gateway_online:
            return

        if not cfg.auto_stream or not cfg.channel_id:
            self._leave_stream_and_vc()
            return

        if self.channel_id and self.channel_id != cfg.channel_id:
            self._leave_stream_and_vc()

        ok, gid, cname = self._lookup_channel(cfg.channel_id)
        if not ok:
            self.last_error = f"Khong the truy cap kenh thoai {cfg.channel_id} (sai ID/loai kenh/quyen)."
            self.logger.err("kenh", self.last_error)
            return

        self.guild_id = gid
        self.channel_id = cfg.channel_id
        self.channel_name = cname
        self.last_error = None
        self._sync_viewer_engine()
        self._join_voice_channel()

    def _join_voice_channel(self) -> None:
        if not self.ws or self.ws.closed or not self.guild_id or not self.channel_id:
            return
        try:
            self._rejoining_voice = True
            self.ws.send(
                json.dumps(
                    {
                        "op": 4,
                        "d": {
                            "guild_id": self.guild_id,
                            "channel_id": self.channel_id,
                            "self_mute": False,
                            "self_deaf": False,
                            "self_video": False,
                        },
                    }
                )
            )
            self.logger.ok("voice", f"Dang vao kenh thoai #{self.channel_name} ({self.channel_id})")
        except Exception as exc:
            self.logger.warn("voice", f"Loi gui lenh vao kenh thoai: {exc}")

    def _leave_stream_and_vc(self) -> None:
        if self.ws and not self.ws.closed and self.stream_key:
            try:
                self.ws.send(json.dumps({"op": 19, "d": {"stream_key": self.stream_key}}))
            except Exception:
                pass
        if self.ws and not self.ws.closed and self.guild_id:
            try:
                self.ws.send(
                    json.dumps(
                        {
                            "op": 4,
                            "d": {
                                "guild_id": self.guild_id,
                                "channel_id": None,
                                "self_mute": False,
                                "self_deaf": False,
                                "self_video": False,
                            },
                        }
                    )
                )
            except Exception:
                pass
        if self.viewer_engine:
            self.viewer_engine.stop()
            self.viewer_engine = None
        if self.stream_conn:
            self.stream_conn.close()
            self.stream_conn = None
        if self.voice_conn:
            self.voice_conn.close()
            self.voice_conn = None
        self.stream_key = ""
        self.stream_connected = False
        self.voice_connected = False
        self.channel_members.clear()
        self.stream_viewer_ids.clear()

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
            self._leave_stream_and_vc()
        else:
            if self.viewer_engine:
                self.viewer_engine.stop()
                self.viewer_engine = None
            if self.stream_conn:
                self.stream_conn.close()
                self.stream_conn = None
            if self.voice_conn:
                self.voice_conn.close()
                self.voice_conn = None
        if self.ws:
            self.ws.close()
            self.ws = None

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
                        "presence": self.build_gateway_presence(self.config),
                    },
                }
            )
        )

    def _gateway_loop(self) -> None:
        backoff = 5
        last_hb = time.time()
        last_watchdog = time.time()

        while self.session_alive and not self.stop_event.is_set():
            try:
                if not self.ws or self.ws.closed:
                    self.gateway_online = False
                    self.stream_connected = False
                    self.voice_connected = False
                    self.logger.info("gateway", "Dang ket noi wss://gateway.discord.gg/?v=9...")
                    ws = MiniWebSocket(GATEWAY_URL, path="/?v=9&encoding=json")
                    ws.connect()
                    self.ws = ws
                    last_hb = time.time()
                    backoff = 5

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
                        self.last_error = "Main Discord Token khong hop le (Gateway close 4004)."
                        self.logger.err("xac-thuc", self.last_error)
                        self.session_alive = False
                        break
                    self.logger.warn("gateway", f"Mat ket noi Gateway ({code}: {reason}) — ket noi lai sau {backoff}s")
                    self._sleep_interruptible(backoff)
                    backoff = min(60, backoff * 2)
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
                    self.logger.warn("gateway", "Discord yeu cau Reconnect (op 7)")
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
                        self.logger.ok("gateway", "Khoi phuc phien thanh cong (RESUMED)")
                        self.send_presence_update()
                        if self.config and self.config.auto_stream and self.config.channel_id:
                            self._sync_stream_state()
                    else:
                        self._handle_dispatch(t, d)
            except Exception as exc:
                self.gateway_online = False
                if not self.session_alive or self.stop_event.is_set():
                    break
                self.logger.warn(
                    "gateway",
                    f"Loi mang ({redact_secret(str(exc), (self.active_token,))}) — thu lai sau {backoff}s",
                )
                if self.ws:
                    self.ws.close()
                    self.ws = None
                self._sleep_interruptible(backoff)
                backoff = min(60, backoff * 2)

    def _sleep_interruptible(self, seconds: float) -> None:
        deadline = time.time() + seconds
        while time.time() < deadline and self.session_alive and not self.stop_event.is_set():
            time.sleep(0.25)

    def _watchdog_check(self) -> None:
        if not self.gateway_online or not self.config:
            return
        if self.voice_conn and (self.voice_conn.closed or not self.voice_conn.running):
            self.voice_connected = False
        if self.stream_conn and (self.stream_conn.closed or not self.stream_conn.running):
            self.stream_connected = False

        if self.stream_connected and self.stream_key and self.ws and not self.ws.closed:
            try:
                self.ws.send(json.dumps({"op": 22, "d": {"stream_key": self.stream_key, "paused": False}}))
            except Exception:
                pass
            if self.viewer_engine:
                self.viewer_engine.watch(self.stream_key)
            v = self.get_viewer_count()
            state_txt = f"DANG LIVE ({v} nguoi xem)" if v > 0 else "TAM DUNG (0 nguoi xem)"
            self.logger.live("stream", f"{state_txt} · da tinh {_format_timer(self.counted_session_seconds)}")
        elif self.config.auto_stream and self.config.channel_id and not self.voice_connected:
            self.logger.warn("watchdog", "Phat hien mat ket noi Voice — dang tu dong vao lai...")
            self._sync_stream_state()

    def _handle_dispatch(self, event_type: str | None, d: dict[str, Any]) -> None:
        if event_type == "READY":
            self.gateway_session_id = str(d.get("session_id", ""))
            u = d.get("user") or {}
            self.user_id = str(u.get("id", self.user_id))
            username = str(u.get("username", ""))
            global_name = u.get("global_name") or username
            self.user_tag = f"@{username}" if username else ""
            self.display_name = str(global_name or username)
            self.avatar_url = _discord_avatar_url(self.user_id, u.get("avatar"))
            self.gateway_online = True
            self._presence_started_ms = int(time.time() * 1000)
            self._presence_started_iso = datetime.now(timezone.utc).isoformat()
            self.last_error = None
            self.logger.ok("xac-thuc", f"Gateway READY: {self.display_name} ({self.user_tag})")
            self.send_presence_update()
            if self.config and self.config.auto_stream and self.config.channel_id:
                self._sync_stream_state()

        elif event_type == "READY_SUPPLEMENTAL":
            if self.channel_id:
                for g in d.get("guilds", []):
                    for vs in g.get("voice_states", []):
                        vs_cid = str(vs.get("channel_id") or "")
                        vs_uid = str(vs.get("user_id") or "")
                        if vs_cid == self.channel_id and vs_uid and vs_uid != self.user_id:
                            self.channel_members.add(vs_uid)

        elif event_type == "VOICE_STATE_UPDATE":
            vs_uid = str(d.get("user_id") or "")
            vs_cid = d.get("channel_id")
            if vs_uid == self.user_id:
                if d.get("session_id"):
                    self.voice_session_id = str(d["session_id"])
                if vs_cid and str(vs_cid) == self.channel_id:
                    self._rejoining_voice = False
            elif self.channel_id:
                if vs_cid and str(vs_cid) == self.channel_id:
                    self.channel_members.add(vs_uid)
                else:
                    self.channel_members.discard(vs_uid)

        elif event_type == "VOICE_SERVER_UPDATE":
            self._rejoining_voice = False
            token = d.get("token", "")
            endpoint = d.get("endpoint") or ""
            v_guild = str(d.get("guild_id") or self.guild_id)
            if not endpoint or not token or not self.channel_id:
                return
            if self.voice_conn:
                self.voice_conn.close()
            self.voice_conn = VoiceConnection(
                endpoint=endpoint,
                server_id=v_guild,
                user_id=self.user_id,
                session_id=self.voice_session_id or self.gateway_session_id,
                token=token,
                logger=self.logger,
                label="voice",
                is_stream=False,
                channel_id=self.channel_id,
            )
            if self.voice_conn.connect():
                self.voice_conn.start_heartbeat()
                self.voice_conn.send_speaking(False)
                self.voice_conn.start_silence_pump()
                self.voice_connected = True
                time.sleep(0.5)
                if self.ws and not self.ws.closed:
                    self.ws.send(
                        json.dumps(
                            {
                                "op": 18,
                                "d": {
                                    "type": "guild",
                                    "guild_id": self.guild_id,
                                    "channel_id": self.channel_id,
                                    "preferred_region": None,
                                },
                            }
                        )
                    )
                    self.logger.info("stream", "Da gui Opcode 18 STREAM_CREATE")

        elif event_type == "STREAM_CREATE":
            self.stream_key = str(d.get("stream_key", ""))
            self.rtc_server_id = str(d.get("rtc_server_id", ""))
            self.stream_connected = True
            self._stream_recreate_attempts = 0
            viewer_ids = d.get("viewer_ids")
            if viewer_ids is not None:
                self.stream_viewer_ids = {str(u) for u in viewer_ids if str(u) != self.user_id}
            if self.ws and not self.ws.closed and self.stream_key:
                self.ws.send(json.dumps({"op": 22, "d": {"stream_key": self.stream_key, "paused": False}}))
            if self.viewer_engine and self.stream_key:
                self.viewer_engine.watch(self.stream_key)
            self.logger.live("stream", f"Go Live da bat! key={self.stream_key}")

        elif event_type == "STREAM_UPDATE":
            viewer_ids = d.get("viewer_ids")
            if viewer_ids is not None:
                self.stream_viewer_ids = {str(u) for u in viewer_ids if str(u) != self.user_id}

        elif event_type == "STREAM_SERVER_UPDATE":
            token = d.get("token", "")
            endpoint = d.get("endpoint") or ""
            s_key = str(d.get("stream_key") or self.stream_key)
            if not endpoint or not token:
                return
            if self.stream_conn:
                self.stream_conn.close()
            target_server = self.rtc_server_id or str(d.get("rtc_server_id") or d.get("guild_id") or self.guild_id)
            self.stream_conn = VoiceConnection(
                endpoint=endpoint,
                server_id=target_server,
                user_id=self.user_id,
                session_id=self.voice_session_id or self.gateway_session_id,
                token=token,
                logger=self.logger,
                label="stream-rtc",
                is_stream=True,
                stream_key=s_key,
                channel_id=self.channel_id,
            )

            def _connect_rtc() -> None:
                sc = self.stream_conn
                if not sc or not sc.connect():
                    return
                sc.start_heartbeat()
                if sc.ws and not sc.ws.closed:
                    sc.ws.send(
                        json.dumps(
                            {
                                "op": 12,
                                "d": {
                                    "audio_ssrc": sc.ssrc,
                                    "video_ssrc": sc.video_ssrc,
                                    "rtx_ssrc": sc.rtx_ssrc,
                                    "streams": [
                                        {
                                            "type": "video",
                                            "rid": "100",
                                            "ssrc": sc.video_ssrc,
                                            "rtx_ssrc": sc.rtx_ssrc,
                                            "active": True,
                                            "quality": 100,
                                            "max_bitrate": 2500000,
                                            "max_framerate": _env_int("STREAM_FPS", 24, 10, 60),
                                            "max_resolution": {
                                                "type": "fixed",
                                                "width": _env_int("STREAM_WIDTH", 848, 320, 1920),
                                                "height": _env_int("STREAM_HEIGHT", 480, 240, 1080),
                                            },
                                        }
                                    ],
                                },
                            }
                        )
                    )
                    sc.send_speaking(True)
                if not sc.start_media_stream(self.video_path):
                    sc.start_silence_pump()

            threading.Thread(target=_connect_rtc, daemon=True).start()

        elif event_type == "STREAM_DELETE":
            self.stream_connected = False
            if self.stream_conn:
                self.stream_conn.close()
                self.stream_conn = None
            if (
                self.session_alive
                and self.config
                and self.config.auto_stream
                and self.voice_connected
                and not self.stop_event.is_set()
            ):
                self._stream_recreate_attempts += 1
                delay = min(30, 3 * self._stream_recreate_attempts)
                self.logger.warn("stream", f"Stream bi dong — tao lai Go Live sau {delay}s...")

                def _recreate() -> None:
                    self._sleep_interruptible(delay)
                    if self.session_alive and self.ws and not self.ws.closed and self.voice_connected:
                        try:
                            self.ws.send(
                                json.dumps(
                                    {
                                        "op": 18,
                                        "d": {
                                            "type": "guild",
                                            "guild_id": self.guild_id,
                                            "channel_id": self.channel_id,
                                            "preferred_region": None,
                                        },
                                    }
                                )
                            )
                        except Exception:
                            pass

                threading.Thread(target=_recreate, daemon=True).start()

    def shutdown(self) -> None:
        self.stop_event.set()
        self._stop_gateway_session(leave_vc=True)
