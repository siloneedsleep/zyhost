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
from presence_engine import AutoPresenceEngine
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
CLIENT_BUILD_NUMBER = 382405
NATIVE_BUILD_NUMBER = 88414
OS_VERSION = "10"
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36"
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
        "browser": "Chrome",
        "device": "",
        "system_locale": "vi",
        "has_client_mods": False,
        "browser_user_agent": USER_AGENT,
        "browser_version": "134.0.0.0",
        "os_version": OS_VERSION,
        "referrer": "",
        "referring_domain": "",
        "referrer_current": "",
        "referring_domain_current": "",
        "release_channel": "stable",
        "client_build_number": CLIENT_BUILD_NUMBER,
        "client_event_source": None,
    }


def build_super_props() -> tuple[str, dict[str, Any]]:
    """Mac dinh thiet bi dang nhap token la PC (Chrome tren Windows) de tranh Discord da session."""
    props = _local_props()
    props["client_launch_id"] = str(uuid.uuid4())
    props["launch_signature"] = str(uuid.uuid4())
    props["client_heartbeat_session_id"] = str(uuid.uuid4())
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
        is_viewer: bool = False,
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
        self.is_viewer = is_viewer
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
            "max_dave_protocol_version": 1 if HAS_DAVE else 0,
        }
        if self.voice_version >= 9 and self.channel_id:
            identify_d["channel_id"] = self.channel_id
        if self.is_stream:
            if self.stream_key:
                identify_d["stream_key"] = self.stream_key
            identify_d["video"] = True
            if not self.is_viewer:
                identify_d["streams"] = [{"type": "screen", "rid": "100", "quality": 100}]
        try:
            if self.closed or not self.ws or self.ws.closed:
                return False
            self.ws.send(json.dumps({"op": 0, "d": identify_d}))
        except Exception as exc:
            if not self.closed:
                self.logger.warn(self.label, f"Loi gui Identify voice WS: {exc}")
            return False

        msg = self._recv_op(2, timeout=10)
        if not msg:
            if not self.closed:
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

        try:
            if self.closed or not self.ws or self.ws.closed:
                return False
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
        except Exception as exc:
            if not self.closed:
                self.logger.warn(self.label, f"Loi gui Select Protocol voice WS: {exc}")
            return False

        msg = self._recv_op(4, timeout=10)
        if not msg:
            return False
        sd = msg.get("d", {})
        self.secret_key = bytes(sd.get("secret_key", []))
        self.encryption_mode = sd.get("mode", self.encryption_mode)
        self.dave_protocol_version = sd.get("dave_protocol_version", 0)
        self.logger.ok(
            self.label,
            f"San sang v{self.voice_version} (mode={self.encryption_mode}, dave={self.dave_protocol_version})",
        )
        if "aes256_gcm" not in self.encryption_mode:
            self.logger.warn(
                self.label,
                f"Mode ma hoa {self.encryption_mode} khong phai aes256_gcm — goi RTP media co the bi Discord bo qua!",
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
            last_udp_ka = time.time()
            while self.running and self.ws and not self.ws.closed:
                now = time.time()
                if now - last_hb >= self.heartbeat_interval:
                    self._send_heartbeat()
                    last_hb = now
                if self.is_viewer and self.udp_sock and self.voice_ip and self.voice_port and (now - last_udp_ka >= 15.0):
                    try:
                        # Giu NAT pinhole UDP cho Stream RTC viewer
                        self.udp_sock.sendto(b"\x00\x00\x00\x00", (self.voice_ip, self.voice_port))
                    except Exception:
                        pass
                    last_udp_ka = now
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


class SiloZoneWorker:
    """Engine duy nhat: 1 ket noi Gateway cho ca AutoBadge Go Live lan Custom Presence (Op 3)."""

    def __init__(
        self,
        logger: ConsoleLogger,
        video_path: str,
        account_uid: str = "",
        is_sub_account: bool = False,
        shared_channel_cache: dict[str, tuple[str, str]] | None = None,
    ) -> None:
        self.logger = logger
        self.video_path = video_path
        self.account_uid = str(account_uid or "").strip()
        self.is_sub_account = is_sub_account
        self._shared_channel_cache = shared_channel_cache
        self.super_props, self.props_dict = build_super_props()

        raw_sync_url = os.getenv("MOONYS_SYNC_URL", "").strip()
        self._sync_secret = os.getenv("SILO_SYNC_SECRET", "").strip()
        self._vercel_proxy_url = ""
        if raw_sync_url and self._sync_secret:
            if raw_sync_url.rstrip("/").endswith("/sync"):
                self._vercel_proxy_url = raw_sync_url.rstrip("/")[:-5] + "/science"
            else:
                self._vercel_proxy_url = raw_sync_url.rstrip("/") + "/science"

        self._lock = threading.RLock()
        self.config: SiloConfig | None = None
        self.active_token = ""
        self.stop_event = threading.Event()
        self.session_alive = False

        self.ws: MiniWebSocket | None = None
        self.voice_conn: VoiceConnection | None = None
        self.stream_conn: VoiceConnection | None = None
        self.watch_conn: VoiceConnection | None = None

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
        self.voice_joined_at: str | None = None

        self.stream_key = ""
        self.rtc_server_id = ""
        self.stream_connected = False
        self.watched_stream_key = ""
        self._watch_rtc_server_id = ""
        self.watching_stream = False
        self._last_op20_attempt_at = 0.0
        self._stream_created_at = 0.0
        self._stream_connecting_at = 0.0
        self._stream_rtc_endpoint = ""
        self._stream_rtc_token = ""
        self._rejoining_voice = False
        self._voice_join_attempts = 0
        self._voice_next_retry_at = 0.0
        self._stream_op18_attempts = 0
        self._stream_op18_next_retry_at = 0.0
        self._stream_recreate_attempts = 0
        self._presence_started_ms = int(time.time() * 1000)
        self._presence_started_iso = datetime.now(timezone.utc).isoformat()
        self._external_asset_cache: dict[tuple[str, str], str] = {}
        self.presence_engine = AutoPresenceEngine()
        self._active_rich_slot: dict[str, Any] | None = None
        self._active_status_slot: dict[str, Any] | None = None
        self._active_online_status: str = "online"

        # Cache toan bo voice_states theo guild_id -> {user_id: channel_id}
        self.guild_voice_states: dict[str, dict[str, str]] = {}
        self.guild_voice_streaming: dict[str, dict[str, bool]] = {}
        self.guild_names: dict[str, str] = {}
        # Cache channel_id -> (guild_id, channel_name) tu Gateway READY/GUILD_CREATE (tranh REST 429)
        self.channel_cache: dict[str, tuple[str, str]] = {}
        self.analytics_token = ""
        self.on_analytics_token: Any = None
        self.on_stream_key_change: Any = None
        self.channel_members: set[str] = set()
        self.channel_streamers: set[str] = set()
        self.stream_viewer_ids: set[str] = set()
        self.counted_session_seconds = 0.0
        self._pending_delta_seconds = 0.0
        self._last_tick = time.time()
        self.last_error: str | None = None
        self._token_invalid = False
        self.profile_badges: list[dict[str, str]] = []
        self._badges_last_attempt = 0.0
        self._badges_backoff_until = 0.0
        self._badges_fetching = False

        self._gw_thread: threading.Thread | None = None

    def _notify_stream_key(self, key: str) -> None:
        if callable(self.on_stream_key_change):
            try:
                self.on_stream_key_change(key)
            except Exception:
                pass

    def _call_vercel_proxy(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]] | None:
        if not self._vercel_proxy_url or not self._sync_secret:
            return None
        req_payload = dict(payload)
        if self.account_uid and "user_id" not in req_payload:
            req_payload["user_id"] = self.account_uid
        body = json.dumps(req_payload).encode("utf-8")
        target_url = self._vercel_proxy_url
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {self._sync_secret}",
            "User-Agent": "SiloZone-zyhost/1.0",
        }
        for _ in range(4):
            req = urllib.request.Request(target_url, data=body, method="POST", headers=headers)
            try:
                with urllib.request.urlopen(req, timeout=18) as resp:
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
                            self._vercel_proxy_url = next_url
                        target_url = next_url
                        continue
                return None
            except Exception:
                return None
        return None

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
        if self._vercel_proxy_url and self._sync_secret:
            proxy_res = self._call_vercel_proxy(
                {
                    "action": "external_assets",
                    "application_id": app_id,
                    "image_url": val,
                    "user_agent": USER_AGENT,
                    "super_properties": self.super_props,
                }
            )
            if proxy_res is not None:
                p_code, p_data = proxy_res
                ext_path = str(p_data.get("external_asset_path") or "").strip()
                if p_code == 200 and ext_path:
                    mp_path = f"mp:{ext_path}"
                    self._external_asset_cache[cache_key] = mp_path
                    return mp_path
                self.logger.warn("presence", f"Proxy Vercel external-assets tra HTTP {p_code}")
                return ""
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

    def _effective_presence_start_ms(self, cfg: SiloConfig | None) -> int | None:
        offset = int(cfg.presence_start_offset_seconds) if cfg else 0
        if offset < 0:
            return None
        return max(1000, self._presence_started_ms - offset * 1000)

    def build_gateway_presence(self, cfg: SiloConfig | None) -> dict[str, Any]:
        if self.is_sub_account:
            return {"status": "online", "since": 0, "activities": [], "afk": False}
        if not cfg:
            return {"status": "online", "since": 0, "activities": [], "afk": False}

        # Uu tien AutoPresence Engine (2-track Rich Presence + Custom Status, 5 che do)
        if isinstance(cfg.presence_engine, dict):
            _, rich_slot, status_slot, online_status = self.presence_engine.evaluate()
            self._active_rich_slot = rich_slot
            self._active_status_slot = status_slot
            self._active_online_status = online_status
            return self.presence_engine.build_gateway_payload(
                rich_slot=rich_slot,
                status_slot=status_slot,
                online_status=online_status,
                resolve_image=lambda raw, app_id: self._resolve_external_image(
                    raw, app_id, self.active_token
                ),
                fallback_app_id=cfg.presence_application_id,
            )

        status = cfg.presence_status if cfg.presence_status in ("online", "idle", "dnd", "invisible") else "online"
        if not cfg.presence_enabled:
            return {"status": status, "since": 0, "activities": [], "afk": False}

        activities: list[dict[str, Any]] = []
        atype = int(cfg.presence_type)
        if atype == 4:
            default_brand = "Silo Zone" if self.account_uid == "914831312295165982" else "Playground"
            custom_text = (cfg.presence_state or cfg.presence_name or default_brand).strip()[:128]
            activities.append({"name": "Custom Status", "type": 4, "state": custom_text})
        else:
            act: dict[str, Any] = {
                "name": (cfg.presence_name or "Moonys Hub").strip()[:128],
                "type": atype,
            }
            start_ms = self._effective_presence_start_ms(cfg)
            if start_ms is not None:
                act["timestamps"] = {"start": start_ms}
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
            if self._active_rich_slot:
                name_log = str(
                    self._active_rich_slot.get("config_name")
                    or self._active_rich_slot.get("name")
                    or "RPC"
                )
            elif self._active_status_slot:
                name_log = str(
                    self._active_status_slot.get("text")
                    or self._active_status_slot.get("config_name")
                    or "Status"
                )
            else:
                name_log = self.config.presence_name if (self.config and self.config.presence_enabled) else "tat"
            self.logger.ok("presence", f"Da gui Opcode 3 ({presence_payload['status']} · {name_log})")
        except Exception as exc:
            self.logger.warn("presence", f"Khong the gui Opcode 3: {exc}")

    def _tick_presence(self) -> None:
        cfg = self.config
        if not cfg or not isinstance(cfg.presence_engine, dict):
            return
        if not self.ws or self.ws.closed or not self.gateway_online:
            return
        changed, rich_slot, status_slot, online_status = self.presence_engine.evaluate()
        if not changed:
            return
        self._active_rich_slot = rich_slot
        self._active_status_slot = status_slot
        self._active_online_status = online_status
        payload = self.presence_engine.build_gateway_payload(
            rich_slot=rich_slot,
            status_slot=status_slot,
            online_status=online_status,
            resolve_image=lambda raw, app_id: self._resolve_external_image(
                raw, app_id, self.active_token
            ),
            fallback_app_id=cfg.presence_application_id,
        )
        try:
            self.ws.send(json.dumps({"op": 3, "d": payload}))
            label = (
                str(rich_slot.get("config_name") or rich_slot.get("name"))
                if rich_slot
                else (str(status_slot.get("config_name")) if status_slot else "tat")
            )
            self.logger.ok("presence", f"AutoPresence chuyen -> {online_status} · {label}")
        except Exception as exc:
            self.logger.warn("presence", f"Khong the gui Opcode 3 AutoPresence: {exc}")

    def _refresh_channel_members_from_cache(self) -> None:
        if not self.guild_id or not self.channel_id:
            return
        gmap = self.guild_voice_states.get(self.guild_id, {})
        smap = self.guild_voice_streaming.get(self.guild_id, {})
        found = {
            uid
            for uid, cid in gmap.items()
            if cid == self.channel_id and uid and uid != self.user_id
        }
        streamers = {
            uid
            for uid in found
            if smap.get(uid)
        }
        self.channel_members = found
        self.channel_streamers = streamers

    def _ingest_guild_voice_states(self, guilds: list[dict[str, Any]]) -> None:
        for g in guilds:
            if not isinstance(g, dict):
                continue
            gid = str(g.get("id") or "")
            if not gid:
                continue
            gname = str(g.get("name") or (g.get("properties") or {}).get("name") or "").strip()
            if gname:
                self.guild_names[gid] = gname
            # Cache kenh thoai / san khau tu Gateway (khong can goi REST /channels -> tranh 429)
            channels = g.get("channels")
            if isinstance(channels, list):
                for ch in channels:
                    if not isinstance(ch, dict):
                        continue
                    cid_str = str(ch.get("id") or "")
                    ctype = ch.get("type")
                    if cid_str and ctype in (2, 13):
                        self.channel_cache[cid_str] = (gid, str(ch.get("name") or "voice"))
            vstates = g.get("voice_states")
            if not isinstance(vstates, list):
                continue
            gmap = self.guild_voice_states.setdefault(gid, {})
            smap = self.guild_voice_streaming.setdefault(gid, {})
            for vs in vstates:
                if not isinstance(vs, dict):
                    continue
                uid = str(vs.get("user_id") or "")
                cid = str(vs.get("channel_id") or "")
                if not uid:
                    continue
                if cid:
                    gmap[uid] = cid
                    smap[uid] = bool(vs.get("self_stream"))
                else:
                    gmap.pop(uid, None)
                    smap.pop(uid, None)
        self._refresh_channel_members_from_cache()

    def get_viewer_count(self) -> int:
        members = set(self.channel_members) | set(self.stream_viewer_ids)
        if self.voice_conn and self.voice_conn.running and not self.voice_conn.closed:
            members.update(str(u) for u in self.voice_conn.connected_users if u)
        if self.stream_conn and self.stream_conn.running and not self.stream_conn.closed:
            members.update(str(u) for u in self.stream_conn.connected_users if u)
        if self.user_id:
            members.discard(str(self.user_id))
        return len(members)

    def tick_timer(self) -> None:
        now = time.time()
        dt = max(0.0, min(10.0, now - self._last_tick))
        self._last_tick = now
        if self.stream_connected and self.get_viewer_count() > 0:
            with self._lock:
                self.counted_session_seconds += dt
                self._pending_delta_seconds += dt
        self._tick_presence()

    def drain_delta_seconds(self) -> float:
        with self._lock:
            delta = self._pending_delta_seconds
            self._pending_delta_seconds = 0.0
            return delta

    def build_status_payload(self, is_online_override: bool | None = None) -> dict[str, Any]:
        cfg = self.config
        online = self.gateway_online if is_online_override is None else is_online_override
        eng = cfg.presence_engine if (cfg and isinstance(cfg.presence_engine, dict)) else None
        rich = self._active_rich_slot if eng else None
        st_slot = self._active_status_slot if eng else None

        if eng and rich and online:
            ts_mode = str(rich.get("timestamp_mode") or "elapsed")
            eff_started_iso = (
                datetime.fromtimestamp(
                    self.presence_engine.active_rich_started_ms / 1000.0, tz=timezone.utc
                ).isoformat()
                if ts_mode != "none"
                else None
            )
            eff_end_iso = (
                datetime.fromtimestamp(
                    self.presence_engine.active_rich_end_ms / 1000.0, tz=timezone.utc
                ).isoformat()
                if ts_mode == "countdown" and self.presence_engine.active_rich_end_ms
                else None
            )
        else:
            eff_start_ms = self._effective_presence_start_ms(cfg) if online else None
            eff_started_iso = (
                datetime.fromtimestamp(eff_start_ms / 1000.0, tz=timezone.utc).isoformat()
                if eff_start_ms is not None
                else None
            )
            eff_end_iso = None

        snap = {
            "presence_enabled": bool(rich) if eng else (cfg.presence_enabled if cfg else True),
            "presence_status": self._active_online_status if eng else (cfg.presence_status if cfg else "online"),
            "presence_type": int(rich.get("activity_type") or 0) if rich else (cfg.presence_type if cfg else 0),
            "presence_name": str(rich.get("name") or "Moonys Hub") if rich else (cfg.presence_name if cfg else "Moonys Hub"),
            "presence_details": str(rich.get("details") or "") if rich else (cfg.presence_details if cfg else ""),
            "presence_state": str(rich.get("state") or "") if rich else (cfg.presence_state if cfg else ""),
            "presence_large_image": str(rich.get("large_image") or "") if rich else (cfg.presence_large_image if cfg else ""),
            "presence_small_image": str(rich.get("small_image") or "") if rich else (cfg.presence_small_image if cfg else ""),
            "presence_application_id": str(rich.get("application_id") or "") if rich else (cfg.presence_application_id if cfg else ""),
            "presence_stream_url": str(rich.get("stream_url") or "") if rich else (cfg.presence_stream_url if cfg else ""),
            "presence_start_offset_seconds": cfg.presence_start_offset_seconds if cfg else 0,
            "presence_buttons": (rich.get("buttons") if isinstance(rich.get("buttons"), list) else []) if rich else (cfg.presence_buttons if cfg else []),
            "active_rich_mode": str(eng.get("rich_mode") or "off") if eng else None,
            "active_rich_slot_name": str(rich.get("config_name") or "") if rich else None,
            "active_status_text": str(st_slot.get("text") or "") if st_slot else None,
            "active_status_emoji": str(st_slot.get("emoji") or "") if st_slot else None,
            "large_text": str(rich.get("large_text") or "") if rich else None,
            "small_text": str(rich.get("small_text") or "") if rich else None,
            "party_size": int(rich.get("party_size") or 0) if rich else None,
            "party_max": int(rich.get("party_max") or 0) if rich else None,
            "platform": str(rich.get("platform") or "") if rich else None,
            "user_id": self.user_id or None,
            "user_tag": self.user_tag or None,
            "display_name": self.display_name or None,
            "avatar_url": self.avatar_url,
            "channel_id": self.channel_id or (cfg.channel_id if cfg else None),
            "channel_name": self.channel_name or None,
            "started_at": eff_started_iso,
            "end_at": eff_end_iso,
        }
        avail_channels: list[dict[str, str]] = []
        for cid_k, (gid_k, cname_k) in list(self.channel_cache.items())[:200]:
            avail_channels.append(
                {
                    "guild_id": gid_k,
                    "guild_name": self.guild_names.get(gid_k, f"Server {gid_k[-4:]}"),
                    "channel_id": cid_k,
                    "channel_name": cname_k,
                }
            )
        return {
            "is_online": online,
            "voice_connected": bool(online and self.voice_connected),
            "voice_joined_at": self.voice_joined_at if (online and self.voice_connected) else None,
            "voice_guild_name": self.guild_names.get(self.guild_id) if self.guild_id else None,
            "watching_stream": bool(online and self.watching_stream),
            "watching_stream_key": self.watched_stream_key if (online and self.watching_stream) else None,
            "available_voice_channels": avail_channels,
            "stream_active": bool(online and self.stream_connected),
            "viewers": self.get_viewer_count() if online else 0,
            "counted_session_seconds": int(self.counted_session_seconds),
            "delta_counted_seconds": self.drain_delta_seconds(),
            "alt_viewer_online": False,
            "current_presence": snap,
            "profile_badges": self.profile_badges,
            "last_error": self.last_error,
        }

    def apply_config(self, new_cfg: SiloConfig) -> None:
        old_cfg = self.config
        self.config = new_cfg
        if old_cfg is None or old_cfg.presence_signature() != new_cfg.presence_signature():
            self.presence_engine.configure(new_cfg.presence_engine)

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
                zone_path = "/moonys/silo-zone" if self.account_uid == "914831312295165982" else "/moonys/playground"
                self.last_error = f"Chua cau hinh Main Discord Token tren trang {zone_path}."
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
            if old_cfg is not None and old_cfg.presence_start_offset_seconds != new_cfg.presence_start_offset_seconds:
                self._presence_started_ms = int(time.time() * 1000)
                self._presence_started_iso = datetime.now(timezone.utc).isoformat()
            self.send_presence_update()

        # Hot-reload Voice Camping / Go Live / Mute / Deafen / Camera / Auto Watch
        should_be_in_vc = bool(new_cfg.channel_id and (new_cfg.voice_camping_enabled or new_cfg.auto_stream))
        was_in_vc_cfg = bool(old_cfg and old_cfg.channel_id and (old_cfg.voice_camping_enabled or old_cfg.auto_stream))
        channel_changed = old_cfg is None or old_cfg.channel_id != new_cfg.channel_id

        if not should_be_in_vc:
            if self.voice_connected or self.stream_connected or self.channel_id:
                self._leave_stream_and_vc()
        elif channel_changed or not was_in_vc_cfg or not self.voice_connected:
            self._voice_join_attempts = 0
            self._voice_next_retry_at = 0.0
            self._stream_op18_attempts = 0
            self._stream_op18_next_retry_at = 0.0
            self._sync_stream_state()
        else:
            # Dang o dung kenh thoai -> hot-reload khong roi phong
            voice_flags_changed = old_cfg is not None and (
                old_cfg.voice_self_mute != new_cfg.voice_self_mute
                or old_cfg.voice_self_deaf != new_cfg.voice_self_deaf
                or old_cfg.voice_self_video != new_cfg.voice_self_video
            )
            if voice_flags_changed:
                self._send_voice_state_flags()

            if old_cfg is not None and old_cfg.auto_stream != new_cfg.auto_stream:
                if new_cfg.auto_stream:
                    self._stream_op18_attempts = 0
                    self._stream_op18_next_retry_at = 0.0
                    self._start_go_live()
                else:
                    self._stop_go_live_only()

            if old_cfg is None or old_cfg.auto_watch_stream != new_cfg.auto_watch_stream:
                if new_cfg.auto_watch_stream:
                    self._ensure_auto_watch(force=True)
                else:
                    self._stop_auto_watch(send_op19=True)

    def _lookup_channel(self, channel_id: str) -> tuple[bool, str, str]:
        if not channel_id or not channel_id.isdigit():
            return False, "", ""
        cached = self.channel_cache.get(channel_id)
        if cached:
            return True, cached[0], cached[1]
        if self._shared_channel_cache is not None:
            shared = self._shared_channel_cache.get(channel_id)
            if shared:
                self.channel_cache[channel_id] = shared
                return True, shared[0], shared[1]
        # Tuyet doi KHONG goi REST API bang token acc phu tu IP VPS de tranh Discord khoa/reset token!
        if self.is_sub_account:
            return False, "", ""
        if self._vercel_proxy_url and self._sync_secret:
            proxy_res = self._call_vercel_proxy(
                {
                    "action": "channel_info",
                    "channel_id": channel_id,
                    "user_agent": USER_AGENT,
                    "super_properties": self.super_props,
                }
            )
            if proxy_res is not None:
                p_code, p_data = proxy_res
                if p_code == 200 and p_data.get("type") in (2, 13):
                    gid = str(p_data.get("guild_id") or "")
                    name = str(p_data.get("name") or "voice")
                    if gid:
                        self.channel_cache[channel_id] = (gid, name)
                        return True, gid, name
                if p_code in (401, 403, 404):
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
        if gid:
            self.channel_cache[channel_id] = (gid, name)
        return bool(gid), gid, name

    def _should_be_in_voice(self, cfg: SiloConfig | None = None) -> bool:
        c = cfg or self.config
        return bool(c and c.channel_id and (c.voice_camping_enabled or c.auto_stream))

    def _send_voice_state_flags(self) -> None:
        if not self.ws or self.ws.closed or not self.guild_id or not self.channel_id:
            return
        cfg = self.config
        try:
            self.ws.send(
                json.dumps(
                    {
                        "op": 4,
                        "d": {
                            "guild_id": self.guild_id,
                            "channel_id": self.channel_id,
                            "self_mute": bool(cfg.voice_self_mute) if cfg else False,
                            "self_deaf": bool(cfg.voice_self_deaf) if cfg else False,
                            "self_video": bool(cfg.voice_self_video) if cfg else False,
                        },
                    }
                )
            )
        except Exception as exc:
            self.logger.warn("voice", f"Loi cap nhat trang thai Mic/Loa/Cam: {exc}")

    def _start_go_live(self) -> None:
        if not self.ws or self.ws.closed or not self.voice_connected or not self.guild_id or not self.channel_id:
            return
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
            self.logger.info("stream", "Da gui Opcode 18 STREAM_CREATE")
        except Exception as exc:
            self.logger.warn("stream", f"Loi gui Opcode 18: {exc}")

    def _stop_go_live_only(self) -> None:
        if self.ws and not self.ws.closed and self.stream_key:
            try:
                self.ws.send(json.dumps({"op": 19, "d": {"stream_key": self.stream_key}}))
            except Exception:
                pass
        if self.stream_conn:
            self.stream_conn.close()
            self.stream_conn = None
        self.stream_key = ""
        self._notify_stream_key("")
        self.stream_connected = False
        self._stream_created_at = 0.0
        self._stream_connecting_at = 0.0
        self._stream_rtc_endpoint = ""
        self._stream_rtc_token = ""
        self.stream_viewer_ids.clear()
        self.logger.info("stream", "Da tat Go Live (van giu ket noi kenh thoai)")

    def _close_watch_conn(self) -> None:
        if self.watch_conn:
            try:
                self.watch_conn.close()
            except Exception:
                pass
            self.watch_conn = None

    def _stop_auto_watch(self, *, send_op19: bool = True) -> None:
        watched = self.watched_stream_key
        if send_op19 and watched and self.ws and not self.ws.closed:
            try:
                self.ws.send(json.dumps({"op": 19, "d": {"stream_key": watched}}))
            except Exception:
                pass
        self._close_watch_conn()
        self.watched_stream_key = ""
        self._watch_rtc_server_id = ""
        self.watching_stream = False

    def _ensure_auto_watch(self, *, force: bool = False) -> None:
        cfg = self.config
        if not cfg or not cfg.auto_watch_stream or not self.voice_connected or not self.ws or self.ws.closed:
            return
        if not self.guild_id or not self.channel_id:
            return
        candidates = sorted(u for u in self.channel_streamers if u and u != self.user_id)
        if not candidates:
            if self.watched_stream_key or self.watching_stream:
                self._stop_auto_watch(send_op19=False)
            return
        target_uid = candidates[0]
        target_key = f"guild:{self.guild_id}:{self.channel_id}:{target_uid}"
        if self.watched_stream_key == target_key and self.watching_stream and not force:
            return
        now = time.time()
        if not force and self.watched_stream_key == target_key and (now - self._last_op20_attempt_at) < 15.0:
            return
        if self.watched_stream_key and self.watched_stream_key != target_key:
            self._stop_auto_watch(send_op19=True)
        self.watched_stream_key = target_key
        self._last_op20_attempt_at = now
        try:
            self.ws.send(json.dumps({"op": 20, "d": {"stream_key": target_key}}))
            self.logger.info("xem-stream", f"Tu dong gui Opcode 20 STREAM_WATCH -> {target_key}")
        except Exception as exc:
            self.logger.warn("xem-stream", f"Loi gui Opcode 20: {exc}")

    def _sync_stream_state(self, *, force_reset: bool = False) -> None:
        cfg = self.config
        if not cfg or not self.ws or self.ws.closed or not self.gateway_online:
            return

        if not self._should_be_in_voice(cfg):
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
        if self._voice_join_attempts == 0:
            self.last_error = None
        self._refresh_channel_members_from_cache()
        self._join_voice_channel(force_reset=force_reset)

    def _join_voice_channel(self, *, force_reset: bool = False) -> None:
        if not self.ws or self.ws.closed or not self.guild_id or not self.channel_id:
            return
        cfg = self.config
        try:
            self._rejoining_voice = True
            if force_reset:
                # Thoat khoi trang thai voice cu truoc khi vao lai de buoc Discord gui VOICE_SERVER_UPDATE moi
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
                time.sleep(0.6)
            self.ws.send(
                json.dumps(
                    {
                        "op": 4,
                        "d": {
                            "guild_id": self.guild_id,
                            "channel_id": self.channel_id,
                            "self_mute": bool(cfg.voice_self_mute) if cfg else False,
                            "self_deaf": bool(cfg.voice_self_deaf) if cfg else False,
                            "self_video": bool(cfg.voice_self_video) if cfg else False,
                        },
                    }
                )
            )
            self.logger.ok("voice", f"Dang vao kenh thoai #{self.channel_name} ({self.channel_id})")
        except Exception as exc:
            self.logger.warn("voice", f"Loi gui lenh vao kenh thoai: {exc}")

    def _leave_stream_and_vc(self) -> None:
        self._stop_auto_watch(send_op19=True)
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
        if self.stream_conn:
            self.stream_conn.close()
            self.stream_conn = None
        if self.voice_conn:
            self.voice_conn.close()
            self.voice_conn = None
        self.stream_key = ""
        self._notify_stream_key("")
        self.stream_connected = False
        self._stream_created_at = 0.0
        self._stream_connecting_at = 0.0
        self._stream_rtc_endpoint = ""
        self._stream_rtc_token = ""
        self.voice_connected = False
        self.voice_joined_at = None
        self._voice_join_attempts = 0
        self._voice_next_retry_at = 0.0
        self._stream_op18_attempts = 0
        self._stream_op18_next_retry_at = 0.0
        self.guild_id = ""
        self.channel_id = ""
        self.channel_name = ""
        self.channel_members.clear()
        self.channel_streamers.clear()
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
                        "capabilities": 30717,
                        "properties": self.props_dict,
                        "presence": self.build_gateway_presence(self.config),
                        "compress": False,
                        "client_state": {"guild_versions": {}},
                    },
                }
            )
        )

    def _gateway_loop(self) -> None:
        if self.is_sub_account:
            self._sleep_interruptible(random.uniform(2.0, 4.0))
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

                if now - last_watchdog >= 8.0:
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
                        if self._should_be_in_voice(self.config):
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

    def _maybe_refresh_profile_badges(self) -> None:
        if self.is_sub_account:
            return
        now = time.time()
        if self._badges_fetching or not self.user_id or not self.active_token:
            return
        if now < self._badges_backoff_until:
            return
        interval = 1800.0 if self.profile_badges else 600.0
        if now - self._badges_last_attempt < interval:
            return
        self._badges_last_attempt = now
        self._badges_fetching = True

        def _job() -> None:
            try:
                if self._vercel_proxy_url and self._sync_secret:
                    proxy_res = self._call_vercel_proxy(
                        {
                            "action": "profile_badges",
                            "target_discord_user_id": self.user_id,
                            "user_agent": USER_AGENT,
                            "super_properties": self.super_props,
                        }
                    )
                    if proxy_res is not None:
                        code, data = proxy_res
                        if code == 200 and isinstance(data.get("badges"), list):
                            out: list[dict[str, str]] = []
                            for b in data.get("badges", []) or []:
                                if isinstance(b, dict) and b.get("id"):
                                    out.append(
                                        {
                                            "id": str(b.get("id"))[:64],
                                            "description": str(b.get("description", ""))[:120],
                                            "icon": str(b.get("icon", ""))[:64],
                                        }
                                    )
                            self.profile_badges = out[:30]
                            self._badges_backoff_until = 0.0
                            self.logger.ok("huy-hieu", f"Da dong bo {len(out)} huy hieu tu ho so Discord")
                        elif code == 429:
                            try:
                                ra = float(data.get("retry_after") or 0)
                            except Exception:
                                ra = 0.0
                            wait_s = max(900.0, ra + 15.0)
                            self._badges_backoff_until = time.time() + wait_s
                            self.logger.warn(
                                "huy-hieu",
                                f"Ho so Discord tam gioi han (429) - se thu lai sau {int(wait_s // 60)} phut",
                            )
                        else:
                            self.logger.warn("huy-hieu", f"Khong lay duoc huy hieu qua proxy (HTTP {code})")
                        return

                url = (
                    f"https://discord.com/api/v9/users/{self.user_id}/profile"
                    "?with_mutual_guilds=false&with_mutual_friends_count=false"
                )
                code, data = _discord_api_get(url, self.active_token, self.super_props)
                if code == 200 and isinstance(data, dict):
                    out = []
                    for b in data.get("badges", []) or []:
                        if isinstance(b, dict) and b.get("id"):
                            out.append(
                                {
                                    "id": str(b.get("id"))[:64],
                                    "description": str(b.get("description", ""))[:120],
                                    "icon": str(b.get("icon", ""))[:64],
                                }
                            )
                    self.profile_badges = out[:30]
                    self._badges_backoff_until = 0.0
                    self.logger.ok("huy-hieu", f"Da dong bo {len(out)} huy hieu tu ho so Discord")
                elif code == 429:
                    self._badges_backoff_until = time.time() + 1800.0
                    self.logger.warn("huy-hieu", "Ho so Discord tra 429 - tam nghi 30 phut roi thu lai")
                else:
                    self.logger.warn("huy-hieu", f"Khong lay duoc huy hieu (HTTP {code})")
            except Exception as exc:
                self.logger.warn("huy-hieu", f"Loi dong bo huy hieu: {exc}")
            finally:
                self._badges_fetching = False

        threading.Thread(target=_job, daemon=True).start()

    def _watchdog_check(self) -> None:
        if not self.gateway_online or not self.config:
            return
        self._maybe_refresh_profile_badges()
        if self.voice_conn and (self.voice_conn.closed or not self.voice_conn.running):
            self.voice_connected = False
        if self.stream_conn:
            stream_still_handshaking = (
                not self.stream_conn.closed
                and not self.stream_conn.running
                and self._stream_connecting_at > 0
                and (time.time() - self._stream_connecting_at) < 20.0
            )
            if self.stream_conn.closed or (not self.stream_conn.running and not stream_still_handshaking):
                self.stream_connected = False
                self._stream_rtc_endpoint = ""
                self._stream_rtc_token = ""
            elif (
                self.stream_conn.running
                and self.stream_conn._media_pump is not None
                and not self.stream_conn._media_pump.running
                and os.path.exists(self.video_path)
            ):
                self.logger.warn("ffmpeg", "Phat hien FFmpeg dung dot ngot — tu dong khoi dong lai luong video!")
                self.stream_conn.start_media_stream(self.video_path)
        if (
            self.stream_connected
            and self.stream_conn is None
            and self._stream_created_at > 0
            and (time.time() - self._stream_created_at) > 20.0
        ):
            self.logger.warn("stream", "Khong nhan duoc STREAM_SERVER_UPDATE — dat lai trang thai Go Live")
            self.stream_connected = False

        if self.watch_conn:
            watch_handshaking = (
                not self.watch_conn.closed
                and not self.watch_conn.running
                and self._last_op20_attempt_at > 0
                and (time.time() - self._last_op20_attempt_at) < 20.0
            )
            if self.watch_conn.closed or (not self.watch_conn.running and not watch_handshaking):
                self._close_watch_conn()
                self.watching_stream = False

        if self.voice_connected and self.config.auto_watch_stream and not self.watching_stream:
            self._ensure_auto_watch(force=False)

        if self.stream_connected and self.stream_key and self.ws and not self.ws.closed:
            v = self.get_viewer_count()
            state_txt = f"DANG LIVE ({v} nguoi trong phong)" if v > 0 else "TAM DUNG (0 nguoi trong phong)"
            self.logger.live("stream", f"{state_txt} · da tinh {_format_timer(self.counted_session_seconds)}")
        elif self._should_be_in_voice(self.config) and not self.voice_connected:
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
                    "watchdog",
                    f"Chua vao duoc kenh thoai (lan {self._voice_join_attempts}) — dang reset voice va thu lai...",
                )
            else:
                self.last_error = (
                    f"Discord khong phan hoi khi vao kenh #{self.channel_name or self.config.channel_id} "
                    "(kiem tra quyen Connect / kenh bi khoa / day nguoi hoac thiet bi khac dang dung VC)."
                )
                self.logger.warn(
                    "watchdog",
                    f"Van chua vao duoc kenh #{self.channel_name or self.config.channel_id} — se thu lai sau {int(delay)}s.",
                )
            self._sync_stream_state(force_reset=True)
        elif (
            self.config.auto_stream
            and self.config.channel_id
            and self.voice_connected
            and not self.stream_connected
            and self.ws
            and not self.ws.closed
        ):
            now_ts = time.time()
            if now_ts < self._stream_op18_next_retry_at:
                return
            self._stream_op18_attempts += 1
            op18_delay = 15.0 if self._stream_op18_attempts <= 2 else (60.0 if self._stream_op18_attempts == 3 else 180.0)
            self._stream_op18_next_retry_at = now_ts + op18_delay
            self.logger.warn(
                "watchdog",
                f"Dang trong kenh thoai nhung chua bat Go Live (lan {self._stream_op18_attempts}) — gui lai Opcode 18...",
            )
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
            gw_atoken = str(d.get("analytics_token") or "")
            if gw_atoken:
                self.analytics_token = gw_atoken
                if callable(self.on_analytics_token):
                    try:
                        self.on_analytics_token(gw_atoken, self.active_token)
                    except Exception:
                        pass
            self._ingest_guild_voice_states(d.get("guilds", []))
            self.logger.ok("xac-thuc", f"Gateway READY: {self.display_name} ({self.user_tag})")
            self._voice_join_attempts = 0
            self._voice_next_retry_at = 0.0
            self._stream_op18_attempts = 0
            self._stream_op18_next_retry_at = 0.0
            self.send_presence_update()
            if self._should_be_in_voice(self.config):
                if self.is_sub_account:
                    self._sleep_interruptible(random.uniform(1.5, 2.5))
                self._sync_stream_state()

        elif event_type == "READY_SUPPLEMENTAL":
            self._ingest_guild_voice_states(d.get("guilds", []))
            if (
                self._should_be_in_voice(self.config)
                and not self.voice_connected
                and self.channel_id != self.config.channel_id
            ):
                self._sync_stream_state()
            elif self.voice_connected and self.config and self.config.auto_watch_stream:
                self._ensure_auto_watch(force=False)

        elif event_type == "GUILD_CREATE":
            self._ingest_guild_voice_states([d])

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
                smap = self.guild_voice_streaming.setdefault(vs_gid, {})
                if vs_cid:
                    gmap[vs_uid] = vs_cid
                    smap[vs_uid] = vs_streaming
                else:
                    gmap.pop(vs_uid, None)
                    smap.pop(vs_uid, None)
            if vs_uid == self.user_id:
                vs_session = str(d.get("session_id") or "")
                if vs_session:
                    self.voice_session_id = vs_session
                other_client_took_over = bool(
                    vs_session and self.gateway_session_id and vs_session != self.gateway_session_id
                )
                if vs_cid and vs_cid == self.channel_id and not other_client_took_over:
                    self._rejoining_voice = False
                    if (
                        self.stream_connected
                        and d.get("self_stream") is False
                        and (time.time() - self._stream_created_at) > 10.0
                    ):
                        self.logger.warn(
                            "stream",
                            "Discord bao self_stream=False — tam dung tinh gio va cho watchdog bat lai Go Live",
                        )
                        self.stream_connected = False
                        self._stream_rtc_endpoint = ""
                        self._stream_rtc_token = ""
                        if self.stream_conn:
                            self.stream_conn.close()
                            self.stream_conn = None
                elif not self._rejoining_voice and (self.voice_connected or self.stream_connected):
                    if other_client_took_over:
                        self.logger.warn(
                            "voice",
                            "Thiet bi Discord khac (PC/DT) dang chiem kenh thoai cung tai khoan — tam dung Go Live!",
                        )
                    elif vs_cid and vs_cid != self.channel_id:
                        self.logger.warn(
                            "voice",
                            f"Tai khoan bi chuyen sang kenh thoai khac ({vs_cid}) — tam dung tinh gio va cho watchdog vao lai",
                        )
                    else:
                        self.logger.warn(
                            "voice",
                            "Bi ngat khoi kenh thoai — tam dung tinh gio va cho watchdog vao lai",
                        )
                    self.voice_connected = False
                    self.stream_connected = False
                    if self.stream_conn:
                        self.stream_conn.close()
                        self.stream_conn = None
                    if self.voice_conn:
                        self.voice_conn.close()
                        self.voice_conn = None
            elif self.channel_id:
                prev_count = self.get_viewer_count()
                if vs_cid and vs_cid == self.channel_id:
                    self.channel_members.add(vs_uid)
                    if vs_streaming and vs_uid != self.user_id:
                        self.channel_streamers.add(vs_uid)
                        if self.voice_connected and self.config and self.config.auto_watch_stream:
                            self._ensure_auto_watch(force=False)
                    else:
                        self.channel_streamers.discard(vs_uid)
                        if self.watched_stream_key.endswith(f":{vs_uid}"):
                            self._stop_auto_watch(send_op19=False)
                            self._ensure_auto_watch(force=False)
                else:
                    self.channel_members.discard(vs_uid)
                    self.channel_streamers.discard(vs_uid)
                    if self.watched_stream_key.endswith(f":{vs_uid}"):
                        self._stop_auto_watch(send_op19=False)
                        self._ensure_auto_watch(force=False)
                new_count = self.get_viewer_count()
                if prev_count == 0 and new_count > 0:
                    self.logger.ok(
                        "phong-thoai",
                        f"Phat hien {new_count} nguoi trong phong thoai — TU DONG TINH GIO stream!",
                    )
                elif prev_count > 0 and new_count == 0:
                    self.logger.warn(
                        "phong-thoai",
                        "Phong thoai trong (0 nguoi) — TAM DUNG tinh gio cho toi khi co nguoi vao.",
                    )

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
                if not self.voice_joined_at:
                    self.voice_joined_at = datetime.now(timezone.utc).isoformat()
                self._voice_join_attempts = 0
                self._voice_next_retry_at = 0.0
                self.last_error = None
                time.sleep(0.5)
                if self.config and self.config.auto_stream:
                    self._start_go_live()
                if self.config and self.config.auto_watch_stream:
                    self._ensure_auto_watch(force=True)

        elif event_type == "STREAM_CREATE":
            s_key = str(d.get("stream_key", ""))
            rtc_sid = str(d.get("rtc_server_id", ""))
            # Neu la stream cua nguoi khac dang duoc Auto Watch
            if s_key and s_key == self.watched_stream_key:
                if rtc_sid:
                    self._watch_rtc_server_id = rtc_sid
                return
            if self.user_id and s_key and not s_key.endswith(f":{self.user_id}"):
                parts = s_key.split(":")
                if (
                    len(parts) >= 4
                    and parts[0] == "guild"
                    and parts[1] == self.guild_id
                    and parts[2] == self.channel_id
                    and parts[3] != self.user_id
                ):
                    self.channel_streamers.add(parts[3])
                    if self.voice_connected and self.config and self.config.auto_watch_stream:
                        self._ensure_auto_watch(force=False)
                return
            self.stream_key = s_key
            self.rtc_server_id = rtc_sid
            self.stream_connected = True
            self._stream_created_at = time.time()
            self._stream_recreate_attempts = 0
            self._stream_op18_attempts = 0
            self._stream_op18_next_retry_at = 0.0
            viewer_ids = d.get("viewer_ids")
            if viewer_ids is not None:
                self.stream_viewer_ids = {str(u) for u in viewer_ids if str(u) != self.user_id}
            if self.ws and not self.ws.closed and self.stream_key:
                self.ws.send(json.dumps({"op": 22, "d": {"stream_key": self.stream_key, "paused": False}}))
            self._notify_stream_key(self.stream_key)
            self.logger.live("stream", f"Go Live da bat! key={self.stream_key}")

        elif event_type == "STREAM_UPDATE":
            s_key = str(d.get("stream_key", ""))
            if self.stream_key and s_key and s_key != self.stream_key:
                return
            viewer_ids = d.get("viewer_ids")
            if viewer_ids is not None:
                self.stream_viewer_ids = {str(u) for u in viewer_ids if str(u) != self.user_id}

        elif event_type == "STREAM_SERVER_UPDATE":
            token = d.get("token", "")
            endpoint = d.get("endpoint") or ""
            s_key = str(d.get("stream_key") or self.stream_key)
            if not endpoint or not token:
                return
            # 1. Stream RTC viewer cho Auto Watch Stream (Opcode 20)
            if s_key and s_key == self.watched_stream_key and (not self.user_id or not s_key.endswith(f":{self.user_id}")):
                self._close_watch_conn()
                watch_srv = self._watch_rtc_server_id or str(d.get("rtc_server_id") or d.get("guild_id") or self.guild_id)
                wc = VoiceConnection(
                    endpoint=endpoint,
                    server_id=watch_srv,
                    user_id=self.user_id,
                    session_id=self.voice_session_id or self.gateway_session_id,
                    token=token,
                    logger=self.logger,
                    label="xem-stream-rtc",
                    is_stream=True,
                    stream_key=s_key,
                    channel_id=self.channel_id,
                    is_viewer=True,
                )
                self.watch_conn = wc

                def _connect_watch_rtc() -> None:
                    try:
                        if wc.closed or not wc.connect():
                            return
                        if wc is not self.watch_conn or wc.closed:
                            wc.close()
                            return
                        wc.start_heartbeat()
                        self.watching_stream = True
                        self.logger.ok("xem-stream", f"Da ket noi xem stream tu dong (Op 20): {s_key}")
                    except Exception as exc:
                        if not wc.closed:
                            self.logger.warn("xem-stream", f"Ket noi xem stream bi gian doan: {exc}")

                threading.Thread(target=_connect_watch_rtc, daemon=True).start()
                return

            if self.user_id and s_key and not s_key.endswith(f":{self.user_id}"):
                return
            if (
                self.stream_conn
                and not self.stream_conn.closed
                and endpoint == self._stream_rtc_endpoint
                and token == self._stream_rtc_token
            ):
                return
            if self.stream_conn:
                self.stream_conn.close()
            target_server = self.rtc_server_id or str(d.get("rtc_server_id") or d.get("guild_id") or self.guild_id)
            self._stream_connecting_at = time.time()
            self._stream_rtc_endpoint = endpoint
            self._stream_rtc_token = token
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

            sc = self.stream_conn

            def _connect_rtc() -> None:
                try:
                    if not sc or sc.closed or not sc.connect():
                        return
                    if sc is not self.stream_conn or sc.closed:
                        sc.close()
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
                except Exception as exc:
                    if not sc or not sc.closed:
                        self.logger.warn("stream-rtc", f"Ket noi Stream RTC bi gian doan: {exc}")

            threading.Thread(target=_connect_rtc, daemon=True).start()

        elif event_type == "STREAM_DELETE":
            del_key = str(d.get("stream_key", ""))
            if del_key and del_key == self.watched_stream_key:
                self._stop_auto_watch(send_op19=False)
                parts = del_key.split(":")
                if len(parts) >= 4:
                    self.channel_streamers.discard(parts[3])
                self._ensure_auto_watch(force=False)
                return
            if self.stream_key and del_key and del_key != self.stream_key:
                return
            if self.user_id and del_key and not del_key.endswith(f":{self.user_id}"):
                return
            self.stream_connected = False
            self._stream_connecting_at = 0.0
            self._stream_rtc_endpoint = ""
            self._stream_rtc_token = ""
            self._notify_stream_key("")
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
                delay = min(20, 2 * self._stream_recreate_attempts)
                self.logger.warn("stream", f"Stream bi dong — tao lai Go Live sau {delay}s...")

                def _recreate() -> None:
                    self._sleep_interruptible(delay)
                    if (
                        self.session_alive
                        and self.ws
                        and not self.ws.closed
                        and self.voice_connected
                        and not self.stream_connected
                    ):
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

    def notify_external_stream_key(self, stream_key: str) -> None:
        """Nhan stream_key tu Voice Camping #1 de acc phu tu dong xem ngay lap tuc."""
        if not stream_key:
            return
        parts = stream_key.split(":")
        if (
            len(parts) >= 4
            and parts[0] == "guild"
            and parts[1] == self.guild_id
            and parts[2] == self.channel_id
            and parts[3] != self.user_id
        ):
            self.channel_streamers.add(parts[3])
            if self.voice_connected and self.config and self.config.auto_watch_stream:
                self._ensure_auto_watch(force=False)

    def build_sub_status_payload(self, slot: int, is_online_override: bool | None = None) -> dict[str, Any]:
        online = self.gateway_online if is_online_override is None else is_online_override
        avail_channels: list[dict[str, str]] = []
        for cid_k, (gid_k, cname_k) in list(self.channel_cache.items())[:200]:
            avail_channels.append(
                {
                    "guild_id": gid_k,
                    "guild_name": self.guild_names.get(gid_k, f"Server {gid_k[-4:]}"),
                    "channel_id": cid_k,
                    "channel_name": cname_k,
                }
            )
        return {
            "slot": slot,
            "is_online": online,
            "voice_connected": bool(online and self.voice_connected),
            "voice_joined_at": self.voice_joined_at if (online and self.voice_connected) else None,
            "voice_guild_name": self.guild_names.get(self.guild_id) if self.guild_id else None,
            "channel_id": self.channel_id or (self.config.channel_id if self.config else ""),
            "channel_name": self.channel_name or None,
            "stream_active": bool(online and self.stream_connected),
            "watching_stream": bool(online and self.watching_stream),
            "watching_stream_key": self.watched_stream_key if (online and self.watching_stream) else None,
            "viewers": self.get_viewer_count() if online else 0,
            "user_id": self.user_id or None,
            "user_tag": self.user_tag or None,
            "display_name": self.display_name or None,
            "avatar_url": self.avatar_url,
            "last_error": self.last_error,
            "available_voice_channels": avail_channels,
        }

    def shutdown(self) -> None:
        self.stop_event.set()
        self._stop_gateway_session(leave_vc=True)
