# Playground / Silo Zone Host Worker (`zyhost`)

Worker Python chạy headless 24/7 trên **Pterodactyl Daemon (Linux Python 3.11 / 3.12)**, đồng bộ trực tiếp với khu vực **Playground** (và **Silo Zone** cho Owner) trên Web Moonys (`/moonys/playground`, `/moonys/silo-zone`).

## Tính năng chính
- **Headless 100% chuẩn Linux:** Khởi động thẳng từ `main.py`, không chờ `input()`, bắt `SIGTERM` / `SIGINT` để dừng Go Live và lưu giờ sạch sẽ khi bấm **Stop** trên Pterodactyl.
- **Một kết nối Gateway duy nhất:** Gộp **AutoBadge Go Live Streamer** (Voice Gateway v8/v9, DAVE E2EE, Alt Viewer Opcode 20, FFmpeg + `imageio-ffmpeg` fallback) và **Custom Presence (Opcode 3)**.
- **Hot-Reload thời gian thực:** Theo dõi `config_version` mỗi 10–15s qua chung MongoDB (`MONGO_URI`) và/hoặc HTTP API `POST /api/silo-zone/sync` — đổi Presence / Channel ID / Token trên web `/moonys/playground` là tự áp dụng ngay không cần restart container.
- **Bảo mật AES-256-GCM:** Tự giải mã `discord_token_enc`, `alt_token_enc`, `cf_cookie_enc` trong bộ nhớ bằng `SILO_ENCRYPTION_KEY` (khớp 100% chuẩn Web Moonys).

## Cài đặt nhanh trên Pterodactyl Panel
1. **Docker Image:** `ghcr.io/parkervcp/yolks:python_3.12` (hoặc `python_3.11`).
2. **Startup Variables:**
   - `Git Repo Address`: `https://github.com/siloneedsleep/zyhost.git`
   - `Branch`: `main`
   - `Auto Update`: `1` (bật để tự pull khi cập nhật)
   - `Main File`: `main.py`
   - `Requirements File`: `requirements.txt`
3. **Biến môi trường (khớp với Web Moonys):**
   - `SILO_ENCRYPTION_KEY`
   - `MONGO_URI` & `MONGO_DB_NAME=moonys` (khuyến nghị)
   - *(và/hoặc)* `MOONYS_SYNC_URL=https://siloneedsleep.xyz/api/silo-zone/sync` & `SILO_SYNC_SECRET`
4. **Tối ưu tài nguyên container (1 vCPU · 1 GB RAM):**
   - `STREAM_WIDTH=848`
   - `STREAM_HEIGHT=480`
   - `STREAM_FPS=24`
   - `STREAM_BITRATE=900k`

## Chạy thử cục bộ
```bash
cp .env.example .env
pip install -r requirements.txt
python main.py
```

> **Lưu ý bảo mật:** Tuyệt đối không commit `.env`, `session.json` hoặc bất kỳ token Discord nào lên GitHub.
