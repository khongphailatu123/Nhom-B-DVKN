"""API server D1 (AssetDesk - FIT4110 Buổi 4) dùng SQLite riêng + tự chèn dữ liệu mẫu.

Chỉ dùng thư viện chuẩn của Python 3.8+ (không cần pip install).

Chạy mặc định (0.0.0.0:8000, tự tạo devices.db & chèn 4 thiết bị mẫu nếu DB trống):
    python d1_server.py

Tùy chọn khác:
    python d1_server.py --port 8001    # đổi cổng (hoặc đặt biến môi trường PORT=8001)
    python d1_server.py --show         # xem dữ liệu hiện có trong SQLite rồi thoát
    python d1_server.py --reset        # xóa sạch và chèn lại 4 thiết bị mẫu rồi chạy
"""
import argparse
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import sqlite3
import sys
import threading
from urllib.parse import unquote, urlsplit
import uuid

MAX_BODY = 64 * 1024
MAX_ITEMS = 1000
BASE_DIR = Path(__file__).resolve().parent
DEFAULT_DB = str(BASE_DIR / "devices.db")
DB_LOCK = threading.Lock()
DB_PATH = DEFAULT_DB

SEED_DEVICES = [
    ("dev-001", "Camera-A1", 2),
    ("dev-002", "Camera-A2", 3),
    ("dev-003", "May-POS-B1", 1),
    ("dev-004", "May-B1", 2),
]


def _connect():
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    return conn


def init_db(reset=False):
    """Tạo bảng devices nếu chưa có; chèn dữ liệu mẫu khi bảng trống hoặc khi reset=True."""
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    with DB_LOCK:
        conn = _connect()
        try:
            with conn:
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS devices (
                        id TEXT PRIMARY KEY,
                        name TEXT NOT NULL,
                        quantity INTEGER NOT NULL CHECK (quantity >= 0)
                    )
                    """
                )
                count = conn.execute("SELECT COUNT(*) FROM devices").fetchone()[0]
                if reset:
                    conn.execute("DELETE FROM devices")
                    count = 0
                if count == 0:
                    conn.executemany(
                        "INSERT INTO devices (id, name, quantity) VALUES (?, ?, ?)",
                        SEED_DEVICES,
                    )
                    print(f"[DB] Đã chèn {len(SEED_DEVICES)} thiết bị mẫu vào {DB_PATH}", flush=True)
                else:
                    print(f"[DB] Đang dùng {DB_PATH} ({count} thiết bị hiện có)", flush=True)
        finally:
            conn.close()


def fetch_all_devices():
    with DB_LOCK:
        conn = _connect()
        try:
            rows = conn.execute(
                "SELECT id, name, quantity FROM devices ORDER BY id ASC"
            ).fetchall()
            return [dict(row) for row in rows]
        finally:
            conn.close()


def fetch_device_by_id(device_id):
    with DB_LOCK:
        conn = _connect()
        try:
            row = conn.execute(
                "SELECT id, name, quantity FROM devices WHERE id = ?",
                (device_id,),
            ).fetchone()
            return dict(row) if row else None
        finally:
            conn.close()


def _next_device_id(conn):
    rows = conn.execute("SELECT id FROM devices").fetchall()
    max_num = 0
    for row in rows:
        item_id = row["id"]
        if item_id.startswith("dev-"):
            suffix = item_id[4:]
            if suffix.isdigit():
                max_num = max(max_num, int(suffix))
    return f"dev-{max_num + 1:03d}"


def insert_device(name, quantity, custom_id=None):
    """Thêm thiết bị mới vào SQLite. Trả về (device_dict, error_tuple)."""
    with DB_LOCK:
        conn = _connect()
        try:
            with conn:
                total = conn.execute("SELECT COUNT(*) FROM devices").fetchone()[0]
                if total >= MAX_ITEMS:
                    return None, (503, "STORE_FULL", "CSDL đã đạt giới hạn mẫu, chạy lại với --reset")
                device_id = custom_id if custom_id is not None else _next_device_id(conn)
                try:
                    conn.execute(
                        "INSERT INTO devices (id, name, quantity) VALUES (?, ?, ?)",
                        (device_id, name, quantity),
                    )
                except sqlite3.IntegrityError:
                    return None, (409, "CONFLICT", f"Thiết bị với id '{device_id}' đã tồn tại")
                return {"id": device_id, "name": name, "quantity": quantity}, None
        finally:
            conn.close()


def db_is_ready():
    with DB_LOCK:
        conn = _connect()
        try:
            conn.execute("SELECT 1").fetchone()
            return True
        except sqlite3.Error:
            return False
        finally:
            conn.close()


class D1Handler(BaseHTTPRequestHandler):
    server_version = "FIT4110-D1-SQLite/1.0"
    timeout = 15

    def log_message(self, fmt, *args):
        return

    def _safe_text(self, text):
        return "".join(ch if ch.isprintable() else "?" for ch in str(text))

    def _prepare_request(self):
        raw_id = self.headers.get("X-Request-Id", "")
        safe_id = "".join(
            ch for ch in raw_id if ch.isascii() and (ch.isalnum() or ch in "-_.:")
        )[:64]
        self.request_id = safe_id or uuid.uuid4().hex[:12]
        raw_path = urlsplit(self.path).path or "/"
        parts = [unquote(p) for p in raw_path.split("/") if p]
        self.clean_path = raw_path
        return parts

    def _write_log(self, status):
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        client_ip = self.client_address[0]
        path = self._safe_text(getattr(self, "clean_path", self.path))
        req_id = getattr(self, "request_id", "-")
        print(
            f"{ts} INFO request_id={req_id} client={client_ip} "
            f"method={self.command} path={path} status={status}",
            flush=True,
        )

    def _add_cors_headers(self):
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, HEAD, OPTIONS")
        self.send_header(
            "Access-Control-Allow-Headers",
            "Content-Type, Authorization, X-Request-Id",
        )
        self.send_header("Access-Control-Expose-Headers", "X-Request-Id")

    def _send_json(self, status, payload, extra_headers=None):
        body = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("X-Request-Id", self.request_id)
            self._add_cors_headers()
            for key, value in (extra_headers or {}).items():
                self.send_header(key, value)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass
        self._write_log(status)

    def _send_error(self, status, code, message, extra_headers=None):
        self._send_json(
            status,
            {"code": code, "message": message, "requestId": self.request_id},
            extra_headers=extra_headers,
        )

    def do_OPTIONS(self):
        self._prepare_request()
        try:
            self.send_response(204)
            self.send_header("X-Request-Id", self.request_id)
            self._add_cors_headers()
            self.end_headers()
        except (BrokenPipeError, ConnectionResetError):
            pass
        self._write_log(204)

    def do_GET(self):
        parts = self._prepare_request()

        if parts == ["health"]:
            if db_is_ready():
                return self._send_json(200, {"status": "ok"})
            return self._send_error(503, "DB_UNAVAILABLE", "Không kết nối được SQLite")

        if parts == ["v1", "devices"]:
            try:
                items = fetch_all_devices()
            except sqlite3.Error:
                return self._send_error(503, "DB_UNAVAILABLE", "Lỗi đọc dữ liệu từ SQLite")
            return self._send_json(200, {"items": items})

        if len(parts) == 3 and parts[0] == "v1" and parts[1] == "devices":
            device_id = parts[2]
            try:
                item = fetch_device_by_id(device_id)
            except sqlite3.Error:
                return self._send_error(503, "DB_UNAVAILABLE", "Lỗi đọc dữ liệu từ SQLite")
            if item is None:
                return self._send_error(
                    404,
                    "NOT_FOUND",
                    f"Không tìm thấy thiết bị với id: {device_id[:50]}",
                )
            return self._send_json(200, item)

        return self._send_error(404, "NOT_FOUND", f"Không tìm thấy đường dẫn: {self.clean_path}")

    do_HEAD = do_GET

    def do_POST(self):
        parts = self._prepare_request()

        if parts == ["health"] or (len(parts) == 3 and parts[:2] == ["v1", "devices"]):
            return self._send_error(
                405,
                "METHOD_NOT_ALLOWED",
                "Đường dẫn này chỉ hỗ trợ GET",
                {"Allow": "GET, HEAD, OPTIONS"},
            )

        if parts != ["v1", "devices"]:
            return self._send_error(404, "NOT_FOUND", f"Không tìm thấy đường dẫn: {self.clean_path}")

        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            return self._send_error(400, "VALIDATION_ERROR", "Header Content-Length không hợp lệ")

        if length <= 0:
            return self._send_error(400, "VALIDATION_ERROR", "Thiếu JSON body")
        if length > MAX_BODY:
            return self._send_error(413, "BODY_TOO_LARGE", "Nội dung gửi lên quá lớn")

        try:
            body = json.loads(self.rfile.read(length).decode("utf-8"))
        except (UnicodeDecodeError, ValueError, RecursionError):
            return self._send_error(400, "BAD_REQUEST", "Body phải là JSON hợp lệ (UTF-8)")

        if not isinstance(body, dict):
            return self._send_error(400, "VALIDATION_ERROR", "Body phải là một đối tượng JSON")

        name = body.get("name")
        if not isinstance(name, str) or not name.strip() or len(name.strip()) > 100:
            return self._send_error(
                400,
                "VALIDATION_ERROR",
                "Trường 'name' bắt buộc và phải là chuỗi 1-100 ký tự",
            )

        quantity = body.get("quantity")
        if type(quantity) is not int or not (0 <= quantity <= 10000):
            return self._send_error(
                400,
                "VALIDATION_ERROR",
                "Trường 'quantity' bắt buộc và phải là số nguyên từ 0 đến 10000",
            )

        custom_id = body.get("id")
        if custom_id is not None:
            if (
                not isinstance(custom_id, str)
                or not custom_id.strip()
                or len(custom_id.strip()) > 64
                or "/" in custom_id
            ):
                return self._send_error(
                    400,
                    "VALIDATION_ERROR",
                    "Trường 'id' phải là chuỗi 1-64 ký tự và không chứa '/'",
                )
            custom_id = custom_id.strip()

        try:
            created, err = insert_device(name.strip(), quantity, custom_id=custom_id)
        except sqlite3.Error:
            return self._send_error(503, "DB_UNAVAILABLE", "Lỗi ghi dữ liệu vào SQLite")

        if err is not None:
            return self._send_error(err[0], err[1], err[2])

        return self._send_json(201, created, {"Location": f"/v1/devices/{created['id']}"})

    def _method_not_allowed(self):
        parts = self._prepare_request()
        if parts == ["v1", "devices"]:
            allow = "GET, POST, HEAD, OPTIONS"
        elif parts == ["health"] or (len(parts) == 3 and parts[:2] == ["v1", "devices"]):
            allow = "GET, HEAD, OPTIONS"
        else:
            return self._send_error(404, "NOT_FOUND", f"Không tìm thấy đường dẫn: {self.clean_path}")

        # Giữ PATCH trả 405 đúng hiện trạng Ticket T-01 cho tới khi D4 chốt hợp đồng
        return self._send_error(
            405,
            "METHOD_NOT_ALLOWED",
            f"Phương thức {self.command} chưa được hỗ trợ tại {self.clean_path}",
            {"Allow": allow},
        )

    do_PATCH = do_PUT = do_DELETE = _method_not_allowed


class D1Server(ThreadingHTTPServer):
    allow_reuse_address = os.name != "nt"
    daemon_threads = True


def main():
    global DB_PATH
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")

    try:
        default_port = int(os.getenv("PORT", "8000"))
    except ValueError:
        default_port = 8000

    parser = argparse.ArgumentParser(description="FIT4110 Buổi 4 - D1 Devices API (SQLite)")
    parser.add_argument("--host", default=os.getenv("HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=default_port)
    parser.add_argument("--db", default=DEFAULT_DB, help="Đường dẫn file SQLite (.db)")
    parser.add_argument("--reset", action="store_true", help="Xóa sạch và chèn lại 4 thiết bị mẫu")
    parser.add_argument("--show", action="store_true", help="In toàn bộ dữ liệu hiện có trong DB rồi thoát")
    args = parser.parse_args()

    DB_PATH = args.db
    init_db(reset=args.reset)

    if args.show:
        print(json.dumps({"items": fetch_all_devices()}, ensure_ascii=False, indent=2))
        return

    try:
        server = D1Server((args.host, args.port), D1Handler)
    except OSError as exc:
        sys.exit(
            f"Không mở được {args.host}:{args.port} ({exc}). "
            f"Đóng cửa sổ Terminal cũ hoặc chạy: python d1_server.py --port 8001"
        )

    print(f"D1 SQLite API đang chạy tại http://{args.host}:{args.port}", flush=True)
    print(f"  Tự kiểm:  http://127.0.0.1:{args.port}/health", flush=True)
    print(f"            http://127.0.0.1:{args.port}/v1/devices", flush=True)
    print(f"  Radmin:   http://26.27.25.215:{args.port}/v1/devices (nếu đổi IP thì dùng IP trên Radmin)", flush=True)
    print("Nhấn Ctrl+C để dừng.", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nĐã dừng server.", flush=True)
    finally:
        server.server_close()


if __name__ == "__main__":
    main()