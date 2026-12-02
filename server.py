"""NYAMK Container Tracking Server — Zero-dependency HTTP API & static web host."""

from http import HTTPStatus
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import json
import mimetypes
import os
from pathlib import Path
from typing import Any, Dict, List
from urllib.parse import urlparse

from carriers import CARRIERS, detect_tracking_item, parse_batch_inputs
from providers import TrackingService

BASE_DIR = Path(__file__).resolve().parent
PUBLIC_DIR = BASE_DIR / "public"
SERVICE = TrackingService()


class NYAMKHandler(SimpleHTTPRequestHandler):
    """Serves static frontend assets and JSON API routes."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=str(PUBLIC_DIR), **kwargs)

    def log_message(self, format: str, *args) -> None:
        # Clean concise server logs
        print(f"[NYAMK] {self.address_string()} - {format % args}")

    def _send_json(self, status: int, payload: Dict[str, Any]) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self) -> Dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0") or "0")
        if length <= 0:
            return {}
        if length > 1024 * 1024:
            raise ValueError("Request payload too large")
        raw = self.rfile.read(length).decode("utf-8")
        return json.loads(raw) if raw else {}

    def do_OPTIONS(self) -> None:
        self.send_response(HTTPStatus.NO_CONTENT)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        if parsed.path == "/api/health":
            self._send_json(
                HTTPStatus.OK,
                {
                    "status": "ok",
                    "app": "NYAMK",
                    "heading": "Track Any Shipment Container",
                    "carriers_count": len(CARRIERS),
                    "max_batch": 10,
                    **SERVICE.provider_info(),
                },
            )
            return

        if parsed.path == "/api/terminal49/test":
            test_result = SERVICE.test_live_connection()
            status = HTTPStatus.OK if test_result.get("ok") or test_result.get("api_state") == "Sandbox Demo Mode" else HTTPStatus.BAD_GATEWAY
            self._send_json(status, test_result)
            return

        if parsed.path == "/api/carriers":
            self._send_json(
                HTTPStatus.OK,
                {
                    "carriers": [
                        {
                            "code": c["code"],
                            "name": c["name"],
                            "short": c["short"],
                            "color": c["color"],
                            "prefixes": c["prefixes"],
                            "bl_prefixes": c["bl_prefixes"],
                        }
                        for c in CARRIERS
                    ]
                },
            )
            return

        # Serve static files from public/
        target = parsed.path if parsed.path != "/" else "/index.html"
        file_path = (PUBLIC_DIR / target.lstrip("/")).resolve()
        if not str(file_path).startswith(str(PUBLIC_DIR)) or not file_path.is_file():
            file_path = PUBLIC_DIR / "index.html"

        mime, _ = mimetypes.guess_type(str(file_path))
        content = file_path.read_bytes()
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", f"{mime or 'application/octet-stream'}; charset=utf-8")
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        try:
            body = self._read_json_body()
        except Exception as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Invalid JSON: {exc}"})
            return

        if parsed.path == "/api/detect":
            raw_items = body.get("items")
            if isinstance(raw_items, str):
                tokens, truncated = parse_batch_inputs(raw_items, max_items=10)
                detections = [detect_tracking_item(tok) for tok in tokens]
            elif isinstance(raw_items, list):
                truncated = len(raw_items) > 10
                detections = [
                    detect_tracking_item(
                        str(entry.get("value", "") if isinstance(entry, dict) else entry),
                        entry.get("carrier") if isinstance(entry, dict) else None,
                    )
                    for entry in raw_items[:10]
                ]
            else:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Provide 'items' as string or list"})
                return

            self._send_json(
                HTTPStatus.OK,
                {"count": len(detections), "truncated": truncated, "items": detections},
            )
            return

        if parsed.path == "/api/track":
            raw_items = body.get("items")
            force_demo = bool(body.get("demo", False))
            items: List[Dict[str, Any]] = []
            truncated = False

            if isinstance(raw_items, str):
                tokens, truncated = parse_batch_inputs(raw_items, max_items=10)
                items = [{"value": tok, "carrier": body.get("carrier")} for tok in tokens]
            elif isinstance(raw_items, list):
                truncated = len(raw_items) > 10
                for entry in raw_items[:10]:
                    if isinstance(entry, dict):
                        items.append({"value": str(entry.get("value", "")), "carrier": entry.get("carrier")})
                    else:
                        items.append({"value": str(entry), "carrier": body.get("carrier")})
            else:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Provide 'items' as string or list (up to 10)"})
                return

            if not items:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Enter at least 1 container or B/L number"})
                return

            response = SERVICE.track_batch(items, force_demo=force_demo)
            response["truncated"] = truncated
            self._send_json(HTTPStatus.OK, response)
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "Unknown API endpoint"})


def run_server() -> None:
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8080"))
    server = ThreadingHTTPServer((host, port), NYAMKHandler)
    info = SERVICE.provider_info()
    print(f"NYAMK server running on http://localhost:{port} (mode={info['mode']}, provider={info['provider_label']})")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down NYAMK server.")
        server.server_close()


if __name__ == "__main__":
    run_server()
