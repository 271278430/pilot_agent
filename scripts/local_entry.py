"""Loopback redirect to the official private owner URL; never print credentials."""
import argparse
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit


class Entry(BaseHTTPRequestHandler):
    def do_GET(self):
        port = self.server.server_port
        hosts = self.headers.get_all("Host", [])
        allowed = {f"127.0.0.1:{port}", f"localhost:{port}"}
        if port == 80:
            allowed.update({"127.0.0.1", "localhost"})
        if len(hosts) != 1 or hosts[0].lower() not in allowed:
            self.send_error(403)
            return
        if self.path != "/":
            self.send_error(404)
            return
        try:
            record = json.loads(self.server.entry_file.read_text(encoding="utf-8"))
            entry = record.get("url") if isinstance(record, dict) else None
            if not isinstance(entry, str) or any(ord(c) < 32 or ord(c) == 127 for c in entry):
                raise ValueError("Invalid entry record")
            parsed = urlsplit(entry)
            if (parsed.hostname != "127.0.0.1" or parsed.scheme != "http" or parsed.username is not None
                    or parsed.password is not None or parsed.path not in {"", "/"} or parsed.port == 0):
                raise ValueError("Entry is not loopback")
            self.send_response(302)
            self.send_header("Location", entry)
            self.send_header("Cache-Control", "no-store")
            self.send_header("Referrer-Policy", "no-referrer")
            self.end_headers()
        except (OSError, KeyError, ValueError):
            self.send_response(503)
            self.end_headers()
            self.wfile.write(b"Pilot is starting. Refresh in a moment.")

    def log_message(self, *_):
        pass


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--port", type=int, default=18900)
    args = parser.parse_args()
    with ThreadingHTTPServer(("127.0.0.1", args.port), Entry) as server:
        server.entry_file = args.root / ".local/harness-web/entry.json"
        server.serve_forever()


if __name__ == "__main__":
    main()
