"""Local monitoring endpoints. Only the simulation endpoint writes to Kafka."""

import json
import sqlite3
import threading
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from kafka.errors import KafkaError

ASSETS = Path(__file__).resolve().parent


def snapshot(store, source):
    with closing(store.connect()) as db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN")

        def rows(sql):
            return [dict(row) for row in db.execute(sql, (source,))]

        return {
            "events": rows(
                "SELECT * FROM events WHERE topic=? ORDER BY ms DESC, id LIMIT 500"
            ),
            "windows": rows(
                "SELECT * FROM windows WHERE topic=? ORDER BY start_utc DESC,level LIMIT 100"
            ),
            "quality": rows(
                "SELECT reason,count(*) AS n FROM rejects WHERE topic=? GROUP BY reason"
            ),
            "counts": {
                r["level"]: r["n"]
                for r in rows(
                    "SELECT level,count(*) AS n FROM events WHERE topic=? GROUP BY level"
                )
            },
            "total": rows("SELECT count(*) AS n FROM events WHERE topic=?")[0]["n"],
        }


def serve(store, producer, make_feature, manual, queries, port):
    host = f"127.0.0.1:{port}"
    pages = {
        "/": ("dashboard.html", "text/html; charset=utf-8"),
        "/land.svg": ("land.svg", "image/svg+xml"),
    }

    class Handler(BaseHTTPRequestHandler):
        def respond(self, status, body, mime="application/json"):
            if not isinstance(body, bytes):
                body = json.dumps(body, allow_nan=False).encode()
            self.send_response(status)
            self.send_header("Content-Type", mime)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header(
                "Content-Security-Policy",
                "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'",
            )
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.headers.get("Host") != host:
                return self.respond(403, {"error": "Use the loopback address."})
            if self.path in pages:
                file, mime = pages[self.path]
                return self.respond(200, (ASSETS / file).read_bytes(), mime)
            if self.path not in ("/api/live", "/api/manual"):
                return self.respond(404, {})
            data = snapshot(
                store, manual if self.path.endswith("manual") else store.topic
            )
            data["running"] = all(q.isActive for q in queries)
            self.respond(200, data)

        def do_POST(self):
            if (
                self.path != "/api/manual"
                or self.headers.get("Host") != host
                or self.headers.get("Origin") != "http://" + host
                or self.headers.get_content_type() != "application/json"
                or self.headers.get("X-Quake-Simulation") != "1"
            ):
                return self.respond(
                    403, {"error": "Only local simulations are allowed."}
                )
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 4096:
                    raise ValueError("Invalid message size.")
                event = make_feature(json.loads(self.rfile.read(size)))
                producer.send(
                    manual,
                    key=event["id"].encode(),
                    value=json.dumps(event, allow_nan=False).encode(),
                ).get(timeout=12)
                self.respond(202, {"id": event["id"]})
            except (ValueError, TypeError, UnicodeError) as exc:
                self.respond(400, {"error": str(exc)})
            except KafkaError:
                self.respond(
                    503,
                    {"error": "Kafka did not confirm the message. Check the broker."},
                )

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server
