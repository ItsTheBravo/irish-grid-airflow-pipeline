"""Stands in for Slack or Teams in the demo: receives each alert and prints it as one line of JSON."""
import json
from http.server import BaseHTTPRequestHandler, HTTPServer


class AlertListener(BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        alert = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        print(json.dumps(alert, ensure_ascii=False), flush=True)
        self.send_response(204)
        self.end_headers()

    def log_message(self, *args: object) -> None:
        """Print alerts only, not a line for every request."""


if __name__ == "__main__":
    HTTPServer(("", 9000), AlertListener).serve_forever()
