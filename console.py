"""Local read-only operations console."""
import json
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import urlparse, parse_qs

DATA = json.loads((Path(__file__).parent/'results.json').read_text())
CHANGED = json.loads((Path(__file__).parent/'results_after_change.json').read_text()) if (Path(__file__).parent/'results_after_change.json').exists() else None

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        parsed=urlparse(self.path)
        if parsed.path == '/api/results':
            selected=CHANGED if parse_qs(parsed.query).get('view')==['changed'] and CHANGED else DATA
            body=json.dumps(selected).encode()
            self.send_response(200); self.send_header('Content-Type','application/json'); self.send_header('Content-Length',str(len(body))); self.end_headers(); self.wfile.write(body)
            return
        if parsed.path not in ('/','/index.html'):
            self.send_error(404); return
        body=(Path(__file__).parent/'index.html').read_bytes()
        self.send_response(200); self.send_header('Content-Type','text/html; charset=utf-8'); self.send_header('Content-Length',str(len(body))); self.end_headers(); self.wfile.write(body)

if __name__ == '__main__':
    print('Open http://localhost:8000')
    HTTPServer(('127.0.0.1',8000),Handler).serve_forever()
