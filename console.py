"""Local read-only operations console."""
import json
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

DATA = json.loads((Path(__file__).parent/'results.json').read_text())

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == '/api/results':
            body=json.dumps(DATA).encode()
            self.send_response(200); self.send_header('Content-Type','application/json'); self.send_header('Content-Length',str(len(body))); self.end_headers(); self.wfile.write(body)
            return
        if self.path not in ('/','/index.html'):
            self.send_error(404); return
        body=(Path(__file__).parent/'index.html').read_bytes()
        self.send_response(200); self.send_header('Content-Type','text/html; charset=utf-8'); self.send_header('Content-Length',str(len(body))); self.end_headers(); self.wfile.write(body)

if __name__ == '__main__':
    print('Open http://localhost:8000')
    HTTPServer(('127.0.0.1',8000),Handler).serve_forever()
