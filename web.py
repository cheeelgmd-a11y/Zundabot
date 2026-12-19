
import os
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
import asyncio
from main import main

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"Zundamon is alive!")

server = HTTPServer(
    ("0.0.0.0", int(os.environ.get("PORT", "10000"))),
    Handler
)
threading.Thread(
    target=server.serve_forever,
    daemon=True
).start()

asyncio.run(main())
