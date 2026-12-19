import os
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

from main import main

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"Zundamon is alive!")

    def log_message(self, format, *args):
        return

port = int(os.environ.get("PORT", "10000"))
server = HTTPServer(("0.0.0.0", port), Handler)
threading.Thread(target=server.serve_forever, daemon=True).start()

import asyncio
asyncio.run(main())
