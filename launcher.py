
import os
import sys
import time
import subprocess
import threading
import signal
from http.server import BaseHTTPRequestHandler, HTTPServer

PORT = int(os.getenv("PORT", "10000"))
bot_process = None
running = True


class HealthHandler(BaseHTTPRequestHandler):

    def send_health_response(self, include_body=True):
        alive = (
            bot_process is not None
            and bot_process.poll() is None
        )

        self.send_response(200 if alive else 503)
        self.send_header(
            "Content-Type",
            "text/plain; charset=utf-8"
        )
        self.send_header("Content-Length", str(
            len(b"Zunda bot is running!")
            if alive else len(b"Zunda bot is restarting")
        ))
        self.end_headers()

        if include_body:
            if alive:
                self.wfile.write(b"Zunda bot is running!")
            else:
                self.wfile.write(b"Zunda bot is restarting")

    def do_GET(self):
        self.send_health_response(True)

    def do_HEAD(self):
        self.send_health_response(False)

    def log_message(self, format, *args):
        pass


def start_web_server():
    server = HTTPServer(
        ("0.0.0.0", PORT),
        HealthHandler
    )

    print(
        f"Web server started on port {PORT}",
        flush=True
    )

    server.serve_forever()


def shutdown(signum, frame):
    global running

    running = False

    if bot_process and bot_process.poll() is None:
        bot_process.terminate()

    sys.exit(0)


def main():
    global bot_process

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)

    threading.Thread(
        target=start_web_server,
        daemon=True
    ).start()

    delay = 5

    while running:
        try:
            print("Starting Zunda bot...", flush=True)

            bot_process = subprocess.Popen(
                [sys.executable, "-u", "web.py"]
            )

            started = time.monotonic()
            code = bot_process.wait()

            if not running:
                break

            if time.monotonic() - started > 60:
                delay = 5

            print(
                f"Bot stopped with code {code}. "
                f"Restarting in {delay} seconds.",
                flush=True
            )

        except Exception as error:
            print(
                f"Launcher error: {error}",
                flush=True
            )

        time.sleep(delay)
        delay = min(delay * 2, 60)


if __name__ == "__main__":
    main()
