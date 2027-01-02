"""Run the real monitor on its ten-second cadence; build with cargo build first."""

import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from test_opt_in import BINARY, QUIET_CONFIG


class SaveMonitorTests(unittest.TestCase):
    def test_failure_then_sustained_recovery(self):
        polls = []
        recovered = threading.Event()
        output = []

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_args):
                pass

            def do_GET(self):
                if self.path == "/api/0/info":
                    # Startup has no field, like an older server. Monitor polls
                    # then fail twice, recover briefly, fail, and recover twice.
                    statuses = [None, True, True, False, True, False, False]
                    index = len(polls)
                    if index == 0:
                        # Reproduce startup taking longer than the old test's
                        # three-second margin before its fixed shutdown time.
                        time.sleep(4)
                    polls.append(index)
                    value = {
                        "hostname": "h",
                        "version": "test",
                        "testing": True,
                        "device_id": "x",
                    }
                    status = statuses[min(index, len(statuses) - 1)]
                    if status is not None:
                        value["writes_failing"] = status
                elif self.path == "/api/0/settings/aw-notify":
                    value = {**QUIET_CONFIG, "enabled": True, "server_monitoring": True}
                elif self.path.startswith("/api/0/query"):
                    value = [{"duration": 0, "cat_events": []}]
                else:
                    value = None
                self.respond(value)

            def do_POST(self):
                length = int(self.headers.get("Content-Length", 0))
                value = json.loads(self.rfile.read(length)) if length else None
                self.respond(value)

            def respond(self, value):
                data = json.dumps(value).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        process = None
        try:
            with tempfile.TemporaryDirectory(prefix="aw-notify-save-") as temp:
                config = Path(temp) / "config.toml"
                config.write_text("enabled = true\n")
                process = subprocess.Popen(
                    [
                        str(BINARY),
                        "--config",
                        str(config),
                        "--output-only",
                        "--port",
                        str(server.server_port),
                        "start",
                    ],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    env=dict(os.environ, XDG_CACHE_HOME=temp),
                )

                def read_output():
                    for line in process.stdout:
                        output.append(line)
                        if json.loads(line)["title"] == "Activity Saved Again":
                            recovered.set()

                reader = threading.Thread(target=read_output, daemon=True)
                reader.start()
                # Wait for delivery, not a deadline measured before startup.
                # The upper bound still fails a monitor that never recovers.
                delivered = recovered.wait(90)
                process.send_signal(signal.SIGINT)
                process.wait(timeout=5)
                reader.join(timeout=5)
                self.assertFalse(reader.is_alive())
                stderr = process.stderr.read()
                process.stdout.close()
                process.stderr.close()
                self.assertTrue(delivered, stderr)
                self.assertEqual(process.returncode, 0, stderr)
                titles = [json.loads(line)["title"] for line in output]
                save_titles = [
                    title
                    for title in titles
                    if title in ("Activity Not Saved", "Activity Saved Again")
                ]
                self.assertGreaterEqual(len(polls), 7, stderr)
                self.assertEqual(
                    save_titles, ["Activity Not Saved", "Activity Saved Again"]
                )
        finally:
            if process is not None and process.poll() is None:
                process.kill()
                process.communicate(timeout=5)
            server.shutdown()
            server.server_close()
            worker.join()


if __name__ == "__main__":
    unittest.main()
