"""End-to-end check-in against a real Python aw-server; run after `cargo build`.

The Qt bundle ships aw-server (Python), whose query2 parser and routes differ
from aw-server-rust (ActivityWatch/aw-notify#17). Skipped unless an `aw-server`
executable is on PATH or AW_SERVER_BIN points at one.
Set AW_NOTIFY_BIN to test a binary outside target/debug/aw-notify.
"""

import json
import os
import re
import shutil
import socket
import subprocess
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from http.client import HTTPConnection
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BINARY = Path(os.environ.get("AW_NOTIFY_BIN", ROOT / "target/debug/aw-notify"))
AW_SERVER = os.environ.get("AW_SERVER_BIN") or shutil.which("aw-server")


def unused_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


@unittest.skipUnless(AW_SERVER, "Python aw-server not installed")
class PythonServerCheckin(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        home = self.temp.name
        self.env = dict(
            os.environ,
            HOME=home,
            XDG_DATA_HOME=f"{home}/data",
            XDG_CONFIG_HOME=f"{home}/config",
            XDG_CACHE_HOME=f"{home}/cache",
        )
        self.port = unused_port()
        server = subprocess.Popen(
            [AW_SERVER, "--testing", "--port", str(self.port)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
            env=self.env,
        )
        self.addCleanup(self.stop, server)
        deadline = time.monotonic() + 60
        while True:
            try:
                self.request("GET", "/api/0/info")
                break
            except OSError:
                if server.poll() is not None:
                    self.fail(f"aw-server exited: {server.stderr.read()}")
                if time.monotonic() > deadline:
                    self.fail("aw-server did not answer within 60s")
                time.sleep(0.2)

    @staticmethod
    def stop(process):
        if process.poll() is None:
            process.terminate()
        process.communicate(timeout=10)

    def request(self, method, path, body=None):
        conn = HTTPConnection("127.0.0.1", self.port, timeout=10)
        try:
            conn.request(
                method,
                path,
                None if body is None else json.dumps(body),
                {"Content-Type": "application/json"},
            )
            response = conn.getresponse()
            data = response.read()
        finally:
            conn.close()
        self.assertLess(response.status, 400, f"{method} {path}: {data!r}")
        return data

    def assert_checkin_minutes(self, category):
        """Seed 25 minutes of vim, run a check-in and assert CATEGORY's minutes
        match what aw-notify's logical day should count."""
        # aw-notify looks the buckets up by gethostname(), as the watchers do.
        host = socket.gethostname()
        # The event ends now, so part of it is always inside aw-notify's "today",
        # whatever the time of day the test runs at.
        duration = 1500
        end = datetime.now(timezone.utc)
        start = end - timedelta(seconds=duration)
        for kind, data in (
            ("window", {"app": "vim", "title": "main.rs"}),
            ("afk", {"status": "not-afk"}),
        ):
            bucket = f"aw-watcher-{kind}_{host}"
            self.request(
                "POST",
                f"/api/0/buckets/{bucket}",
                {"client": "test", "type": kind, "hostname": host},
            )
            event = {"timestamp": start.isoformat(), "duration": duration, "data": data}
            self.request("POST", f"/api/0/buckets/{bucket}/events", [event])
        self.request("POST", "/api/0/settings/aw-notify", {"enabled": True})

        result = subprocess.run(
            [str(BINARY), "--output-only", "--port", str(self.port), "checkin"],
            capture_output=True,
            text=True,
            env=self.env,
            timeout=60,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        messages = [json.loads(line) for line in result.stdout.splitlines() if line]
        self.assertEqual(len(messages), 1, result.stdout)
        self.assertEqual(messages[0]["title"], "Time today")
        match = re.search(re.escape(category) + r": (\d+)m", messages[0]["message"])
        self.assertTrue(match, messages[0]["message"])
        # aw-notify's logical day starts at 04:00 local (src/scheduling.rs
        # TIME_OFFSET), so the part of the event before that boundary is not counted.
        local_end = end.astimezone()
        day_start = local_end.replace(hour=4, minute=0, second=0, microsecond=0)
        if local_end < day_start:
            day_start -= timedelta(days=1)
        overlap = end - max(start, day_start.astimezone(timezone.utc))
        expected = min(25, int(overlap.total_seconds() // 60))
        self.assertLessEqual(
            abs(int(match.group(1)) - expected),
            1,
            f"expected {category}: {expected}m (day starts {day_start.isoformat()}), "
            f"got {messages[0]['message']!r}",
        )

    def test_checkin_reports_todays_time(self):
        # vim falls under the default Work > Programming category.
        self.assert_checkin_minutes("Work")

    def test_checkin_with_quotes_in_category_rules(self):
        # A `"` in a category name or regex used to reach the query unescaped,
        # and both aw-servers rejected the query with 400 (aw-notify#17,
        # fixed in aw-server-rust#963).
        category = 'Say "hi"'
        rule = {"type": "regex", "regex": 'vi"?m', "ignore_case": True}
        self.request(
            "POST",
            "/api/0/settings/classes",
            [{"id": 1, "name": [category], "rule": rule}],
        )
        self.assert_checkin_minutes(category)


if __name__ == "__main__":
    unittest.main()
