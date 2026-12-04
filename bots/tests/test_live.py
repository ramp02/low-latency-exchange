"""
End to end against the real server jar: bots trade over TCP, the ledger is checked against the bots'
own records, then the server is killed and restarted, and the leaderboard must be unchanged.

Skipped when the jar has not been built (``mvn package``) or Java is not installed.
"""
import contextlib
import io
import json
import os
import shutil
import socket
import subprocess
import tempfile
import threading
import unittest
import urllib.request
from pathlib import Path

import run_bots

JAR = Path(__file__).resolve().parents[2] / "target" / "exchange-server.jar"


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("localhost", 0))
        return s.getsockname()[1]


@unittest.skipUnless(JAR.exists() and shutil.which("java"), "needs target/exchange-server.jar and java")
class LiveExchangeTest(unittest.TestCase):

    def setUp(self):
        self.dir = Path(tempfile.mkdtemp(prefix="exchange-live-"))
        self.order_port, self.web_port = free_port(), free_port()
        self.server = None

    def tearDown(self):
        self.stop_server()
        shutil.rmtree(self.dir, ignore_errors=True)

    def start_server(self):
        self.server = subprocess.Popen(
            ["java", "-jar", str(JAR), str(self.order_port), str(self.dir / "journal"), str(self.web_port),
             str(self.dir / "ledger.db")],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        for line in self.server.stdout:
            if line.startswith("Dashboard on"):
                break
        else:
            self.fail("server did not start")
        threading.Thread(target=self.server.stdout.read, daemon=True).start()  # keep the pipe drained

    def stop_server(self):
        """Kills the process outright, like a crash: no shutdown hook gets to flush anything."""
        if self.server is not None:
            if os.name == "nt":
                # on Windows "java" may be a launcher that starts the real JVM as a child: kill the tree
                subprocess.run(["taskkill", "/F", "/T", "/PID", str(self.server.pid)], capture_output=True)
            else:
                self.server.kill()
            self.server.wait(timeout=10)
            with contextlib.suppress(Exception):
                self.server.stdout.close()
            self.server = None

    def get(self, path):
        url = f"http://localhost:{self.web_port}{path}"
        with urllib.request.urlopen(url, timeout=5) as response:
            return json.loads(response.read())

    def test_bots_trade_and_the_ledger_survives_crashes(self):
        self.start_server()
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            code = run_bots.main(["--order-port", str(self.order_port), "--web-port", str(self.web_port),
                                  "--seconds", "6", "--seed", "3"])
        self.assertEqual(0, code, output.getvalue())
        self.assertIn("matches the ledger: yes", output.getvalue())

        board = self.get("/api/leaderboard?limit=100")["leaderboard"]
        # in a short run not every bot has traded yet: trend and mean-reversion bots need a warm-up,
        # and fundamental bots trade only once the hidden fair value is about 30 bps from the market,
        # which with seed 3 first happens about 4.5 s in, so in 6 s they trade in some runs only
        self.assertGreaterEqual(len(board), 8)
        self.assertEqual(0, sum(row["pnl"] for row in board))
        self.assertGreater(sum(row["fills"] for row in board), 200)
        names = {row["name"].split("-")[0] for row in board}
        self.assertTrue({"MarketMaker", "Noise"} <= names, names)    # these two kinds trade from the start

        # crash and restart: the ledger reopens and the journal replay adds nothing twice
        self.stop_server()
        self.start_server()
        self.assertEqual(board, self.get("/api/leaderboard?limit=100")["leaderboard"])

        # crash, throw the ledger away, restart: it is rebuilt from the journal alone
        self.stop_server()
        for suffix in ("", "-wal", "-shm"):
            (self.dir / f"ledger.db{suffix}").unlink(missing_ok=True)
        self.start_server()
        rebuilt = self.get("/api/leaderboard?limit=100")["leaderboard"]
        # participant names are not in the journal, so compare everything else
        strip = lambda rows: [{k: v for k, v in r.items() if k != "name"} for r in rows]
        self.assertEqual(strip(board), strip(rebuilt))


if __name__ == "__main__":
    unittest.main()
