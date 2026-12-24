"""FTPFetchStrategy against a local FTP server (#1076): one broken transfer costs
one file, and the data connection is opened the way the config says."""

import socket
import socketserver
import tempfile
import threading
from pathlib import Path

from django.test import SimpleTestCase

from georiva.sources.fetch import FailureScope, FileRequest, FTPFetchStrategy

BODY = b"GRIB" * 1000


class _Session(socketserver.StreamRequestHandler):
    """One control connection. A path starting `/stall` opens its data connection and
    sends nothing until the client gives up; `/busy` is refused for now, `/missing` for good."""

    def reply(self, line):
        self.wfile.write(line.encode() + b"\r\n")

    def handle(self):
        self.server.logins += 1
        self.server.sessions.append(self.connection)
        self.reply("220 ready")
        try:
            while line := self.rfile.readline().decode().strip():
                command, _, argument = line.partition(" ")
                self.server.commands.append(command)
                if command == "QUIT":
                    self.reply("221 bye")
                    return
                getattr(self, f"do_{command}", lambda _: self.reply("200 ok"))(argument)
        except OSError:
            pass

    def do_USER(self, _):
        self.reply("331 password")

    def do_PASS(self, _):
        self.reply("230 in")

    def do_PASV(self, _):
        listener = socket.create_server(("127.0.0.1", 0))
        high, low = divmod(listener.getsockname()[1], 256)
        self.reply(f"227 passive (127,0,0,1,{high},{low})")
        self.open_data = lambda: listener.accept()[0]

    def do_PORT(self, argument):
        *host, high, low = argument.split(",")
        address = (".".join(host), int(high) * 256 + int(low))
        self.reply("200 ok")
        self.open_data = lambda: socket.create_connection(address, timeout=5)

    def do_RETR(self, path):
        if path.startswith("/missing"):
            return self.reply("550 no such file")
        if path.startswith("/busy"):
            return self.reply("450 try later")
        with self.open_data() as data:
            self.reply("150 sending")
            if path.startswith("/stall"):
                data.recv(1)  # returns when the client hangs up
                return self.reply("426 aborted")
            data.sendall(BODY)
        self.reply("226 done")


class _Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True
    block_on_close = False


class FTPServerTests(SimpleTestCase):
    def setUp(self):
        self.server = _Server(("127.0.0.1", 0), _Session)
        self.server.logins = 0
        self.server.commands = []
        self.server.sessions = []
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_server)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)

    def stop_server(self):
        self.server.shutdown()
        self.server.server_close()

    def connected(self, **config):
        port = self.server.server_address[1]
        strategy = FTPFetchStrategy(
            {"host": "127.0.0.1", "port": port, "username": "u", "password": "p", "timeout": 0.5, **config}
        )
        strategy.connect()
        self.addCleanup(strategy.disconnect)
        return strategy

    def fetch(self, strategy, remote_path):
        request = FileRequest(identifier="f", filename="f", params={"remote_path": remote_path})
        return strategy.fetch(request, self.tmp / "f")

    def test_the_files_after_a_transfer_that_stalled_are_fetched(self):
        strategy = self.connected()

        stalled = self.fetch(strategy, "/stall.grib")
        after = [self.fetch(strategy, f"/{n}.grib") for n in range(3)]

        self.assertEqual(stalled.failure_scope, FailureScope.TRANSIENT)
        self.assertEqual([r.error for r in after], [None] * 3)
        self.assertEqual((self.tmp / "f").read_bytes(), BODY)
        self.assertEqual(self.server.logins, 2)

    def test_a_file_the_server_does_not_have_keeps_the_connection(self):
        strategy = self.connected()

        missing = self.fetch(strategy, "/missing.grib")
        after = self.fetch(strategy, "/a.grib")

        self.assertEqual(missing.failure_scope, FailureScope.FILE)
        self.assertTrue(after.success, after.error)
        self.assertEqual(self.server.logins, 1)

    def test_a_source_gone_after_a_broken_transfer_is_reported_as_gone(self):
        strategy = self.connected()
        self.fetch(strategy, "/stall.grib")
        self.stop_server()

        after = self.fetch(strategy, "/a.grib")

        self.assertEqual(after.failure_scope, FailureScope.SOURCE)
        self.assertIn("refused", after.error)

    def _data_commands(self, **config):
        result = self.fetch(self.connected(**config), "/a.grib")
        self.assertTrue(result.success, result.error)
        return [c for c in self.server.commands if c in ("PASV", "PORT")]

    def test_passive_mode_is_the_default(self):
        self.assertEqual(self._data_commands(), ["PASV"])

    def test_passive_mode_can_be_turned_off(self):
        self.assertEqual(self._data_commands(passive_mode=False), ["PORT"])
