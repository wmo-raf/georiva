"""FTPFetchStrategy over SFTP, against a real SSH server in this process (#1076)."""

import io
import shutil
import socket
import tempfile
import threading
import time
from pathlib import Path

import paramiko
from django.test import SimpleTestCase

from georiva.sources.fetch import FailureScope, FileRequest, FTPFetchStrategy

BODY = b"GRIB" * 50_000
SERVER_KEY = paramiko.RSAKey.generate(2048)
OTHER_SERVER_KEY = paramiko.ECDSAKey.generate()
USER_KEY = paramiko.ECDSAKey.generate()


def public_line(key):
    return f"{key.get_name()} {key.get_base64()}"


def private_text(key):
    text = io.StringIO()
    key.write_private_key(text)
    return text.getvalue()


class _Login(paramiko.ServerInterface):
    def __init__(self, server):
        self.server = server

    def get_allowed_auths(self, username):
        return "password,publickey"

    def check_auth_password(self, username, password):
        self.server.passwords.append(password)
        return paramiko.AUTH_SUCCESSFUL if password == "secret" else paramiko.AUTH_FAILED

    def check_auth_publickey(self, username, key):
        return paramiko.AUTH_SUCCESSFUL if key == USER_KEY else paramiko.AUTH_FAILED

    def check_channel_request(self, kind, chanid):
        return paramiko.OPEN_SUCCEEDED

    def check_channel_subsystem_request(self, channel, name):
        if self.server.never_starts_sftp:
            self.server.released.wait(10)
        return super().check_channel_subsystem_request(channel, name)


class _Handle(paramiko.SFTPHandle):
    def read(self, offset, length):
        return BODY[offset : offset + length]


class _Files(paramiko.SFTPServerInterface):
    def __init__(self, login, *args, **kwargs):
        self.server = login.server
        super().__init__(login, *args, **kwargs)

    def stat(self, path):
        if path == "/missing":
            return paramiko.SFTP_NO_SUCH_FILE
        if path == "/forbidden":
            return paramiko.SFTP_PERMISSION_DENIED
        if path == "/stall":
            self.server.released.wait(10)
        attributes = paramiko.SFTPAttributes()
        attributes.st_size = len(BODY)
        return attributes

    def open(self, path, flags, attr):
        return _Handle(flags)


class SFTPServer:
    def __init__(self):
        self.never_starts_sftp = False
        self.released = threading.Event()  # lets go of whatever is being held up
        self.passwords = []
        self.logins = 0
        self.transports = []
        self.socket = socket.create_server(("127.0.0.1", 0))
        self.port = self.socket.getsockname()[1]
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self):
        while True:
            try:
                connection, _ = self.socket.accept()
            except OSError:
                return
            self.logins += 1
            transport = paramiko.Transport(connection)
            transport.add_server_key(SERVER_KEY)
            transport.add_server_key(OTHER_SERVER_KEY)
            transport.set_subsystem_handler("sftp", paramiko.SFTPServer, _Files)
            self.transports.append(transport)
            transport.start_server(event=threading.Event(), server=_Login(self))

    def stop(self):
        self.released.set()
        self.socket.shutdown(socket.SHUT_RDWR)
        self.socket.close()
        for transport in self.transports:
            transport.close()


class SFTPTests(SimpleTestCase):
    def setUp(self):
        self.server = SFTPServer()
        self.addCleanup(self.server.released.set)
        self.addCleanup(lambda: self.server.socket.fileno() != -1 and self.server.stop())
        tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, tmp)
        self.tmp = Path(tmp)

    def strategy(self, **config):
        return FTPFetchStrategy(
            {
                "protocol": "sftp",
                "host": "127.0.0.1",
                "port": self.server.port,
                "username": "u",
                "password": "secret",
                "host_key": public_line(SERVER_KEY),
                "timeout": 5,
                **config,
            }
        )

    def connected(self, **config):
        strategy = self.strategy(**config)
        self.addCleanup(strategy.disconnect)
        strategy.connect()
        return strategy

    def fetch(self, strategy, remote_path="/f.grib"):
        request = FileRequest(identifier="f", filename="f", params={"remote_path": remote_path})
        return strategy.fetch(request, self.tmp / "f")

    def assertFetches(self, strategy):
        result = self.fetch(strategy)
        self.assertTrue(result.success, result.error)
        self.assertEqual((self.tmp / "f").read_bytes(), BODY)
        self.assertEqual(result.bytes_transferred, len(BODY))

    def test_a_file_is_fetched_with_a_password(self):
        self.assertFetches(self.connected())

    def test_a_file_is_fetched_with_a_private_key(self):
        self.assertFetches(self.connected(password=None, private_key=private_text(USER_KEY)))

    def test_a_private_key_that_cannot_be_read_says_so(self):
        encrypted = io.StringIO()
        USER_KEY.write_private_key(encrypted, password="p")
        for text, message in (("nonsense", "not an Ed25519"), (encrypted.getvalue(), "encrypted")):
            with self.assertRaisesRegex(ValueError, message):
                self.connected(private_key=text)

    def test_wrong_credentials_are_refused_and_leave_no_connection(self):
        threads = threading.active_count()

        with self.assertRaises(paramiko.AuthenticationException):
            self.connected(password="wrong")

        self.server.stop()
        deadline = time.monotonic() + 5
        while threading.active_count() > threads and time.monotonic() < deadline:
            time.sleep(0.05)
        self.assertLessEqual(threading.active_count(), threads)

    # Host key

    def test_any_of_the_servers_keys_may_be_the_configured_one(self):
        for key in (SERVER_KEY, OTHER_SERVER_KEY):
            self.assertFetches(self.connected(host_key=public_line(key)))

    def test_the_host_key_may_be_pasted_from_ssh_keyscan(self):
        keys = (paramiko.ECDSAKey.generate(bits=384), SERVER_KEY)
        lines = "\n".join(f"[127.0.0.1]:22 {public_line(key)} a comment" for key in keys)

        self.assertFetches(self.connected(host_key=f"# 127.0.0.1:22 SSH-2.0\n{lines}\n"))

    def test_another_servers_key_is_refused_before_the_password_is_sent(self):
        with self.assertRaisesRegex(Exception, "not the configured one"):
            self.connected(host_key=public_line(paramiko.RSAKey.generate(2048)))

        self.assertEqual(self.server.passwords, [])

    def test_with_no_host_key_the_error_gives_the_one_to_check_and_sends_no_password(self):
        with self.assertRaisesRegex(Exception, "No host_key configured") as refused:
            self.connected(host_key=None)

        offered = [public_line(k) for k in (SERVER_KEY, OTHER_SERVER_KEY) if public_line(k) in str(refused.exception)]
        self.assertEqual(len(offered), 1)
        self.assertEqual(self.server.passwords, [])
        self.assertFetches(self.connected(host_key=offered[0]))

    def test_the_check_can_be_turned_off(self):
        self.assertFetches(self.connected(host_key=None, verify_host_key=False))

    def test_a_host_key_that_is_not_one_says_so(self):
        for text in ("SHA256:abcdef", "ssh-rsa", "ssh-rsa !!!!", f"@revoked h {public_line(SERVER_KEY)}"):
            with self.assertRaisesRegex(ValueError, "not a public host key"):
                self.connected(host_key=text)

    # Failures

    def test_a_file_the_server_will_not_give_is_that_files_problem_and_keeps_the_connection(self):
        strategy = self.connected()

        for path in ("/missing", "/forbidden"):
            self.assertEqual(self.fetch(strategy, path).failure_scope, FailureScope.FILE)

        self.assertFetches(strategy)
        self.assertEqual(self.server.logins, 1)

    def test_a_server_gone_silent_costs_one_file_and_no_more_than_the_timeout(self):
        strategy = self.connected(timeout=0.5)

        started = time.monotonic()
        result = self.fetch(strategy, "/stall")

        self.assertLess(time.monotonic() - started, 4)
        self.assertEqual(result.failure_scope, FailureScope.TRANSIENT)
        self.assertTrue(result.error)
        self.assertFetches(strategy)

    def test_a_server_that_never_starts_sftp_is_given_up_on(self):
        self.server.never_starts_sftp = True

        started = time.monotonic()
        with self.assertRaisesRegex(paramiko.SSHException, "did not start SFTP"):
            self.connected(timeout=0.5)

        self.assertLess(time.monotonic() - started, 4)

    def test_a_server_that_never_answers_at_all_is_given_up_on(self):
        with socket.create_server(("127.0.0.1", 0)) as silent:
            started = time.monotonic()
            with self.assertRaises(Exception):  # noqa: B017 - whichever paramiko gives
                self.connected(port=silent.getsockname()[1], timeout=0.5)

        self.assertLess(time.monotonic() - started, 4)

    def test_a_server_gone_between_files_is_the_sources_failure(self):
        strategy = self.connected(timeout=0.5)
        self.fetch(strategy, "/stall")
        self.server.stop()

        self.assertEqual(self.fetch(strategy).failure_scope, FailureScope.SOURCE)

    def test_a_file_past_its_time_limit_costs_one_file(self):
        strategy = self.connected(max_file_seconds=100)
        ticks = iter([0, 200])
        strategy.clock = lambda: next(ticks, 0)

        self.assertEqual(self.fetch(strategy).failure_scope, FailureScope.TRANSIENT)

        self.assertFetches(strategy)
        self.assertEqual(self.server.logins, 2)
