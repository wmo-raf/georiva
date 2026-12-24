"""
GeoRiva FTP Fetch Strategy

For downloads over FTP, FTPS and SFTP
"""

import base64
import errno
import ftplib
import io
import socket
import threading
import time
from pathlib import Path

from .base import BaseFetchStrategy, FailureScope, FetchMode, FetchResult, FileRequest


class _FileTimeout(Exception):
    """Raised from the transfer callback when a file outlasts max_file_seconds."""


class _HostKeyRefused(Exception):
    """The SFTP server's host key is not one the config trusts."""


class _HostKeyCheck:
    """The paramiko policy asked about the server's key, before any credential is sent.

    `trusted` of None accepts any server. It is asked about every server, because the
    client is given no known hosts of its own.
    """

    def __init__(self, trusted):
        self.trusted = trusted

    def missing_host_key(self, client, hostname, key):
        if self.trusted is None or key in self.trusted:
            return
        offered = f"{key.get_name()} {key.get_base64()} ({key.fingerprint})"
        if self.trusted:
            raise _HostKeyRefused(f"Host key of {hostname} is not the configured one. It offered {offered}")
        raise _HostKeyRefused(
            f"No host_key configured for {hostname}. Check with its operator that this is its key, "
            f"and set host_key to it: {offered}"
        )


class FTPFetchStrategy(BaseFetchStrategy):
    """
    Fetch strategy for FTP/SFTP/FTPS.

    Wraps your existing FTP loader logic into the new architecture.
    """

    type = "ftp"
    label = "FTP/SFTP/FTPS"
    whole_file_param = "remote_path"

    def __init__(self, config: dict):
        """
        Initialize FTP fetch strategy.

        Config options:
            protocol: 'ftp', 'ftps', or 'sftp'
            host: Server hostname
            port: Server port (default: 21 for FTP, 22 for SFTP)
            username: Login username
            password: Login password
            private_key: SSH private key, the unencrypted text of it, in place of
                a password (for SFTP)
            host_key: The server's public host key, as `ssh-keyscan` or a
                known_hosts file gives it; several, one a line (for SFTP)
            verify_host_key: Refuse a server whose key is not host_key
                (default: True). False trusts whoever answers (for SFTP)
            passive_mode: Use passive mode (default: True)
            timeout: Seconds of silence allowed, connecting and transferring
                (default: 30)
            max_file_seconds: Wall-clock limit for one file (default: 900)
        """
        super().__init__(config)

        self.protocol = config.get("protocol", "ftp")
        self.host = config["host"]
        self.port = config.get("port", 22 if self.protocol == "sftp" else 21)
        self.username = config.get("username")
        self.password = config.get("password")
        self.private_key = config.get("private_key")
        self.host_key = config.get("host_key")
        self.verify_host_key = config.get("verify_host_key", True)
        self.passive_mode = config.get("passive_mode", True)
        self.timeout = config.get("timeout", 30)

        self._connection = None
        self._ssh = None
        self._sftp = None

    @property
    def mode(self) -> FetchMode:
        return FetchMode.SYNC

    def connect(self) -> None:
        """Establish FTP/SFTP connection."""
        if self.protocol == "sftp":
            self._connect_sftp()
        else:
            self._connect_ftp()

    def _connect_ftp(self) -> None:
        """Connect via FTP/FTPS."""
        connection = ftplib.FTP_TLS() if self.protocol == "ftps" else ftplib.FTP()
        try:
            connection.connect(host=self.host, port=self.port, timeout=self.timeout)

            if self.username:
                connection.login(self.username, self.password or "")
            else:
                connection.login()

            if self.protocol == "ftps":
                connection.prot_p()

            connection.set_pasv(self.passive_mode)
        except Exception:
            connection.close()
            raise

        self._connection = connection
        self.logger.info(f"Connected to {self.host}")

    def _connect_sftp(self) -> None:
        """Connect via SFTP."""
        import paramiko

        trusted = _parse_host_keys(self.host_key) if self.verify_host_key else None
        credentials = (
            {"pkey": _parse_private_key(self.private_key)} if self.private_key else {"password": self.password}
        )

        ssh = paramiko.SSHClient()
        ssh.set_missing_host_key_policy(_HostKeyCheck(trusted))
        try:
            ssh.connect(
                hostname=self.host,
                port=self.port,
                username=self.username,
                # Only what the config gives, never a key found on this machine.
                allow_agent=False,
                look_for_keys=False,
                timeout=self.timeout,
                banner_timeout=self.timeout,
                auth_timeout=self.timeout,
                channel_timeout=self.timeout,
                disabled_algorithms={"keys": _other_key_algorithms(trusted)} if trusted else None,
                **credentials,
            )
            self._sftp = self._open_sftp(ssh)
        except Exception:
            ssh.close()
            raise

        self._ssh = ssh
        self.logger.info(f"Connected to {self.host} via SFTP")

    def _open_sftp(self, ssh):
        """`SSHClient.open_sftp`, with a limit on every wait."""
        import paramiko

        transport = ssh.get_transport()
        channel = transport.open_session()
        # Bounds each read of every later request too.
        channel.settimeout(self.timeout)
        # paramiko waits without limit for the answer to this one, unless the
        # connection closes.
        limit = threading.Timer(self.timeout, transport.close)
        limit.daemon = True
        limit.start()
        try:
            channel.invoke_subsystem("sftp")
        except (paramiko.SSHException, EOFError) as e:
            raise paramiko.SSHException(f"{self.host} did not start SFTP: {_describe(e)}") from e
        finally:
            limit.cancel()
        return paramiko.SFTPClient(channel)

    def disconnect(self) -> None:
        """Close connection."""
        if self._sftp:
            self._sftp.close()
            self._sftp = None

        if self._ssh:
            self._ssh.close()
            self._ssh = None

        if self._connection:
            try:
                self._connection.quit()
            except Exception:
                self._connection.close()
            self._connection = None

    def _reset_connection(self) -> None:
        """Drop the connection without a goodbye; the next fetch opens another."""
        connection, ssh = self._connection, self._ssh
        self._connection = self._ssh = self._sftp = None
        for dropped in (connection, ssh):
            try:
                if dropped:
                    dropped.close()
            except Exception as e:
                self.logger.debug(f"Error closing a broken connection: {e}")

    def fetch(self, request: FileRequest, local_path: Path) -> FetchResult:
        """Download file via FTP/SFTP. A failed result carries its failure scope (#477)."""
        result = FetchResult(request=request, local_path=local_path)

        remote_path = request.params.get("remote_path")
        if not remote_path:
            return result.fail("Missing remote_path in params", FailureScope.FILE)

        # Open the local file on its own first, so a failure here is plainly ours.
        try:
            local_path.parent.mkdir(parents=True, exist_ok=True)
            local_file = open(local_path, "wb")
        except OSError as e:
            self.logger.error(f"Cannot write {local_path}: {e}")
            return result.fail(f"IO error writing file: {e}", FailureScope.SOURCE)

        start_time = time.time()
        deadline = self.clock() + self.max_file_seconds

        def check_deadline() -> None:
            if self.clock() > deadline:
                raise _FileTimeout()

        def write(data: bytes) -> None:
            check_deadline()
            local_file.write(data)

        try:
            with local_file:
                if not (self._connection or self._sftp):
                    self.connect()
                if self.protocol == "sftp":
                    self._sftp.getfo(remote_path, local_file, callback=lambda done, total: check_deadline())
                else:
                    self._connection.retrbinary(f"RETR {remote_path}", write)

            result.success = True
            result.status = "complete"
            result.bytes_transferred = local_path.stat().st_size
            result.duration_seconds = time.time() - start_time

        except _FileTimeout:
            local_path.unlink(missing_ok=True)
            self.logger.error(f"FTP download of {remote_path} exceeded {self.max_file_seconds}s")
            # The connection is mid-transfer and unusable for the next file.
            self._reset_connection()
            result.fail(self.file_timeout_error(), FailureScope.TRANSIENT)

        except Exception as e:
            error, scope = _describe(e), _classify_error(e, sftp=self.protocol == "sftp")
            self.logger.error(f"FTP download of {remote_path} failed: {error}")
            if scope != FailureScope.FILE:
                # Only a plain refusal of this file is sure to leave the connection
                # in step. After anything else a reply may still be on its way, and
                # every later file would read the answer to the one before it.
                self._reset_connection()
            result.fail(error, scope)

        return result


_RSA_ALGORITHMS = ("rsa-sha2-512", "rsa-sha2-256")
_KEY_ALGORITHMS = {
    "ssh-ed25519": ("ssh-ed25519",),
    "ecdsa-sha2-nistp256": ("ecdsa-sha2-nistp256",),
    "ecdsa-sha2-nistp384": ("ecdsa-sha2-nistp384",),
    "ecdsa-sha2-nistp521": ("ecdsa-sha2-nistp521",),
    "ssh-rsa": _RSA_ALGORITHMS,
}


def _parse_host_keys(text: str | None) -> list:
    """The public keys in `text`, one a line: `[hosts] type base64 [comment]`."""
    import paramiko

    keys = []
    for line in (text or "").splitlines():
        words = line.split("#", 1)[0].split()
        if not words:
            continue
        try:
            if words[0].startswith("@"):  # known_hosts' @revoked, @cert-authority
                raise ValueError("markers are not supported")
            at = next(i for i, word in enumerate(words) if word in _KEY_ALGORITHMS)
            keys.append(paramiko.PKey.from_type_string(words[at], base64.b64decode(words[at + 1], validate=True)))
        except Exception as e:
            raise ValueError(f"host_key has a line that is not a public host key: {line.strip()!r}") from e
    return keys


def _other_key_algorithms(keys) -> list[str]:
    """The host key algorithms none of `keys` can answer to. A server has a key of
    each kind and offers one: left on, it might offer one we were not given."""
    ours = {key.get_name() for key in keys}
    return [name for kind, names in _KEY_ALGORITHMS.items() if kind not in ours for name in names]


def _parse_private_key(text: str):
    import paramiko

    for key_class in (paramiko.Ed25519Key, paramiko.ECDSAKey, paramiko.RSAKey):
        try:
            return key_class.from_private_key(io.StringIO(text))
        except paramiko.PasswordRequiredException as e:
            raise ValueError("private_key is encrypted; give it without a passphrase") from e
        except Exception:
            continue
    raise ValueError("private_key is not an Ed25519, ECDSA or RSA private key")


def _describe(exc: BaseException) -> str:
    """What went wrong, for an exception that may carry no text (a timeout, an EOF)."""
    return str(exc) or type(exc).__name__


# Login refused, or an account needed: the server will not serve us at all.
_FTP_REFUSED_REPLIES = ("530", "332")
# Our side cannot take the bytes: every file after this one would fail too.
_LOCAL_STORAGE_ERRNOS = {errno.ENOSPC, errno.EDQUOT, errno.EROFS}


def _classify_error(exc: BaseException, sftp: bool = False) -> FailureScope:
    """The failure scope of an exception raised while transferring one file."""
    if sftp and (scope := _classify_sftp_error(exc)):
        return scope
    if isinstance(exc, ftplib.error_perm):
        return FailureScope.SOURCE if str(exc)[:3] in _FTP_REFUSED_REPLIES else FailureScope.FILE
    if isinstance(exc, (socket.gaierror, ConnectionRefusedError, _HostKeyRefused)):
        return FailureScope.SOURCE
    if isinstance(exc, OSError) and exc.errno in _LOCAL_STORAGE_ERRNOS:
        return FailureScope.SOURCE
    # Timeouts, dropped connections, 4xx replies (error_temp) and anything else
    # unrecognised: ambiguous.
    return FailureScope.TRANSIENT


def _classify_sftp_error(exc: BaseException) -> FailureScope | None:
    """The failure scope of what only SFTP raises, or None."""
    import paramiko
    from paramiko.ssh_exception import IncompatiblePeer, NoValidConnectionsError

    # Refused or unreachable, at every address; the login; nothing in common to speak.
    if isinstance(exc, (NoValidConnectionsError, paramiko.AuthenticationException, IncompatiblePeer)):
        return FailureScope.SOURCE
    # The server's "no such file" and "permission denied", as FTP's 550 is.
    if isinstance(exc, OSError) and exc.errno in (errno.ENOENT, errno.EACCES):
        return FailureScope.FILE
    return None
