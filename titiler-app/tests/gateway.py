"""The shipped ``deploy/nginx/nginx.conf``, running, with its upstreams stubbed.

A gateway rule is only tested honestly by running the file that ships, under the
nginx that ships. Each suite says what Django and Titiler answer, as small
nginx configs; everything else is the real thing.
"""

import os
import re
import socket
import subprocess
import time
from contextlib import contextmanager
from pathlib import Path

import httpx
import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
NGINX_CONF = REPO_ROOT / "deploy/nginx/nginx.conf"
COMPOSE_FILE = REPO_ROOT / "docker-compose.yml"

#: The gateway's own upstream names, as ``deploy/nginx/nginx.conf`` spells
#: them. The stubs answer to these as network aliases, so the config under test
#: needs no rewriting to find them.
DJANGO_HOST = "georiva"
TITILER_HOST = "georiva-titiler-app"
MARTIN_HOST = "georiva-martin"


def _run(*argv):
    return subprocess.run(argv, capture_output=True, text=True, timeout=120)


def _free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def _proxy_image():
    """The nginx the instance actually ships, read from ``docker-compose.yml``.

    Pinned there and not here: a gateway tested on a different nginx than it
    runs on would prove nothing about it.
    """
    match = re.search(
        r"georiva-web-proxy:\s*\n\s*image:\s*(\S+)",
        COMPOSE_FILE.read_text(),
    )
    assert match, "could not find the web proxy's image in docker-compose.yml"
    return match.group(1)


@contextmanager
def running_gateway(root, django_stub, titiler_stub, martin_stub=None):
    """The gateway's base URL, with the nginx configs given as its upstreams.

    Martin is started only for a suite that gives its stub. Skips, not fails, where Docker is unavailable.
    """
    if _run("docker", "info").returncode != 0:
        pytest.skip("Docker unavailable — the gateway can only be run, not parsed")

    image = _proxy_image()
    if _run("docker", "image", "inspect", image).returncode != 0:
        pull = _run("docker", "pull", image)
        if pull.returncode != 0:
            pytest.skip(f"could not obtain {image}: {pull.stderr.strip()}")

    (root / "django.conf").write_text(django_stub)
    (root / "titiler.conf").write_text(titiler_stub)

    port = _free_port()
    tag = f"georiva-gateway-{os.getpid()}-{port}"
    network = f"{tag}-net"
    containers = [f"{tag}-django", f"{tag}-titiler", f"{tag}-proxy"]
    if martin_stub is not None:
        (root / "martin.conf").write_text(martin_stub)
        containers.append(f"{tag}-martin")

    def start(name, conf, *options):
        mount = f"{conf}:/etc/nginx/nginx.conf:ro"
        started = _run(
            "docker", "run", "--rm", "-d", "--name", name, "--network", network, *options, "-v", mount, image
        )
        assert started.returncode == 0, started.stderr

    try:
        _run("docker", "network", "create", network)
        start(containers[0], root / "django.conf", "--network-alias", DJANGO_HOST)
        start(containers[1], root / "titiler.conf", "--network-alias", TITILER_HOST)
        if martin_stub is not None:
            start(containers[3], root / "martin.conf", "--network-alias", MARTIN_HOST)
        start(containers[2], NGINX_CONF, "-p", f"127.0.0.1:{port}:80")

        base_url = f"http://127.0.0.1:{port}"
        deadline = time.monotonic() + 30
        while True:
            try:
                httpx.get(f"{base_url}/titiler/ready/wmts", timeout=2)
                break
            except httpx.HTTPError:
                if time.monotonic() > deadline:
                    logs = _run("docker", "logs", containers[2])
                    raise AssertionError(f"gateway never came up: {logs.stderr}") from None
                time.sleep(0.2)
        yield base_url
    finally:
        _run("docker", "rm", "-f", *containers)
        _run("docker", "network", "rm", network)
