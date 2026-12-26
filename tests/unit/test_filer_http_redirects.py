"""Tests of the redirects and the `.netrc` credentials of HTTP(S) transfers.

`requests` runs up to its adapter, which is replaced: the tests see the
requests as they would be sent, with their headers and proxies.
"""

import base64
from collections.abc import Iterator
import io
import itertools
import logging
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from requests import PreparedRequest, Response

from tesk_core.filer import (
    FTPTransput,
    HTTPTransput,
    Type,
    http_host_allowed,
    log_invalid_hosts,
    log_unused_netrc,
    process_file,
)
from tesk_core.filer_class import Filer

CONTENT = b"the file"
NETRC = (
    "machine data.example.org login user password host-secret\n"
    "machine data.example.org:8443 login port-user password port-secret\n"
    "machine [2001:db8::1]:8443 login six password six-secret\n"
    "default login fallback password default-secret\n"
)


def basic(user: str, password: str) -> str:
    """Get the value of the header `Authorization` for Basic authentication.

    Args:
        user: The user name.
        password: The password.

    Returns:
        The value.
    """
    return "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode()


HOST_AUTH = basic("user", "host-secret")


class Web:
    """The servers of the tests, in place of the adapter of `requests`.

    Attributes:
        answers: The status and headers by URL; other URLs give 200.
        sent: The requests received.
        bodies: Their bodies.
        proxies: The proxies that they were to be sent through.
        verify: The certificates that they were to be checked against.
    """

    def __init__(self) -> None:
        """Start without redirects."""
        self.answers: dict[str, tuple[int, dict[str, str]]] = {}
        self.sent: list[PreparedRequest] = []
        self.bodies: list[bytes] = []
        self.proxies: list[Any] = []
        self.verify: list[Any] = []

    def redirect(self, status: int, *urls: str) -> None:
        """Redirect each URL to the next.

        Args:
            status: The status of the redirects.
            *urls: The URLs; the last may be relative.
        """
        for url, target in itertools.pairwise(urls):
            self.answers[url] = (status, {"Location": target})

    def send(self, request: PreparedRequest, **kwargs: Any) -> Response:
        """Receive a request.

        Args:
            request: The request.
            **kwargs: The settings of the connection.

        Returns:
            The response.
        """
        body: Any = request.body or b""
        self.bodies.append(body if isinstance(body, bytes) else body.read())
        self.sent.append(request)
        self.proxies.append(kwargs["proxies"])
        self.verify.append(kwargs["verify"])
        response = Response()
        response.request = request
        response.url = request.url or ""
        status, headers = self.answers.get(response.url, (200, {}))
        response.status_code = status
        response.headers.update(headers)
        response.raw = io.BytesIO(CONTENT if status == 200 else b"")
        return response

    @property
    def urls(self) -> list[str | None]:
        """The URLs of the requests received."""
        return [request.url for request in self.sent]

    @property
    def auth(self) -> list[str | None]:
        """The headers `Authorization` of the requests received."""
        return [request.headers.get("Authorization") for request in self.sent]


@pytest.fixture
def web() -> Iterator[Web]:
    """Replace the adapter of `requests`.

    Yields:
        The servers.
    """
    servers = Web()
    with patch("requests.adapters.HTTPAdapter.send", side_effect=servers.send):
        yield servers


@pytest.fixture(autouse=True)
def home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Set up `$HOME` with a `.netrc`, and an environment without settings.

    Args:
        tmp_path: The temporary directory of the test.
        monkeypatch: The fixture that sets the environment.

    Returns:
        The path of `$HOME`.
    """
    log_invalid_hosts.cache_clear()
    log_unused_netrc.cache_clear()
    path = tmp_path / "home"
    path.mkdir()
    (path / ".netrc").write_text(NETRC)
    (path / ".netrc").chmod(0o600)
    monkeypatch.setenv("HOME", str(path))
    for name in ("NETRC", "TESK_HTTP_HOSTS", "REQUESTS_CA_BUNDLE"):
        monkeypatch.delenv(name, raising=False)
    for name in ("http_proxy", "https_proxy", "all_proxy", "no_proxy"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.upper(), raising=False)
    return path


def download(tmp_path: Path, url: str) -> int:
    """Download a URL to the file `in`.

    Args:
        tmp_path: The directory of the file.
        url: The URL.

    Returns:
        The result of the transfer.
    """
    return HTTPTransput(str(tmp_path / "in"), url, Type.File).download()


def upload(tmp_path: Path, url: str) -> int:
    """Upload the file `out` to a URL.

    Args:
        tmp_path: The directory of the file.
        url: The URL.

    Returns:
        The result of the transfer.
    """
    (tmp_path / "out").write_bytes(CONTENT)
    return HTTPTransput(str(tmp_path / "out"), url, Type.File).upload()


# Credentials from `.netrc`


def test_default_entry_not_sent(web: Web, tmp_path: Path) -> None:
    """Test that a host gets no credentials from the `default` entry."""
    assert download(tmp_path, "https://evil.example.org/a") == 0
    assert upload(tmp_path, "https://evil.example.org/a") == 0
    assert web.auth == [None, None]


@pytest.mark.parametrize("host", ["other.example.org", "default"])
def test_default_entry_not_sent_to_listed_host(
    web: Web,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    host: str,
) -> None:
    """Test that a listed host without an entry gets no `default` entry."""
    monkeypatch.setenv("TESK_HTTP_HOSTS", host)
    assert download(tmp_path, f"https://{host}/a") == 0
    assert web.auth == [None]
    assert "no credentials for it" in caplog.text


def test_listed_host_gets_entry(
    web: Web, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that a listed host gets its credentials, for both directions."""
    monkeypatch.setenv("TESK_HTTP_HOSTS", "other.example.org, Data.example.org")
    assert download(tmp_path, "https://data.example.org/a") == 0
    assert upload(tmp_path, "https://DATA.example.org:443/a") == 0
    assert web.auth == [HOST_AUTH, HOST_AUTH]


def test_unlisted_host_entry_not_sent(
    web: Web, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that the entry of a host that isn't listed isn't sent, logged once."""
    assert download(tmp_path, "https://data.example.org/a") == 0
    assert download(tmp_path, "https://data.example.org/b") == 0
    assert web.auth == [None, None]
    assert caplog.text.count("TESK_HTTP_HOSTS") == 1
    assert "host-secret" not in caplog.text


@pytest.mark.parametrize(
    ("hosts", "url", "expected"),
    [
        # The entry for the port wins over the one for the host
        (
            "data.example.org:8443",
            "https://data.example.org:8443/a",
            basic("port-user", "port-secret"),
        ),
        ("data.example.org:9443", "https://data.example.org:9443/a", HOST_AUTH),
        (
            "[2001:db8::1]:8443",
            "https://[2001:db8::1]:8443/a",
            basic("six", "six-secret"),
        ),
    ],
)
def test_netrc_entry_of_port(
    web: Web,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    hosts: str,
    url: str,
    expected: str,
) -> None:
    """Test which entry is sent to a host with a port."""
    monkeypatch.setenv("TESK_HTTP_HOSTS", hosts)
    assert download(tmp_path, url) == 0
    assert web.auth == [expected]


@pytest.mark.parametrize(
    ("hosts", "url", "allowed"),
    [
        ("h.example.org", "https://h.example.org/a", True),
        ("https://h.example.org", "https://h.example.org/a", True),
        ("HTTP://h.example.org", "http://h.example.org/a", True),
        ("http://h.example.org:8080", "http://h.example.org:8080/a", True),
        # Without TLS only if the entry says so, whatever the port
        ("h.example.org", "http://h.example.org/a", False),
        ("h.example.org", "http://h.example.org:443/a", False),
        ("h.example.org:80", "http://h.example.org/a", False),
        ("http://h.example.org", "https://h.example.org/a", False),
        # Exact hosts and ports
        ("h.example.org", "https://h.example.org:8443/a", False),
        ("example.org", "https://h.example.org/a", False),
        ("h.example.org", "https://h.example.org.evil.org/a", False),
        # Invalid entries
        ("ftp://h.example.org", "https://h.example.org/a", False),
        ("https://", "https://h.example.org/a", False),
        ("https://h.example.org/", "https://h.example.org/a", False),
        ("*", "https://h.example.org/a", False),
        ("", "https://h.example.org/a", False),
    ],
)
def test_http_host_allowed(hosts: str, url: str, allowed: bool) -> None:
    """Test the entries of `TESK_HTTP_HOSTS`."""
    assert http_host_allowed(url, hosts) is allowed


def test_invalid_hosts_logged(
    web: Web,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Test that invalid entries are counted, not shown, in the log."""
    monkeypatch.setenv("TESK_HTTP_HOSTS", "u:pw@h.example.org,data.example.org")
    assert download(tmp_path, "https://data.example.org/a") == 0
    assert web.auth == [HOST_AUTH]
    assert "TESK_HTTP_HOSTS has 1 invalid" in caplog.text
    assert "http://" in caplog.text
    assert "pw" not in caplog.text


def test_host_of_the_connection_counts(
    web: Web, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    r"""Test that the listed host is the one that `requests` connects to.

    `urlsplit` takes what follows the `@` as the host, and `requests` what
    precedes the `\`.
    """
    monkeypatch.setenv("TESK_HTTP_HOSTS", "data.example.org")
    assert download(tmp_path, "https://evil.example.org\\@data.example.org/a") == 0
    assert web.urls == ["https://evil.example.org/%5C@data.example.org/a"]
    assert web.auth == [None]


def test_url_credentials_sent(web: Web, tmp_path: Path) -> None:
    """Test that a URL's own credentials are sent, to its origin only."""
    web.redirect(
        302,
        "https://me:my-secret@h.example.org/a",
        "/b",
        "https://other.example.org/c",
    )
    web.answers["https://me:my-secret@h.example.org/b"] = web.answers.pop("/b")
    assert download(tmp_path, "https://me:my-secret@h.example.org/a") == 0
    mine = basic("me", "my-secret")
    assert web.auth == [mine, mine, None]


def test_empty_entry_keeps_url_credentials(
    web: Web, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that an entry without credentials doesn't replace the URL's.

    The entry is set as Python 3.11 and later parse it: 3.10 refuses it.
    """
    monkeypatch.setenv("TESK_HTTP_HOSTS", "data.example.org")
    url = "https://me:my-secret@data.example.org/a"
    transfer = HTTPTransput(str(tmp_path / "in"), url, Type.File)
    assert transfer.netrc_file is not None
    transfer.netrc_file.hosts["data.example.org"] = ("", "", "")
    assert transfer.download() == 0
    assert web.auth == [basic("me", "my-secret")]


def test_without_netrc(web: Web, tmp_path: Path, home: Path) -> None:
    """Test that transfers work without a `.netrc` file."""
    (home / ".netrc").unlink()
    assert download(tmp_path, "https://data.example.org/a") == 0
    assert web.auth == [None]


def test_ftp_ignores_default_entry(home: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that FTP doesn't use the `default` entry, either."""
    for variable in ("TESK_FTP_USERNAME", "TESK_FTP_PASSWORD", "TESK_FTP_HOSTS"):
        monkeypatch.delenv(variable, raising=False)
    monkeypatch.setenv("TESK_HTTP_HOSTS", "data.example.org")
    with (
        patch("tesk_core.filer.FTP") as ftp,
        FTPTransput("/in", "ftp://ftp.example.org/a", Type.File),
    ):
        pass
    ftp.return_value.login.assert_called_once_with()


@pytest.mark.parametrize("hosts", ["data.example.org,http://h:8080", None])
def test_taskmaster_passes_hosts(
    monkeypatch: pytest.MonkeyPatch, hosts: str | None
) -> None:
    """Test that the hosts are passed to the filer, also without a secret.

    A filer image can have a `.netrc` file of its own.
    """
    if hosts is not None:
        monkeypatch.setenv("TESK_HTTP_HOSTS", hosts)
    variables = {var["name"]: var["value"] for var in Filer("name", {}).getEnv()}
    assert variables.get("TESK_HTTP_HOSTS") == hosts
    assert ("TESK_HTTP_HOSTS" in variables) is (hosts is not None)


# Redirects


@pytest.mark.parametrize("status", [301, 302, 303, 307, 308])
def test_download_redirect_within_host(
    web: Web, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: int
) -> None:
    """Test that redirects within a host are followed, with credentials."""
    monkeypatch.setenv("TESK_HTTP_HOSTS", "data.example.org")
    web.redirect(status, "https://data.example.org/a", "/b?t=1")
    assert download(tmp_path, "https://data.example.org/a") == 0
    assert web.urls == ["https://data.example.org/a", "https://data.example.org/b?t=1"]
    assert web.auth == [HOST_AUTH, HOST_AUTH]
    assert (tmp_path / "in").read_bytes() == CONTENT


@pytest.mark.parametrize(
    "target",
    [
        "https://evil.example.org/b",
        "//evil.example.org/b",
        # Another origin of the host, and one with an entry that is listed
        "https://data.example.org:9443/b",
        "https://data.example.org:8443/b",
    ],
)
@pytest.mark.parametrize("transfer", [download, upload])
def test_redirect_to_other_origin(
    web: Web,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    transfer: Any,
    target: str,
) -> None:
    """Test that redirects to other origins are followed without credentials."""
    monkeypatch.setenv("TESK_HTTP_HOSTS", "data.example.org,data.example.org:8443")
    web.redirect(307, "https://data.example.org/a", target)
    assert transfer(tmp_path, "https://data.example.org/a") == 0
    assert web.auth == [HOST_AUTH, None]


def test_redirect_back_gets_no_credentials(
    web: Web, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that other origins can't direct requests with the credentials."""
    monkeypatch.setenv("TESK_HTTP_HOSTS", "data.example.org")
    first = "https://data.example.org/a"
    back = "https://data.example.org/other"
    web.redirect(307, first, "https://evil.example.org/", back)
    assert upload(tmp_path, first) == 0
    assert web.auth == [HOST_AUTH, None, None]
    assert upload(tmp_path, "https://evil.example.org/") == 0
    assert web.auth[3:] == [None, None]


@pytest.mark.parametrize("transfer", [download, upload])
@pytest.mark.parametrize("target", ["http://h.example.org/b", "ftp://h.example.org/b"])
def test_redirect_from_https_refused(
    web: Web,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    transfer: Any,
    target: str,
) -> None:
    """Test that a redirect from HTTPS to another protocol fails."""
    web.redirect(307, "https://h.example.org/a?sig=SIGNATURE", target)
    assert transfer(tmp_path, "https://h.example.org/a?sig=SIGNATURE") == 1
    assert len(web.sent) == 1
    assert not (tmp_path / "in").exists()
    scheme = target.partition(":")[0]
    assert f"redirect from https to {scheme} for https://h.example.org/a" in caplog.text
    assert "SIGNATURE" not in caplog.text


@pytest.mark.parametrize("scheme", ["http", "https"])
def test_redirect_from_http(web: Web, tmp_path: Path, scheme: str) -> None:
    """Test that a redirect from HTTP to HTTP or HTTPS is followed."""
    web.redirect(301, "http://h.example.org/a", f"{scheme}://h.example.org/b")
    assert download(tmp_path, "http://h.example.org/a") == 0
    assert web.urls[1] == f"{scheme}://h.example.org/b"


@pytest.mark.parametrize("status", [301, 302, 303])
@pytest.mark.parametrize("content", [CONTENT, b""])
def test_upload_redirect_refused(
    web: Web,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    status: int,
    content: bytes,
) -> None:
    """Test that an upload fails if a redirect would lose the file."""
    web.redirect(status, "https://h.example.org/a", "/b")
    (tmp_path / "f").write_bytes(content)
    transfer = HTTPTransput(str(tmp_path / "f"), "https://h.example.org/a", Type.File)
    assert transfer.upload() == 1
    assert len(web.sent) == 1
    assert f"status {status}" in caplog.text


@pytest.mark.parametrize("status", [307, 308])
@pytest.mark.parametrize("content", [CONTENT, b""])
def test_upload_redirect_resends_file(
    web: Web, tmp_path: Path, status: int, content: bytes
) -> None:
    """Test that a redirected upload is sent again, with the whole file."""
    web.redirect(status, "https://h.example.org/a", "https://s.example.org/b", "/c")
    web.answers["https://s.example.org/b"] = (status, {"Location": "/c"})
    (tmp_path / "f").write_bytes(content)
    transfer = HTTPTransput(str(tmp_path / "f"), "https://h.example.org/a", Type.File)
    assert transfer.upload() == 0
    assert web.urls[2] == "https://s.example.org/c"
    assert [request.method for request in web.sent] == ["PUT"] * 3
    assert web.bodies == [content] * 3
    lengths = [request.headers["Content-Length"] for request in web.sent]
    assert lengths == [str(len(content))] * 3


@pytest.mark.parametrize(("redirects", "expected"), [(10, 0), (11, 1)])
@pytest.mark.parametrize("transfer", [download, upload])
def test_redirect_limit(
    web: Web,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    transfer: Any,
    redirects: int,
    expected: int,
) -> None:
    """Test that at most 10 redirects are followed."""
    urls = [f"https://h.example.org/{number}" for number in range(redirects + 1)]
    web.redirect(308, *urls)
    assert transfer(tmp_path, urls[0]) == expected
    assert len(web.sent) == 11
    assert ("more than 10 redirects" in caplog.text) is bool(expected)


@pytest.mark.parametrize("target", ["https://[bad", "https://h:99999/", "/caf\xe9"])
def test_redirect_to_invalid_url(
    web: Web, tmp_path: Path, caplog: pytest.LogCaptureFixture, target: str
) -> None:
    """Test that a redirect to an invalid URL fails the transfer."""
    web.redirect(302, "https://h.example.org/a", target)
    assert download(tmp_path, "https://h.example.org/a") == 1
    assert "InvalidURL for https://h.example.org/a" in caplog.text


def test_redirect_status_without_location(
    web: Web, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that a redirect without a target fails with its status."""
    web.answers["https://h.example.org/a"] = (302, {})
    assert download(tmp_path, "https://h.example.org/a") == 1
    assert "Got status code: 302" in caplog.text


def test_error_after_redirect_redacted(
    web: Web,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Test that error bodies hide the credentials and redirects' queries."""
    monkeypatch.setenv("TESK_HTTP_HOSTS", "data.example.org")
    caplog.set_level(logging.DEBUG)
    first = "https://data.example.org/a"
    second = "https://u:url-secret@s.example.org/b?sig=SIGNATURE1"
    third = "https://s.example.org/c?sig=SIGNATURE2"
    web.redirect(307, first, second, third)
    web.answers[third] = (403, {})
    body = f"host-secret {HOST_AUTH} url-secret SIGNATURE1 SIGNATURE2 {second}"
    with patch("tesk_core.filer.error_body", return_value=body):
        assert download(tmp_path, first) == 1
    assert "Response body: <redacted>" in caplog.text
    secrets = ("host-secret", HOST_AUTH[6:], "url-secret", "SIGNATURE")
    assert not [secret for secret in secrets if secret in caplog.text]


# Settings from the environment


def test_environment_applies(
    web: Web, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that proxies, exceptions from them, and CA bundles still apply."""
    monkeypatch.setenv("HTTPS_PROXY", "http://proxy.example.org:3128")
    monkeypatch.setenv("NO_PROXY", "direct.example.org")
    monkeypatch.setenv("REQUESTS_CA_BUNDLE", "/ca.pem")
    web.redirect(307, "https://h.example.org/a", "https://direct.example.org/b")
    assert upload(tmp_path, "https://h.example.org/a") == 0
    assert web.proxies[0]["https"] == "http://proxy.example.org:3128"
    assert "https" not in web.proxies[1]
    assert web.verify == ["/ca.pem", "/ca.pem"]


@patch("tesk_core.path.TASK_PATH_PREFIX", "/")
def test_process_file_redirected_output_fails(web: Web, tmp_path: Path) -> None:
    """Test that an output of a task fails if a redirect would lose it."""
    web.redirect(303, "https://h.example.org/a", "/b")
    (tmp_path / "out").write_bytes(CONTENT)
    output = {
        "path": str(tmp_path / "out"),
        "url": "https://h.example.org/a",
        "type": "FILE",
    }
    assert process_file("outputs", output) == 1
