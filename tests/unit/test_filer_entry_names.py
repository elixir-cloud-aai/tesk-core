"""Tests of names that the URL of an output can't carry (#146, #192).

S3 and FTP directory uploads build each entry's URL by appending its name
to the directory's URL, and take the URL's path as it is (`urlparse`), which
ends at `#` and `?` (and, for FTP, at `;`). Such names fail the output
before anything is uploaded, as for the matches of wildcard outputs, and so
do such characters in the output's own URL.
"""

from collections.abc import Iterator
import logging
import os
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import boto3
from moto import mock_aws
import pytest
from pytest_mock import MockerFixture

from tesk_core.filer import process_file
from tesk_core.transput import Type, unsafe_entry

# A name whose bytes aren't UTF-8, as Python gives it (surrogate escapes)
NOT_UTF8 = os.fsdecode(b"z\xff")


@pytest.fixture
def bucket() -> Iterator[None]:
    """Mock S3 with an empty bucket `tesk`.

    Yields:
        Nothing, while the mock is active.
    """
    with mock_aws():
        boto3.resource("s3", endpoint_url="http://s3.amazonaws.com").create_bucket(
            Bucket="tesk"
        )
        yield


def keys() -> list[str]:
    """List the keys in the bucket `tesk`.

    Returns:
        The keys, sorted.
    """
    s3 = boto3.resource("s3", endpoint_url="http://s3.amazonaws.com")
    return sorted(obj.key for obj in s3.Bucket("tesk").objects.all())


def write(path: Path, text: str = "x") -> None:
    """Write a file, creating its directory.

    Args:
        path: The file.
        text: Its content.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


def directory(path: Path, url: str) -> dict[str, str]:
    """Describe a DIRECTORY output.

    Args:
        path: Its path.
        url: Its URL.

    Returns:
        The output, as the filer gets it.
    """
    return {"path": str(path), "url": url, "type": Type.Directory.value}


@patch("tesk_core.path.TASK_PATH_PREFIX", "/")
@pytest.mark.usefixtures("bucket")
@pytest.mark.parametrize(
    "name, refused",
    [
        ("a#1", "a#1"),
        ("a?1", "a?1"),
        ("a\nb", "a\nb"),
        ("a\tb", "a\tb"),
        ("a\rb", "a\rb"),
        (NOT_UTF8, NOT_UTF8),
        ("sub/c#d.txt", "sub/c#d.txt"),
        ("d#2/x.txt", "d#2"),
    ],
)
def test_s3_directory_entry_names_are_refused(
    tmp_path: Path, name: str, refused: str, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that an S3 directory output with such a name uploads nothing.

    Before the fix, `a#1` was uploaded to the key `out/a`, and `a<LF>b` to
    `out/ab`, and the output succeeded; a name that isn't UTF-8 failed with
    `UnicodeEncodeError` after the others were uploaded. Entries that sort
    before the refused one aren't uploaded either, and the error names the
    file or directory.
    """
    write(tmp_path / "0.txt")
    write(tmp_path / name)

    assert process_file("outputs", directory(tmp_path, "s3://tesk/out")) == 1
    assert keys() == []
    assert repr(str(tmp_path / refused)) in caplog.text


@patch("tesk_core.path.TASK_PATH_PREFIX", "/")
@pytest.mark.parametrize(
    "name, refused",
    [
        ("a#1", "a#1"),
        ("a?1", "a?1"),
        ("a;1", "a;1"),
        ("a\nb", "a\nb"),
        ("a\tb", "a\tb"),
        ("a\rb", "a\rb"),
        (NOT_UTF8, NOT_UTF8),
        ("sub/b;x.txt", "sub/b;x.txt"),
        ("d;2/x.txt", "d;2"),
    ],
)
def test_ftp_directory_entry_names_are_refused(
    tmp_path: Path,
    name: str,
    refused: str,
    mocker: MockerFixture,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Test that an FTP directory output with such a name uploads nothing.

    FTP URLs also end their last path segment at `;` (parameters).
    """
    ftp = mocker.patch("tesk_core.filer.FTP")
    mocker.patch("tesk_core.filer.ftp_login")
    upload = mocker.patch("tesk_core.filer.ftp_upload_file", return_value=0)
    make_dirs = mocker.patch("tesk_core.filer.ftp_make_dirs", return_value=0)
    write(tmp_path / "0.txt")
    write(tmp_path / name)

    filedata = directory(tmp_path, "ftp://ftp.example.org/out")
    assert process_file("outputs", filedata) == 1
    upload.assert_not_called()
    make_dirs.assert_not_called()
    ftp.return_value.storbinary.assert_not_called()
    assert repr(str(tmp_path / refused)) in caplog.text


@patch("tesk_core.path.TASK_PATH_PREFIX", "/")
@pytest.mark.usefixtures("bucket")
def test_s3_directory_with_semicolon_is_uploaded(tmp_path: Path) -> None:
    """Test that S3 keys keep `;`, which only FTP URLs end at."""
    write(tmp_path / "a;1")

    assert process_file("outputs", directory(tmp_path, "s3://tesk/out")) == 0
    assert keys() == ["out/a;1"]


@patch("tesk_core.path.TASK_PATH_PREFIX", "/")
@pytest.mark.usefixtures("bucket")
def test_s3_wildcard_match_with_semicolon_is_uploaded(tmp_path: Path) -> None:
    """Test that S3 wildcard matches keep `;` too."""
    write(tmp_path / "res;1" / "a;1.txt")

    filedata = {
        "path": f"{tmp_path}/res*",
        "path_prefix": str(tmp_path),
        "url": "s3://tesk/out",
        "type": Type.Directory.value,
    }
    assert process_file("outputs", filedata) == 0
    assert keys() == ["out/res;1/a;1.txt"]


@patch("tesk_core.path.TASK_PATH_PREFIX", "/")
@pytest.mark.usefixtures("bucket")
def test_s3_wildcard_match_with_line_break_is_refused(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that a wildcard match with a line break fails an S3 output."""
    write(tmp_path / "a\nb.txt")

    filedata = {
        "path": f"{tmp_path}/*.txt",
        "path_prefix": str(tmp_path),
        "url": "s3://tesk/out",
        "type": Type.File.value,
    }
    assert process_file("outputs", filedata) == 1
    assert keys() == []
    assert repr(str(tmp_path / "a\nb.txt")) in caplog.text


@patch("tesk_core.path.TASK_PATH_PREFIX", "/")
def test_http_directory_entry_names_are_escaped(
    tmp_path: Path, mocker: MockerFixture
) -> None:
    """Test that HTTP(S) directory uploads keep such names, escaped."""
    put = mocker.patch("tesk_core.filer.requests.Session.put")
    put.return_value.status_code = 201
    put.return_value.is_redirect = False
    write(tmp_path / "a#1")

    filedata = directory(tmp_path, "https://example.org/out")
    assert process_file("outputs", filedata) == 0
    assert put.call_args.args[0] == "https://example.org/out/a%231"


@patch("tesk_core.path.TASK_PATH_PREFIX", "/")
@pytest.mark.usefixtures("bucket")
def test_s3_wildcard_directory_match_entries_are_refused(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that entries below a matched directory are checked too."""
    write(tmp_path / "res_0" / "a.txt")
    write(tmp_path / "res_1" / "b#1.txt")

    filedata = {
        "path": f"{tmp_path}/res_*",
        "path_prefix": str(tmp_path),
        "url": "s3://tesk/out",
        "type": Type.Directory.value,
    }
    assert process_file("outputs", filedata) == 1
    assert keys() == []
    assert str(tmp_path / "res_1" / "b#1.txt") in caplog.text


@patch("tesk_core.path.TASK_PATH_PREFIX", "/")
@pytest.mark.parametrize("pattern", ["*.txt", "res_*"])
def test_ftp_wildcard_match_with_semicolon_is_refused(
    tmp_path: Path,
    pattern: str,
    mocker: MockerFixture,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Test that `;` in a match, or below a matched directory, fails FTP outputs."""
    mocker.patch("tesk_core.filer.FTP")
    mocker.patch("tesk_core.filer.ftp_login")
    upload = mocker.patch("tesk_core.filer.ftp_upload_file", return_value=0)
    write(tmp_path / "a.txt")
    write(tmp_path / "b;1.txt")
    write(tmp_path / "res_1" / "b;1.txt")

    filedata = {
        "path": f"{tmp_path}/{pattern}",
        "path_prefix": str(tmp_path),
        "url": "ftp://ftp.example.org/out",
        "type": Type.File.value,
    }
    assert process_file("outputs", filedata) == 1
    upload.assert_not_called()
    assert "b;1.txt" in caplog.text


def test_unsafe_entry(tmp_path: Path) -> None:
    """Test that the first entry with such a name is found, by sorted path."""
    write(tmp_path / "b" / "c#1")
    write(tmp_path / "a?1")
    (tmp_path / "d#2").mkdir()

    assert unsafe_entry(str(tmp_path), "#?") == str(tmp_path / "a?1")
    assert unsafe_entry(str(tmp_path / "b"), "#?") == str(tmp_path / "b" / "c#1")
    assert unsafe_entry(str(tmp_path), "") is None
    assert unsafe_entry(str(tmp_path / "missing"), "#?") is None


@patch("tesk_core.path.TASK_PATH_PREFIX", "/")
@pytest.mark.usefixtures("bucket")
def test_s3_directory_with_unreadable_subdirectory_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that a directory whose names can't all be checked uploads nothing.

    `os.walk` would skip the unreadable subdirectory, whose names may be
    unsafe; `0.txt` sorts first and would be uploaded before the upload of
    the subdirectory fails.
    """
    write(tmp_path / "0.txt")
    write(tmp_path / "sub" / "a#1")
    scandir = os.scandir

    def denied(path: str) -> Any:
        if os.fspath(path) == str(tmp_path / "sub"):
            raise PermissionError(13, "Permission denied", os.fspath(path))
        return scandir(path)

    monkeypatch.setattr(os, "scandir", denied)

    assert process_file("outputs", directory(tmp_path, "s3://tesk/out")) == 1
    assert keys() == []
    assert "can't be checked for names" in caplog.text


def test_file_directory_entry_names_are_copied(tmp_path: Path) -> None:
    """Test that `file:` directory outputs copy such names as they are."""
    shared = tmp_path / "shared"
    shared.mkdir()
    work = tmp_path / "work"
    write(work / "a#1;2?")
    with (
        patch("tesk_core.path.TASK_PATH_PREFIX", "/"),
        patch("tesk_core.path.HOST_BASE_PATH", str(shared)),
        patch("tesk_core.path.CONTAINER_BASE_PATH", str(shared)),
    ):
        assert process_file("outputs", directory(work, f"file://{shared}/out")) == 0
    assert (shared / "out" / "a#1;2?").read_text() == "x"


@pytest.mark.parametrize(
    "scheme, expected", [("", 1), ("file://", 0)], ids=["none", "file"]
)
def test_wildcard_match_with_semicolon_without_scheme_is_refused(
    tmp_path: Path, scheme: str, expected: int, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that `;` fails wildcard outputs whose URL has no scheme.

    `urlparse` ends the last segment of such URLs at `;`, so `a;1.txt` and
    `a;2.txt` would both be copied to `out/a`; `file:` URLs keep it.
    """
    shared = tmp_path / "shared"
    shared.mkdir()
    work = tmp_path / "work"
    write(work / "a;1.txt", "1")
    write(work / "a;2.txt", "2")
    filedata = {
        "path": f"{work}/*.txt",
        "path_prefix": str(work),
        "url": f"{scheme}{shared}/out",
        "type": Type.File.value,
    }
    with (
        patch("tesk_core.path.TASK_PATH_PREFIX", "/"),
        patch("tesk_core.path.HOST_BASE_PATH", str(shared)),
        patch("tesk_core.path.CONTAINER_BASE_PATH", str(shared)),
    ):
        assert process_file("outputs", filedata) == expected
    if expected:
        assert not (shared / "out").exists()
        assert repr(str(work / "a;1.txt")) in caplog.text
    else:
        assert (shared / "out" / "a;2.txt").read_text() == "2"


@patch("tesk_core.path.TASK_PATH_PREFIX", "/")
@pytest.mark.usefixtures("bucket")
def test_s3_wildcard_match_not_utf8_is_refused(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that a wildcard match whose name isn't UTF-8 fails S3 outputs."""
    write(tmp_path / "a.txt")
    write(tmp_path / (NOT_UTF8 + ".txt"))

    filedata = {
        "path": f"{tmp_path}/*.txt",
        "path_prefix": str(tmp_path),
        "url": "s3://tesk/out",
        "type": Type.File.value,
    }
    assert process_file("outputs", filedata) == 1
    assert keys() == []
    assert repr(str(tmp_path / (NOT_UTF8 + ".txt"))) in caplog.text


@patch("tesk_core.path.TASK_PATH_PREFIX", "/")
def test_http_wildcard_match_names_are_escaped(
    tmp_path: Path, mocker: MockerFixture
) -> None:
    """Test that HTTP(S) wildcard matches keep such names, and the URL its query."""
    put = mocker.patch("tesk_core.filer.requests.Session.put")
    put.return_value.status_code = 201
    put.return_value.is_redirect = False
    write(tmp_path / "a#1;2.txt")

    filedata = {
        "path": f"{tmp_path}/*.txt",
        "path_prefix": str(tmp_path),
        "url": "https://example.org/out?token=x",
        "type": Type.File.value,
    }
    assert process_file("outputs", filedata) == 0
    assert put.call_args.args[0] == "https://example.org/out/a%231%3B2.txt?token=x"


@patch("tesk_core.path.TASK_PATH_PREFIX", "/")
@pytest.mark.usefixtures("bucket")
@pytest.mark.parametrize("ftype", [Type.File, Type.Directory])
@pytest.mark.parametrize(
    "url, found",
    [
        ("s3://tesk/what?.txt", "'?'"),
        ("s3://tesk/a#1", "'#'"),
        ("s3://tesk/a?", "'?'"),
        ("s3://tesk/a?b#1", "'#' and '?'"),
    ],
)
def test_s3_output_url_is_refused(
    tmp_path: Path, ftype: Type, url: str, found: str, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that an S3 output whose own URL has such a character uploads nothing.

    Before the fix, a file with the URL `s3://tesk/what?.txt` was uploaded
    to the key `what`, and each file of a directory with `s3://tesk/a#1` to
    the same key `a`, and the output succeeded.
    """
    write(tmp_path / "out")
    path = tmp_path / "out" if ftype == Type.File else tmp_path
    output = {"path": str(path), "url": url, "type": ftype.value}

    assert process_file("outputs", output) == 1
    assert keys() == []
    assert f"Output {path} can't be uploaded: its URL has {found}, " in caplog.text


@patch("tesk_core.path.TASK_PATH_PREFIX", "/")
@pytest.mark.usefixtures("bucket")
@pytest.mark.parametrize(
    "url, key",
    [
        ("s3://tesk/a;1", "a;1"),
        ("s3://tesk/a%231", "a%231"),
        # `urlparse` drops line breaks and tabs
        ("s3://tesk/a.txt\n", "a.txt"),
    ],
)
def test_s3_output_url_is_taken(tmp_path: Path, url: str, key: str) -> None:
    """Test which key an S3 output gets if its URL has no such character."""
    write(tmp_path / "out")
    output = {"path": str(tmp_path / "out"), "url": url, "type": Type.File.value}

    assert process_file("outputs", output) == 0
    assert keys() == [key]


@patch("tesk_core.path.TASK_PATH_PREFIX", "/")
@pytest.mark.usefixtures("bucket")
def test_s3_wildcard_output_url_is_refused(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that the URL of an output with wildcards is checked, too.

    Before the fix, every match was uploaded to the key `run`.
    """
    write(tmp_path / "a.txt")
    write(tmp_path / "b.txt")

    filedata = {
        "path": f"{tmp_path}/*.txt",
        "path_prefix": str(tmp_path),
        "url": "s3://tesk/run#1",
        "type": Type.File.value,
    }
    assert process_file("outputs", filedata) == 1
    assert keys() == []
    assert "its URL has '#', " in caplog.text


@pytest.fixture
def ftp(mocker: MockerFixture) -> MagicMock:
    """Mock an FTP server that takes every directory and file.

    Args:
        mocker: Fixture for patching.

    Returns:
        A mock whose `make_dirs` and `upload_file` stand for the functions
        of the filer.
    """
    server = MagicMock()
    server.make_dirs.return_value = server.upload_file.return_value = 0
    mocker.patch("tesk_core.filer.FTP")
    mocker.patch("tesk_core.filer.ftp_login")
    mocker.patch("tesk_core.filer.ftp_check_directory", return_value=True)
    mocker.patch("tesk_core.filer.ftp_make_dirs", server.make_dirs)
    mocker.patch("tesk_core.filer.ftp_upload_file", server.upload_file)
    return server


@patch("tesk_core.path.TASK_PATH_PREFIX", "/")
@pytest.mark.parametrize(
    "ftype, url, uploaded",
    [
        (Type.File, "a?x", None),
        (Type.File, "a;1", None),
        (Type.File, "a;", None),
        (Type.File, "a;type=i?x", None),
        # A transfer type (RFC 1738) is no part of the file's name
        (Type.File, "a;type=i", "/a"),
        (Type.File, "d;1/a", "/d;1/a"),
        (Type.Directory, "run#1", None),
        # The names of the entries follow a slash
        (Type.Directory, "run;1", "/run;1/out"),
        (Type.Directory, "run;type=i", "/run;type=i/out"),
    ],
)
def test_ftp_output_url(
    tmp_path: Path,
    ftype: Type,
    url: str,
    uploaded: str | None,
    ftp: MagicMock,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Test which URLs of FTP outputs are refused, logging no credentials."""
    caplog.set_level(logging.DEBUG)
    (tmp_path / "out").mkdir()
    write(tmp_path / "out" / "out")
    path = tmp_path / "out" / "out" if ftype == Type.File else tmp_path / "out"
    url = "ftp://user:s3cret@example.org/" + url
    filedata = {"path": str(path), "url": url, "type": ftype.value}

    assert process_file("outputs", filedata) == (0 if uploaded else 1)
    calls = [call.args[2] for call in ftp.upload_file.call_args_list]
    assert calls == ([uploaded] if uploaded else [])
    if not uploaded:
        ftp.make_dirs.assert_not_called()
        assert f"Output {path} can't be uploaded: its URL has " in caplog.text
    assert "s3cret" not in caplog.text


@patch("tesk_core.path.TASK_PATH_PREFIX", "/")
def test_ftp_wildcard_output_url_keeps_semicolon(
    tmp_path: Path, ftp: MagicMock
) -> None:
    """Test that `;` in the URL is kept if the names of matches follow it."""
    write(tmp_path / "a.txt")

    filedata = {
        "path": f"{tmp_path}/*.txt",
        "path_prefix": str(tmp_path),
        "url": "ftp://ftp.example.org/run;1",
        "type": Type.File.value,
    }
    assert process_file("outputs", filedata) == 0
    assert ftp.upload_file.call_args.args[2] == "/run;1/a.txt"


@pytest.fixture
def shared(tmp_path: Path) -> Iterator[Path]:
    """Set up a shared volume; task paths are taken as they are.

    Args:
        tmp_path: Fixture for a temporary directory.

    Yields:
        The directory of the shared volume.
    """
    volume = tmp_path / "shared"
    volume.mkdir()
    with (
        patch("tesk_core.path.TASK_PATH_PREFIX", "/"),
        patch("tesk_core.path.HOST_BASE_PATH", str(volume)),
        patch("tesk_core.path.CONTAINER_BASE_PATH", str(volume)),
    ):
        yield volume


@pytest.mark.parametrize("ftype", [Type.File, Type.Directory])
@pytest.mark.parametrize(
    "scheme, name, landed",
    [("file://", "a#1", []), ("file://", "a;1", ["a;1"]), ("", "a;1", [])],
)
def test_file_output_url(
    tmp_path: Path, shared: Path, ftype: Type, scheme: str, name: str, landed: list[str]
) -> None:
    """Test which URLs on the shared volume fail an output, copying nothing.

    `file:` URLs keep `;`; the path of those without a scheme ends there.
    """
    write(tmp_path / "work" / "x")
    path = tmp_path / "work" / ("x" if ftype == Type.File else "")
    filedata = {
        "path": str(path),
        "url": f"{scheme}{shared}/{name}",
        "type": ftype.value,
    }
    assert process_file("outputs", filedata) == (0 if landed else 1)
    assert [entry.name for entry in shared.iterdir()] == landed


@pytest.mark.parametrize("scheme", ["file://", ""])
@pytest.mark.parametrize(
    "pattern, landed",
    [
        ("*.tx?", ["a1.txt", "a2.txt"]),
        ("??.txt", ["a1.txt", "a2.txt"]),
        # Every match would be copied to the file `a`
        ("a?.txt", []),
    ],
)
def test_file_output_url_with_wildcards(
    tmp_path: Path, shared: Path, scheme: str, pattern: str, landed: list[str]
) -> None:
    """Test `file:` outputs with wildcards, also in the URL, as in TES 1.0.

    `urlparse` ends the path of the URL at `?`. The matches are copied into
    the URL's directory if a `*` or only the directory is left.
    """
    write(tmp_path / "work" / "a1.txt")
    write(tmp_path / "work" / "a2.txt")
    filedata = {
        "path": f"{tmp_path}/work/{pattern}",
        "url": f"{scheme}{shared}/{pattern}",
        "type": Type.File.value,
    }
    assert process_file("outputs", filedata) == (0 if landed else 1)
    assert sorted(entry.name for entry in shared.iterdir()) == landed
