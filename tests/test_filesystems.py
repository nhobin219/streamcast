"""Kernel facts use df's unprivileged denominator and tolerate a missing mount."""

import errno
import os
from pathlib import Path

from streamcast_client import _filesystems


def test_df_semantics_exclude_reserved_blocks():
    calls = []

    def statvfs(path):
        calls.append(path)
        return os.statvfs_result((4096, 1024, 100, 40, 30, 0, 0, 0, 0, 255))

    result = _filesystems.sample(
        {"data": _filesystems.FilesystemUsage(Path("/data"), statvfs)}
    )
    assert calls == [Path("/data")]
    assert result == {
        "data": {
            "used_bytes": 61440,
            "available_bytes": 30720,
            "capacity_bytes": 102400,
        }
    }
    assert (
        result["data"]["used_bytes"]
        / (result["data"]["used_bytes"] + result["data"]["available_bytes"])
        == 2 / 3
    )


def test_statvfs_failure_omits_the_profile_and_logs_once(caplog):
    def statvfs(path):
        if path == Path("/bad"):
            raise OSError(errno.EIO, "private mount path")

        return os.statvfs_result((1, 1, 100, 40, 30, 0, 0, 0, 0, 255))

    readers = {
        name: _filesystems.FilesystemUsage(Path("/" + name), statvfs)
        for name in ("bad", "good")
    }
    result = _filesystems.sample(readers)
    assert _filesystems.sample(readers) == result
    assert set(result) == {"good"}
    assert len(caplog.records) == 1
    assert "errno=5" in caplog.text
    assert "private" not in caplog.text
    readers["bad"].statvfs = lambda path: statvfs(Path("/good"))
    assert "bad" in _filesystems.sample(readers)
    readers["bad"].statvfs = statvfs
    assert "bad" not in _filesystems.sample(readers)
    assert len(caplog.records) == 2


def test_independent_filesystem_readers_measure_their_own_paths():
    calls = []

    def statvfs(path):
        calls.append(path)
        blocks = 100 if path == Path("/backup") else 200
        return os.statvfs_result((4096, 1024, blocks, 40, 30, 0, 0, 0, 0, 255))

    backup = _filesystems.FilesystemUsage(Path("/backup"), statvfs)
    cache = _filesystems.FilesystemUsage(Path("/cache"), statvfs)
    assert calls == []
    assert backup.sample() == {
        "used_bytes": 61440,
        "available_bytes": 30720,
        "capacity_bytes": 102400,
    }
    assert cache.sample() == {
        "used_bytes": 163840,
        "available_bytes": 30720,
        "capacity_bytes": 204800,
    }
    assert calls == [Path("/backup"), Path("/cache")]


def test_overlapping_failure_logs_once(monkeypatch):
    def fail(path):
        raise OSError(errno.EIO, "private")

    reader = _filesystems.FilesystemUsage(Path("/bad"), fail)
    warnings = []

    def warning(*args):
        warnings.append(args)
        # Force another request at logging's interleaving point, before the
        # first request returns. No timing or scheduler assumption is needed.
        if len(warnings) == 1:
            assert _filesystems.sample({"disk": reader}) == {}

    monkeypatch.setattr(_filesystems.logger, "warning", warning)
    assert _filesystems.sample({"disk": reader}) == {}
    assert len(warnings) == 1
