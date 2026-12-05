"""Kernel facts use df's unprivileged denominator and tolerate a missing mount."""

import errno
import os
from pathlib import Path

from streamcast import _filesystems


def test_df_semantics_exclude_reserved_blocks():
    calls = []

    def statvfs(path):
        calls.append(path)
        return os.statvfs_result((4096, 1024, 100, 40, 30, 0, 0, 0, 0, 255))

    result = _filesystems.sample({"data": Path("/data")}, statvfs=statvfs)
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

    result = _filesystems.sample(
        {"bad": Path("/bad"), "good": Path("/good")}, statvfs=statvfs
    )
    assert set(result) == {"good"}
    assert len(caplog.records) == 1
    assert "errno=5" in caplog.text
    assert "private" not in caplog.text
