"""One kernel sample per profile; no directory walk or retained samples."""

import logging
import os
from collections.abc import Callable, Mapping
from pathlib import Path

logger = logging.getLogger(__name__)


def sample(
    roots: Mapping[str, Path],
    *,
    statvfs: Callable[[Path], os.statvfs_result],
) -> dict[str, dict[str, int]]:
    result = {}
    for profile, root in roots.items():
        try:
            disk = statvfs(root)
        except OSError as exc:
            logger.warning("statvfs profile=%s errno=%s", profile, exc.errno)
            continue

        used = (disk.f_blocks - disk.f_bfree) * disk.f_frsize
        available = disk.f_bavail * disk.f_frsize
        result[profile] = {
            "used_bytes": used,
            "available_bytes": available,
            "capacity_bytes": disk.f_blocks * disk.f_frsize,
        }

    return result
