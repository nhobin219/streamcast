"""One kernel sample per profile; no directory walk or retained samples."""

import logging
import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class FilesystemUsage:
    """Read one path's kernel facts; retain no samples and apply no alert policy."""

    path: Path
    statvfs: Callable[[Path], os.statvfs_result]

    def sample(self) -> dict[str, int]:
        disk = self.statvfs(self.path)
        return {
            "used_bytes": (disk.f_blocks - disk.f_bfree) * disk.f_frsize,
            "available_bytes": disk.f_bavail * disk.f_frsize,
            "capacity_bytes": disk.f_blocks * disk.f_frsize,
        }


def sample(
    roots: Mapping[str, Path],
    *,
    statvfs: Callable[[Path], os.statvfs_result],
) -> dict[str, dict[str, int]]:
    result = {}
    for profile, root in roots.items():
        try:
            result[profile] = FilesystemUsage(root, statvfs).sample()
        except OSError as exc:
            logger.warning("statvfs profile=%s errno=%s", profile, exc.errno)
            continue

    return result
