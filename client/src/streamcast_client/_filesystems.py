"""One kernel sample per profile; no directory walk or retained samples."""

import logging
import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from threading import Lock

logger = logging.getLogger(__name__)


@dataclass
class FilesystemUsage:
    """Read one path's kernel facts; retain no samples and apply no alert policy."""

    path: Path
    statvfs: Callable[[Path], os.statvfs_result]

    failed: bool = False
    mutex: Lock = field(default_factory=Lock, repr=False)

    def sample(self) -> dict[str, int]:
        try:
            disk = self.statvfs(self.path)
        except OSError as exc:
            with self.mutex:
                first_failure = not self.failed
                self.failed = True

            if first_failure:
                logger.warning("statvfs errno=%s", exc.errno)

            raise

        with self.mutex:
            self.failed = False

        return {
            "used_bytes": (disk.f_blocks - disk.f_bfree) * disk.f_frsize,
            "available_bytes": disk.f_bavail * disk.f_frsize,
            "capacity_bytes": disk.f_blocks * disk.f_frsize,
        }


def sample(
    readers: Mapping[str, FilesystemUsage],
) -> dict[str, dict[str, int]]:
    result = {}
    for profile, reader in readers.items():
        try:
            result[profile] = reader.sample()
        except OSError:
            continue

    return result
