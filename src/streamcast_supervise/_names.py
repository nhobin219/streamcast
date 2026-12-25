"""Names shared by the maintenance processes and their probe."""

import re
from enum import StrEnum

NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\Z")


class Role(StrEnum):
    SEAL = "seal"
    COMPACT = "compact"
    PUBLISH = "publish"
    CLEAN = "clean"
    CLEAN_PUBLISHED = "clean-published"
