"""The watch tests' fixtures; the helpers are `watch_support`'s."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from watch_support import Broker, free_port

if TYPE_CHECKING:
    from collections.abc import AsyncIterator


@pytest.fixture
async def broker() -> AsyncIterator[Broker]:
    running = Broker(free_port())
    try:
        yield running
    finally:
        await running.stop()
