"""Light WebSocket publishing and subscription, with local file cursors.

The broker owns validation and offsets. Archive catch-up, remote cursors and
broker APIs belong to the full streamcast distribution.
"""

from importlib.metadata import PackageNotFoundError, version

from streamcast_client._client import Control, ReplayEnd, Subscription, connect
from streamcast_client._cursor import Cursor
from streamcast_client._errors import (
    AcknowledgedRowsLost,
    Close,
    CommitFailed,
    ExactlyOnceUnavailable,
    IngestFailed,
    NotReplayable,
    ProtocolError,
    Rejected,
    SequenceGap,
    StoreBehindBroker,
    StreamcastError,
    StreamMismatch,
    StreamNotFound,
    StreamRetired,
    Superseded,
    TooSlow,
    Unavailable,
)
from streamcast_client._protocol import EARLIEST, ControlKind, Greeting, PublisherMark
from streamcast_client._publish import Publication, publish

try:
    __version__ = version("streamcast-client")
except PackageNotFoundError:  # a source tree that was never installed
    __version__ = "0.0.0"

__all__ = [
    "publish",
    "Publication",
    "PublisherMark",
    "connect",
    "Subscription",
    "Control",
    "ControlKind",
    "ReplayEnd",
    "Cursor",
    "Greeting",
    "EARLIEST",
    "AcknowledgedRowsLost",
    "Close",
    "CommitFailed",
    "ExactlyOnceUnavailable",
    "IngestFailed",
    "NotReplayable",
    "ProtocolError",
    "Rejected",
    "SequenceGap",
    "StoreBehindBroker",
    "StreamcastError",
    "StreamMismatch",
    "StreamNotFound",
    "StreamRetired",
    "Superseded",
    "TooSlow",
    "Unavailable",
    "__version__",
]
