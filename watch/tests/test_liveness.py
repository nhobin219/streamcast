"""The beat's complete policy, independent of rule findings."""

import itertools

from streamcast_watch.liveness import due


def test_due_truth_table():
    """Dropping any of evaluation, pending age, or cadence must fail."""
    for evaluated, expired, elapsed in itertools.product((False, True), repeat=3):
        assert due(
            1000,
            evaluated=evaluated,
            oldest_pending=879 if expired else 880,
            last_beat=940 if elapsed else 941,
            beat_every=60,
            overdue=120,
        ) == (evaluated and not expired and elapsed)

    assert due(
        1000,
        evaluated=True,
        oldest_pending=None,
        last_beat=None,
        beat_every=60,
        overdue=120,
    )
