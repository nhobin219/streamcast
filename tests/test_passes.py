"""Periodic records compose by job name without sharing state or exception text."""

import msgspec

from streamcast._passes import Completed, Failed, Pass


def test_independent_jobs_persist_completion_and_failure_kind():
    jobs = {"backup": Pass(), "reconcile": Pass()}
    jobs["backup"] = jobs["backup"].record(Completed(), now=100)
    jobs["reconcile"] = jobs["reconcile"].record(Completed(), now=120)
    jobs["backup"] = jobs["backup"].record(
        Failed.from_exception(ValueError("secret path")), now=150
    )
    restored = msgspec.json.decode(msgspec.json.encode(jobs), type=dict[str, Pass])
    assert restored["backup"].entry(now=200, started_at=90) == {
        "ok_at": 100,
        "age_s": 100,
        "error": "ValueError",
    }
    assert restored["reconcile"].entry(now=200, started_at=130) == {
        "ok_at": 120,
        "age_s": 70,
        "error": None,
    }
    assert Pass().entry(now=200, started_at=180) == {
        "ok_at": None,
        "age_s": 20,
        "error": None,
    }
    assert restored["backup"].record(Completed(), now=210) == Pass(210)
