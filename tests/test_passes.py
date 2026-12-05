"""Periodic records compose by job name without sharing state or exception text."""

import subprocess
import sys

import msgspec
import pytest
from streamcast_client import _passes
from streamcast_client._passes import Completed, Failed, Pass


def test_independent_jobs_persist_completion_and_failure_kind(monkeypatch):
    monkeypatch.setattr(_passes, "boot_seconds", lambda: 100)
    monkeypatch.setattr(_passes, "boot_id", lambda: "boot")
    jobs = {"backup": Pass(), "reconcile": Pass()}
    jobs["backup"] = jobs["backup"].record(Completed(), now=100)
    monkeypatch.setattr(_passes, "boot_seconds", lambda: 120)
    jobs["reconcile"] = jobs["reconcile"].record(Completed(), now=120)
    jobs["backup"] = jobs["backup"].record(
        Failed.from_exception(ValueError("secret path")), now=150
    )
    restored = msgspec.json.decode(msgspec.json.encode(jobs), type=dict[str, Pass])
    assert restored["backup"].entry(now_boot_s=200, started_boot_s=90) == {
        "ok_at": 100,
        "age_s": 100,
        "error": "ValueError",
    }
    assert restored["reconcile"].entry(now_boot_s=200, started_boot_s=130) == {
        "ok_at": 120,
        "age_s": 70,
        "error": None,
    }
    assert Pass().entry(now_boot_s=200, started_boot_s=180) == {
        "ok_at": None,
        "age_s": 20,
        "error": None,
    }
    monkeypatch.setattr(_passes, "boot_seconds", lambda: 210)
    assert restored["backup"].record(Completed(), now=210) == Pass(
        210, None, 210, "boot"
    )


@pytest.mark.parametrize("wall", [-17000, -6200, 8200, 19000])
@pytest.mark.parametrize("identity", ["boot", "changed", None])
def test_age_ignores_wall_steps_and_unknown_boot(monkeypatch, wall, identity):
    monkeypatch.setattr(_passes, "boot_id", lambda: "boot")
    monkeypatch.setattr(_passes, "boot_seconds", lambda: 1000)
    monkeypatch.setattr(_passes.time, "time", lambda: wall)
    record = Pass().record(Completed(), now=_passes.time.time())
    record = msgspec.json.decode(msgspec.json.encode(record), type=Pass)
    monkeypatch.setattr(_passes, "boot_id", lambda: identity)
    monkeypatch.setattr(_passes.time, "time", lambda: -99999)
    assert record.entry(now_boot_s=15400, started_boot_s=900)["age_s"] == (
        14400 if identity == "boot" else 14500
    )
    assert record.entry(now_boot_s=800, started_boot_s=900)["age_s"] == 0


def test_failed_refuses_caller_text():
    with pytest.raises(TypeError):
        Failed("secret")  # ty: ignore[invalid-argument-type]


def test_signal_imports_do_not_load_storage():
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; import streamcast_client._passes; import streamcast_client._filesystems; import streamcast_watch.signals; assert 'streamcast' not in sys.modules; assert 'fastapi' not in sys.modules; assert 'pyarrow' not in sys.modules; assert 'litelink' not in sys.modules",
        ],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr


def test_unreadable_boot_id_is_unknown(monkeypatch):
    def unreadable(self):
        raise PermissionError("hidden")

    monkeypatch.setattr(_passes.Path, "read_text", unreadable)
    assert _passes.boot_id() is None


def test_boot_clock_counts_suspend_and_fallback(monkeypatch):
    monkeypatch.setattr(_passes.time, "CLOCK_BOOTTIME", 7, raising=False)
    monkeypatch.setattr(
        _passes.time, "clock_gettime", lambda clock: 123 if clock == 7 else 0
    )
    assert _passes.boot_seconds() == 123
    monkeypatch.delattr(_passes.time, "CLOCK_BOOTTIME")
    monkeypatch.setattr(_passes.time, "monotonic", lambda: 456)
    assert _passes.boot_seconds() == 456


class BackupPass(Pass):
    target: str = "s3"


def test_record_preserves_subclass_and_clock_names(monkeypatch):
    monkeypatch.setattr(_passes, "boot_seconds", lambda: 100)
    monkeypatch.setattr(_passes, "boot_id", lambda: "boot")
    record = BackupPass(target="gcs").record(Completed(), now=10)
    assert isinstance(record, BackupPass) and record.target == "gcs"
    record = record.record(Failed(ValueError("secret")), now=20)
    assert isinstance(record, BackupPass) and record.target == "gcs"
    with pytest.raises(TypeError):
        record.entry(now=100, started_at=10)  # ty: ignore[unknown-argument, missing-argument]
