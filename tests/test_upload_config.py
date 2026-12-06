"""Upload policy is checked at startup and persists through the storage boundary."""

import logging
import os
from dataclasses import replace

import litelink
import pytest
from botocore.client import BaseClient

from streamcast import Storage, Stream, StreamHandle, StreamSpec
from streamcast._config_file import ConfigurationError, load

SHAPE = {
    "type": "object",
    "properties": {"payload": {"type": "string", "contentEncoding": "base16"}},
    "required": ["payload"],
}


@pytest.mark.parametrize(
    ("setting", "value", "bound"),
    [("upload_concurrency", value, "1 and 32") for value in (0, 33, True, 16.5)]
    + [
        ("upload_part_size", value, "5 MiB and 5 GiB")
        for value in ((5 << 20) - 1, (5 << 30) + 1, True, 16.5)
    ],
)
@pytest.mark.parametrize("source", ["object", "mapping", "toml"])
def test_invalid_upload_policy(tmp_path, setting, value, bound, source):
    config = {setting: value}
    if source == "toml":
        path = tmp_path / "service.toml"
        literal = str(value).lower()
        path.write_text(
            f'[broker]\nregistry = "{tmp_path}/registry"\n'
            f'[storage_profiles.default]\nroot = "{tmp_path}"\n'
            f"[storage_profiles.default.config]\n{setting} = {literal}\n"
        )
        with pytest.raises(ConfigurationError, match=f"{setting}.*{bound}"):
            load(path)

    else:
        with pytest.raises(ValueError, match=f"{setting}.*{bound}"):
            Storage(
                root=tmp_path,
                config=litelink.LogConfig(**config) if source == "object" else config,
            )


@pytest.mark.parametrize(
    "concurrency,part_size", [(1, 5 << 20), (8, 32 << 20), (32, 5 << 30)]
)
async def test_upload_policy_persists(tmp_path, concurrency, part_size, caplog):
    config = litelink.LogConfig(
        upload_concurrency=concurrency, upload_part_size=part_size
    )
    definition = Stream(
        spec=StreamSpec(name="payloads", schema=SHAPE),
        storage=Storage(root=tmp_path, config=config),
    )
    for initialization in ("create_if_absent", "open_existing"):
        opened = StreamHandle.open(definition, initialization=initialization)
        try:
            assert opened.log is not None
            assert opened.log.config.upload_concurrency == concurrency
            assert opened.log.config.upload_part_size == part_size
        finally:
            await opened.aclose()

    assert not caplog.records


@pytest.mark.parametrize("setting", ["upload_concurrency", "upload_part_size"])
async def test_existing_upload_policy_warns_once(tmp_path, caplog, setting):
    definition = Stream(
        spec=StreamSpec(name="payloads", schema=SHAPE), storage=Storage(root=tmp_path)
    )
    opened = StreamHandle.open(definition, initialization="create_if_absent")
    await opened.aclose()
    changed = replace(
        litelink.LogConfig(),
        **{setting: 8 if setting == "upload_concurrency" else 32 << 20},
    )
    definition = Stream(
        spec=definition.spec, storage=Storage(root=tmp_path, config=changed)
    )
    with caplog.at_level(logging.WARNING):
        opened = StreamHandle.open(definition)
        try:
            assert opened.log is not None
            assert opened.log.config.upload_concurrency == 4
            assert opened.log.config.upload_part_size == 16 << 20
        finally:
            await opened.aclose()

    assert len(caplog.records) == 1
    assert all(
        word in caplog.text
        for word in ("payloads", "upload_concurrency", "upload_part_size")
    )


@pytest.mark.replication
async def test_multipart_publish_roundtrip(tmp_path, s3, bucket, monkeypatch):
    parts = []
    original = BaseClient._make_api_call

    def call(client, operation, parameters):
        if operation == "UploadPart":
            parts.append(parameters["PartNumber"])

        return original(client, operation, parameters)

    monkeypatch.setattr(BaseClient, "_make_api_call", call)
    payloads = [os.urandom(1 << 20) for _ in range(12)]
    config = litelink.LogConfig(
        upload_concurrency=2, upload_part_size=5 << 20, target_seal_size=32 << 20
    )
    definition = Stream(
        spec=StreamSpec(name="payloads", schema=SHAPE),
        storage=Storage(
            root=tmp_path / "source", published=bucket, config=config, s3_options=s3
        ),
    )
    opened = StreamHandle.open(definition, initialization="create_if_absent")
    try:
        await opened.send_many([{"payload": payload} for payload in payloads])
        log = opened.log
        assert log is not None
        assert log.config.upload_part_size == 5 << 20
        sealed = log.seal(flush=True)
        assert sealed is not None
        # Random binary rows keep the single Parquet file above two part sizes.
        assert (
            max(path.stat().st_size for path in tmp_path.rglob("*.parquet"))
            > 2 * config.upload_part_size
        )
        log.advance()
        log.publish(flush=True)
        assert len(parts) >= 3
    finally:
        await opened.aclose()

    restored = StreamHandle.restore(
        "payloads",
        root=tmp_path / "restored",
        published=bucket,
        s3_options=s3,
        replay_published=True,
    )
    try:
        assert restored.log is not None
        actual = (
            restored.log.scan(columns=["payload"])
            .read_all()
            .column("payload")
            .to_pylist()
        )
        assert actual == payloads
    finally:
        await restored.aclose()
