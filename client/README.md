# streamcast-client

Publish and subscribe to a streamcast broker without installing its storage or
web server dependencies:

```bash
uv add streamcast-client
```

```python
import streamcast_client

async with streamcast_client.publish(uri) as producer:
    await producer.send({"value": 1})

async with streamcast_client.connect(uri, offset=streamcast_client.EARLIEST) as sub:
    async for offset, ts, row in sub:
        ...
```

`connect` accepts `offset`, `cursor`, `where`, `compression` and transport keywords
such as `additional_headers`. A local file cursor resumes after handled work.
Install `streamcast` for archive catch-up, remote cursors, snapshots and broker APIs.
The full package re-exports the same client objects, with a full `connect` that
also supports archive recovery. All three distributions (`streamcast`,
`streamcast-client` and `streamcast-watch`) use the same version. The full package
pins the client exactly because they share private wire modules; the watch also
pins the client exactly.
For alerts on stream rules, install `streamcast-watch` from PyPI with
`pip install streamcast-watch`, or run `ghcr.io/nhobin219/streamcast-watch:0.34.0`.
The watch is first published in 0.33.0.

See the [API](https://github.com/nhobin219/streamcast/blob/main/docs/API.md) and
[wire specification](https://github.com/nhobin219/streamcast/blob/main/docs/SPEC.md).
