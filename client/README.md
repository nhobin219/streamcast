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
also supports archive recovery. Both distributions use the same version; the
full package pins the client exactly because they share private wire modules.

See the [API](https://github.com/nhobin219/streamcast/blob/main/docs/API.md) and
[wire specification](https://github.com/nhobin219/streamcast/blob/main/docs/SPEC.md).
