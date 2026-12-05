"""`KubeApi`: the Kubernetes API, read with GET only, from inside a pod.

The publisher's one way into the cluster, and deliberately narrow:

* **GET only.** `list` is the only request it makes; there is no method here
  that writes, so the code cannot do more than the read-only Role allows
  even if the Role were wider.
* **The mounted service-account token and CA**, as `kubectl` and client-go
  read them in a pod. The token is read again for every request, because
  Kubernetes rotates a projected token in place and a copy held from start
  would expire. The CA is required: a client that cannot verify the API
  server would hand its bearer token to whoever answers.
* **A 10-second timeout per request**, so a slow API delays one iteration and
  never holds the publisher's loop (`WorkloadPublisher`).
* **A response is bounded** (`max_body`, 8 MiB): a list larger than that is
  refused, not read, so a selector that matches far more than intended
  cannot grow the process.
* **An error names a status, never a body.** `KubeError` carries an HTTP
  status or a failure's kind (its type and `errno`); an API server's refusal
  body can quote the request, and the exception text of a TLS or socket
  error can quote the peer, so neither leaves this module. Each is raised
  with no exception chained.

Standard library only (`http.client`, `ssl`), run in a worker thread: the
watch needs a few GETs a minute and no Kubernetes client library.
"""

from __future__ import annotations

import asyncio
import http.client
import json
import os
import ssl
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final
from urllib.parse import urlencode

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

SERVICE_ACCOUNT: Final = Path("/var/run/secrets/kubernetes.io/serviceaccount")
"""Where Kubernetes mounts a pod's token and the cluster's CA."""

TIMEOUT: Final = 10.0
"""Seconds one request may take, connecting and reading together."""

MAX_BODY: Final = 8 * 1024 * 1024
"""Bytes one response may hold; a larger one is refused unread."""


class KubeError(Exception):
    """A request the API did not answer with a readable 200.

    Its message is an HTTP status (`HTTP 403`) or a failure's kind
    (`TimeoutError`, `ConnectionRefusedError: errno 111`), never a body or
    an exception's text.
    """

    def __init__(self, why: str, *, status: int | None = None) -> None:
        self.status = status
        super().__init__(why)


def _kind(exc: BaseException) -> str:
    name = type(exc).__name__
    if isinstance(exc, OSError) and exc.errno is not None:
        return f"{name}: errno {exc.errno}"

    return name


class KubeApi:
    """GETs against one API server, as one service account."""

    def __init__(
        self,
        host: str,
        port: int,
        token: Callable[[], str],
        context: ssl.SSLContext,
        *,
        timeout: float = TIMEOUT,
        max_body: int = MAX_BODY,
    ) -> None:
        if context.verify_mode != ssl.CERT_REQUIRED or not context.check_hostname:
            msg = "the API server's certificate must be verified"
            raise ValueError(msg)

        self.host = host
        self.port = port
        self._token = token
        self._context = context
        self._timeout = timeout
        self._max_body = max_body

    @classmethod
    def in_cluster(
        cls,
        environ: Mapping[str, str] = os.environ,
        mounted: Path = SERVICE_ACCOUNT,
    ) -> KubeApi:
        """The API server a pod is given: `KUBERNETES_SERVICE_HOST` and
        `_PORT`, the mounted CA, and the mounted token, read per request.

        Raises `KubeError` when any is missing, naming which and nothing
        else: a pod without its token (`automountServiceAccountToken: false`)
        or without the CA cannot read the API, and must not try unverified.
        """
        host = environ.get("KUBERNETES_SERVICE_HOST")
        port = environ.get("KUBERNETES_SERVICE_PORT")
        if not host or not port or not port.isdigit():
            msg = "not in a pod: KUBERNETES_SERVICE_HOST and _PORT are not set"
            raise KubeError(msg)

        ca = mounted / "ca.crt"
        token = mounted / "token"
        if not ca.is_file():
            msg = "no CA mounted at the service account's ca.crt"
            raise KubeError(msg)

        if not token.is_file():
            msg = "no token mounted at the service account's token"
            raise KubeError(msg)

        failure = None
        try:
            context = ssl.create_default_context(cafile=str(ca))
        except (OSError, ssl.SSLError) as exc:
            failure = f"the mounted CA cannot be read ({_kind(exc)})"

        if failure is not None:
            raise KubeError(failure)

        return cls(
            host.strip("[]"),
            int(port),
            lambda: token.read_text().strip(),
            context,
        )

    async def list(self, path: str, params: Mapping[str, str]) -> dict[str, Any]:
        """GET `path?params` and return the decoded list object.

        `path` is built by the caller from names it has checked against
        Kubernetes' own grammar (`publisher.TargetsFile`); `params` are
        encoded here.
        """
        target = f"{path}?{urlencode(params)}" if params else path
        return await asyncio.to_thread(self._get, target)

    def _get(self, target: str) -> dict[str, Any]:
        # Every failure is turned into its kind and raised after the
        # `except`, so the original exception, whose text can quote the
        # peer, is not even chained as the new one's context.
        failure: str | None = None
        status: int | None = None
        body = b""
        try:
            token = self._token()
        except OSError as exc:
            failure = f"the token cannot be read ({_kind(exc)})"

        if failure is not None:
            raise KubeError(failure)

        connection = http.client.HTTPSConnection(
            self.host, self.port, context=self._context, timeout=self._timeout
        )
        try:
            connection.request(
                "GET",
                target,
                headers={
                    "Authorization": f"Bearer {token}",
                    "Accept": "application/json",
                },
            )
            response = connection.getresponse()
            status = response.status
            if status == 200:
                body = response.read(self._max_body + 1)
        except (OSError, http.client.HTTPException) as exc:
            # ssl.SSLError and TimeoutError are OSErrors.
            failure = _kind(exc)
        finally:
            connection.close()

        if failure is not None:
            raise KubeError(failure)

        if status != 200:
            raise KubeError(f"HTTP {status}", status=status)

        if len(body) > self._max_body:
            msg = f"a response above {self._max_body} bytes"
            raise KubeError(msg)

        try:
            decoded = json.loads(body)
        except ValueError:
            decoded = None

        if not isinstance(decoded, dict):
            msg = "a response that is not a JSON object"
            raise KubeError(msg)

        return decoded
