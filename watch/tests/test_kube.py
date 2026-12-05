"""`KubeApi` against an API server faked at the transport: TLS on loopback,
with a certificate the test makes, as a pod's mounted CA."""

from __future__ import annotations

import ssl

import pytest
from streamcast_watch.kube import KubeApi, KubeError
from watch_support import FakeApi, certificate, mounted

PODS = "/api/v1/namespaces/ns/pods"


@pytest.fixture(scope="module")
def tls(tmp_path_factory):
    return certificate(tmp_path_factory.mktemp("tls"))


def environ(api: FakeApi) -> dict[str, str]:
    return {
        "KUBERNETES_SERVICE_HOST": "127.0.0.1",
        "KUBERNETES_SERVICE_PORT": str(api.port),
    }


async def test_refuses_without_ca_and_sends_only_get(tls, tmp_path):
    """Without a mounted CA, or with a context that does not verify, there is
    no client; with them, every request is a GET bearing the token as it is
    on disk at that moment, and a server the CA does not vouch for is refused.

    Falsified by building an unverified context in `in_cluster` when the CA
    is missing (the first `raises` fails), and by sending `POST` (the method
    check fails)."""
    cert, key = tls
    api = FakeApi(cert, key)
    api.answer(PODS, {"items": []})
    async with api.serving():
        account = mounted(tmp_path / "sa", cert)
        (account / "ca.crt").unlink()
        with pytest.raises(KubeError, match="no CA mounted"):
            KubeApi.in_cluster(environ(api), account)

        with pytest.raises(ValueError, match="must be verified"):
            KubeApi(
                "127.0.0.1", api.port, lambda: "t", ssl._create_unverified_context()
            )

        account = mounted(tmp_path / "sa", cert)
        kube = KubeApi.in_cluster(environ(api), account)
        assert await kube.list(PODS, {"labelSelector": "a=b"}) == {"items": []}
        (account / "token").write_text("TOKEN-2\n")  # rotated in place
        await kube.list(PODS, {})

        assert [(a.method, a.path) for a in api.asked] == [("GET", PODS)] * 2
        assert api.asked[0].query == {"labelSelector": "a=b"}
        assert [a.authorization for a in api.asked] == [
            "Bearer TOKEN-1",
            "Bearer TOKEN-2",
        ]
        assert not hasattr(kube, "post") and not hasattr(kube, "delete")

        stranger, _ = certificate(tmp_path)  # a CA that did not sign the server's
        doubtful = KubeApi.in_cluster(
            environ(api), mounted(tmp_path / "other", stranger)
        )
        with pytest.raises(KubeError) as refused:
            await doubtful.list(PODS, {})

        assert str(refused.value).startswith("SSLCertVerificationError")
        assert len(api.asked) == 2, "the token never reached an unverified server"


async def test_api_error_names_status_not_body(tls, tmp_path):
    """A refusal's body can quote the request; the error is its status alone,
    with nothing chained. Falsified by putting the body in the message."""
    cert, key = tls
    api = FakeApi(cert, key)
    api.answer(PODS, b'{"message": "BODY_SENTINEL forbidden"}', status=403)
    api.answer("/big", {"items": ["x" * 100]})
    async with api.serving():
        kube = KubeApi.in_cluster(environ(api), mounted(tmp_path / "sa", cert))
        with pytest.raises(KubeError) as refused:
            await kube.list(PODS, {})

        assert str(refused.value) == "HTTP 403"
        assert refused.value.status == 403
        assert refused.value.__context__ is None and refused.value.__cause__ is None

        small = KubeApi(
            "127.0.0.1",
            api.port,
            lambda: "t",
            ssl.create_default_context(cafile=str(cert)),
            max_body=50,
        )
        with pytest.raises(KubeError, match="above 50 bytes"):
            await small.list("/big", {})
