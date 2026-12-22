import pytest
from support.fake_http import FakeHttp

from asyncnacos.auth import AccessKeyAuth
from asyncnacos.exceptions import UnavailableError
from asyncnacos.protocol import Resource
from asyncnacos.utils.backoff import Backoff

# Vectors derived from the signing steps of the Java client with openssl, at 2023-11-14T22:13:20.123Z.
_NOW = 1700000000.123


def _auth(*, region_id: str | None = None) -> AccessKeyAuth:
    return AccessKeyAuth("ak1", "sk1", region_id=region_id, clock=lambda: _NOW)


@pytest.mark.anyio
async def test_the_login_signs_with_the_provider_itself_and_sends_nothing() -> None:
    auth = _auth()
    http = FakeHttp(lambda call: UnavailableError("no request expected"))

    async with auth.login(http, tuple, scheme="http", context_path="/nacos", timeout=1.0, backoff=Backoff()) as signer:
        pass

    assert signer is auth
    assert http.calls == []


def test_config_signs_tenant_group_and_timestamp() -> None:
    headers = _auth().headers(Resource(module="config", namespace="ns1", group="DEFAULT_GROUP", name="d"))

    assert headers == {
        "Spas-AccessKey": "ak1",
        "Timestamp": "1700000000123",
        "Spas-Signature": "5B+S0CKCFsQAX6Y31fopWzD76yY=",
    }


@pytest.mark.parametrize(
    ("resource", "signature"),
    [
        pytest.param(
            Resource(module="config", group="DEFAULT_GROUP", name="d"), "tetvyECsSleWY4cK4O7YB+/uisA=", id="group-only"
        ),
        pytest.param(Resource(module="config", name="d"), "JpGpGQIRJx/avj5p6wYbaDb/xFY=", id="timestamp-only"),
    ],
)
def test_config_without_namespace_signs_the_group_alone(resource: Resource, signature: str) -> None:
    assert _auth().headers(resource)["Spas-Signature"] == signature


def test_naming_signs_timestamp_and_grouped_service_name() -> None:
    headers = _auth().headers(Resource(module="naming", namespace="ns1", group="DEFAULT_GROUP", name="svc"))

    assert headers == {
        "ak": "ak1",
        "data": "1700000000123@@DEFAULT_GROUP@@svc",
        "signature": "R2TLtMZcELKJRQEBRnTmKQCKuQY=",
    }


def test_naming_keeps_a_name_that_already_has_its_group() -> None:
    headers = _auth().headers(Resource(module="naming", group="other", name="DEFAULT_GROUP@@svc"))

    assert headers["data"] == "1700000000123@@DEFAULT_GROUP@@svc"


def test_naming_without_a_service_signs_the_timestamp_alone() -> None:
    headers = _auth().headers(Resource(module="naming"))

    assert headers == {"ak": "ak1", "data": "1700000000123", "signature": "JpGpGQIRJx/avj5p6wYbaDb/xFY="}


def test_lock_sends_only_the_access_key() -> None:
    assert _auth(region_id="cn-hangzhou").headers(Resource(module="lock", name="k")) == {"ak": "ak1"}


def test_ai_signs_namespace_group_and_timestamp_as_config_does() -> None:
    headers = _auth().headers(Resource(module="ai", namespace="ns1", group="DEFAULT_GROUP", name="server"))

    assert headers == {
        "Spas-AccessKey": "ak1",
        "Timestamp": "1700000000123",
        "Spas-Signature": "5B+S0CKCFsQAX6Y31fopWzD76yY=",
    }


def test_ai_signs_a_blank_namespace_too_unlike_config() -> None:
    ai = _auth().headers(Resource(module="ai", group="DEFAULT_GROUP"))["Spas-Signature"]
    config = _auth().headers(Resource(module="config", group="DEFAULT_GROUP"))["Spas-Signature"]

    # HMAC-SHA1 of "+DEFAULT_GROUP+1700000000123" with the key "sk1".
    assert (ai, ai != config) == ("t0KqBiw79+IT07mH8RJtqE3roNw=", True)


def test_ai_v4_signs_with_the_derived_key() -> None:
    headers = _auth(region_id="cn-hangzhou").headers(Resource(module="ai", namespace="ns1", group="DEFAULT_GROUP"))

    assert headers["signatureVersion"] == "v4"
    assert headers["Spas-Signature"] == "5+m00E6leG7qESTlNE1HPqb5yyY="


def test_config_v4_signs_with_the_derived_key() -> None:
    headers = _auth(region_id="cn-hangzhou").headers(Resource(module="config", namespace="ns1", group="DEFAULT_GROUP"))

    assert headers["signatureVersion"] == "v4"
    assert headers["Spas-Signature"] == "5+m00E6leG7qESTlNE1HPqb5yyY="


def test_naming_v4_signs_with_the_derived_key() -> None:
    headers = _auth(region_id="cn-hangzhou").headers(Resource(module="naming", group="DEFAULT_GROUP", name="svc"))

    assert headers["signatureVersion"] == "v4"
    assert headers["signature"] == "k2vww4jJXKLp/i8Zuot3RyRB6tI="


@pytest.mark.parametrize(("access_key", "secret_key"), [("", "sk"), ("ak", " ")])
def test_blank_credentials_are_rejected(access_key: str, secret_key: str) -> None:
    with pytest.raises(ValueError, match="must not be blank"):
        AccessKeyAuth(access_key, secret_key)


def test_repr_hides_the_secret_key() -> None:
    assert "sk1" not in repr(_auth())
