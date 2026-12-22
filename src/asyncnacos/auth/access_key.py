"""AccessKeyAuth: access key and secret key request signatures."""

import base64
import hashlib
import hmac
import time
from collections.abc import AsyncGenerator, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime

from asyncnacos.protocol import Resource
from asyncnacos.transport.address import Address
from asyncnacos.transport.http.base import HttpTransport
from asyncnacos.transport.rpc import Signer
from asyncnacos.utils.backoff import Backoff

__all__ = ["AccessKeyAuth"]

_V4_PRODUCT = "mse-nacos"
_V4_KEY_PREFIX = "aliyun_v4"
_V4_KEY_SUFFIX = "aliyun_v4_request"


class AccessKeyAuth:
    """Signs each request with an access key and a secret key; `login` yields the provider itself as the signer.

    Config and AI requests carry `Spas-AccessKey`, `Timestamp` and `Spas-Signature`; naming requests carry `ak`,
    `data` and `signature`; lock requests carry `ak` only. With a region, `signatureVersion: v4` is added where a
    signature is made, which then uses a key derived from the secret key.
    """

    def __init__(
        self, access_key: str, secret_key: str, *, region_id: str | None = None, clock: Callable[[], float] = time.time
    ) -> None:
        """Store the credentials.

        Args:
            access_key: The access key.
            secret_key: The secret key that signs requests.
            region_id: The region of the server. When set, signatures use a key derived from the secret key, the
                current UTC date and this region (signature version v4) instead of the secret key itself.
            clock: Returns the current time in seconds since the epoch, which the signatures include.

        Raises:
            ValueError: The access key or the secret key is blank.
        """
        if not access_key.strip() or not secret_key.strip():
            raise ValueError("The access key and the secret key must not be blank")

        self._access_key = access_key
        self._secret_key = secret_key
        self._region_id = region_id or None
        self._clock = clock

    @asynccontextmanager
    async def login(
        self,
        http: HttpTransport,
        servers: Callable[[], Sequence[Address]],
        *,
        scheme: str,
        context_path: str,
        timeout: float,
        backoff: Backoff,
    ) -> AsyncGenerator[Signer]:
        """Yield this provider, whose credentials need no login and never expire."""
        yield self

    def refresh(self) -> None:
        """Do nothing: the credentials never go stale."""

    def headers(self, resource: Resource) -> Mapping[str, str]:
        """Return the signature headers of one request on `resource`."""
        if resource.module == "lock":
            return {"ak": self._access_key}

        now = self._clock()
        timestamp = str(int(now * 1000))
        key = self._secret_key if self._region_id is None else self._v4_key(now, self._region_id)
        version = {} if self._region_id is None else {"signatureVersion": "v4"}
        if resource.module == "naming":
            data = _naming_data(resource, timestamp)
            return {**version, "ak": self._access_key, "data": data, "signature": _sign(data, key)}
        text = _config_text(resource, timestamp) if resource.module == "config" else _ai_text(resource, timestamp)
        signature = _sign(text, key)
        return {**version, "Spas-AccessKey": self._access_key, "Timestamp": timestamp, "Spas-Signature": signature}

    def __repr__(self) -> str:
        return f"AccessKeyAuth(access_key={self._access_key!r}, region_id={self._region_id!r})"

    def _v4_key(self, now: float, region_id: str) -> str:
        date = datetime.fromtimestamp(now, UTC).strftime("%Y%m%d")
        key = f"{_V4_KEY_PREFIX}{self._secret_key}".encode()
        for part in (date, region_id, _V4_PRODUCT, _V4_KEY_SUFFIX):
            key = hmac.digest(key, part.encode(), hashlib.sha256)
        return base64.b64encode(key).decode()


def _config_text(resource: Resource, timestamp: str) -> str:
    scope = f"{resource.namespace}+{resource.group}" if resource.namespace.strip() else resource.group
    return f"{scope}+{timestamp}" if scope.strip() else timestamp


def _ai_text(resource: Resource, timestamp: str) -> str:
    # Unlike a configuration, an AI request signs its namespace and group even when they are blank; see
    # alibaba/nacos@3.3.1:client-basic/src/main/java/com/alibaba/nacos/client/auth/ram/injector/AiResourceInjector.java:69
    return f"{resource.namespace}+{resource.group}+{timestamp}"


def _naming_data(resource: Resource, timestamp: str) -> str:
    name = resource.name
    if "@@" not in name and resource.group.strip():
        name = f"{resource.group}@@{name}"
    return f"{timestamp}@@{name}" if name else timestamp


def _sign(text: str, key: str) -> str:
    return base64.b64encode(hmac.digest(key.encode(), text.encode(), hashlib.sha1)).decode()
