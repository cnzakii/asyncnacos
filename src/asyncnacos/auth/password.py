"""PasswordAuth: username and password login with token refresh."""

import logging
import math
import random
from collections.abc import AsyncGenerator, Callable, Mapping, Sequence
from contextlib import asynccontextmanager

import anyio
import msgspec

from asyncnacos.exceptions import AuthError, NacosError, ServerError, UnavailableError
from asyncnacos.protocol import Resource
from asyncnacos.transport.address import Address
from asyncnacos.transport.http.base import REFUSED, HttpResponse, HttpTransport
from asyncnacos.transport.rpc import Signer
from asyncnacos.utils.background import background
from asyncnacos.utils.backoff import Backoff
from asyncnacos.utils.failure import report_failure, report_recovery

__all__ = ["PasswordAuth"]

_logger = logging.getLogger(__name__)

_LOGIN_V3 = "/v3/auth/user/login"
_LOGIN_V1 = "/v1/auth/users/login"
_MISSING = frozenset({404, 501})


class _LoginResult(msgspec.Struct, rename="camel"):
    access_token: str = ""
    token_ttl: int | None = None


class _Token:
    """The Signer of a password login, whose token the refresh task replaces.

    Attributes:
        value: The access token.
        wanted: Set when a refresh is asked for, until the next login attempt starts.
    """

    def __init__(self, value: str, min_relogin: float) -> None:
        self.value = value
        self.wanted = anyio.Event()
        self._min_relogin = min_relogin
        self._attempted = anyio.current_time()

    def headers(self, resource: Resource) -> Mapping[str, str]:
        return {"accessToken": self.value}

    def refresh(self) -> None:
        if anyio.current_time() - self._attempted >= self._min_relogin:
            self.wanted.set()

    def attempt(self) -> None:
        """Note that a login attempt starts, which answers the refreshes asked for so far."""
        self._attempted = anyio.current_time()
        self.wanted = anyio.Event()

    def __repr__(self) -> str:
        return "_Token(...)"


class _Login:
    """The login calls of one `PasswordAuth.login` context, which remember the path each server answered."""

    def __init__(
        self, username: str, password: str, http: HttpTransport, *, scheme: str, context_path: str, timeout: float
    ) -> None:
        self._username = username
        self._password = password
        self._http = http
        self._scheme = scheme
        self._context_path = context_path
        self._timeout = timeout
        self._paths: dict[Address, str] = {}

    async def token(self, servers: Sequence[Address]) -> _LoginResult:
        """Log in to the first server that accepts the credentials.

        Raises:
            AuthError: A server refused the credentials, or answered without a token.
            ServerError: A server answered with another failure and no server logged in.
            UnavailableError: No server answered.
        """
        failure: NacosError = UnavailableError("No server answered the login")
        for server in servers:
            try:
                return await self._login(server)
            except (ServerError, UnavailableError) as exc:
                # Not through the failure policy, whose recovery a later success of the calling task would report.
                _logger.warning("Could not log in to %s; trying the next server: %s", server, exc.message)
                if isinstance(exc, ServerError):
                    failure = exc
        raise failure

    async def _login(self, server: Address) -> _LoginResult:
        response = await self._post(server)
        if response.status in REFUSED:
            raise AuthError(f"{server} refused the login with HTTP {response.status}", status=response.status)
        if response.status != 200:
            raise ServerError(f"{server} answered the login with HTTP {response.status}", status=response.status)
        try:
            result = msgspec.json.decode(response.body, type=_LoginResult)
        except msgspec.DecodeError as exc:
            raise ServerError(f"{server} answered the login with an unreadable body") from exc
        if not result.access_token:
            raise AuthError(f"{server} answered the login with no access token")
        _logger.info("Logged in to %s as %s", server, self._username)
        return result

    async def _post(self, server: Address) -> HttpResponse:
        # A server without the 3.x login path is asked on the 1.x/2.x one; the path it answers is asked first next time.
        remembered = self._paths.get(server, _LOGIN_V3)
        for path in (remembered, _LOGIN_V1 if remembered == _LOGIN_V3 else _LOGIN_V3):
            response = await self._http.send(
                "POST",
                f"{self._scheme}://{server}{self._context_path}{path}",
                params={"username": self._username},
                form={"password": self._password},
                timeout=self._timeout,
            )
            if response.status not in _MISSING:
                self._paths[server] = path
                break
        return response


class PasswordAuth:
    """Logs in with a username and password, and sends the access token it gets back.

    The token is renewed in the background before it expires. If the server gives it no lifetime, it is renewed only
    when a server refuses it.

    When a server refuses the token, for example after a restart with a new token key, the client logs in again at
    once. It does so at most once per `min_relogin` seconds, because a new login does not always help, such as when
    the user lacks a permission.
    """

    def __init__(self, username: str, password: str, *, min_relogin: float = 5.0) -> None:
        """Store the credentials. Nothing is sent until `login` is entered.

        Args:
            username: The Nacos user name.
            password: The password of the user.
            min_relogin: The minimum number of seconds between a login attempt and the next one that a refused
                request triggers.

        Raises:
            ValueError: `min_relogin` is negative.
        """
        if min_relogin < 0:
            raise ValueError("min_relogin must not be negative")

        self._username = username
        self._password = password
        self._min_relogin = min_relogin

    @property
    def username(self) -> str:
        """The Nacos user name. The password is not exposed."""
        return self._username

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
        """Log in, then renew the token in the background until the context exits; see `AuthProvider.login`.

        If a renewal fails, the old token stays in use and the renewal is retried with the backoff.
        """
        login = _Login(self._username, self._password, http, scheme=scheme, context_path=context_path, timeout=timeout)
        result = await login.token(servers())
        token = _Token(result.access_token, self._min_relogin)
        async with background(_refresh, login, servers, token, _refresh_delay(result.token_ttl), backoff):
            yield token

    def __repr__(self) -> str:
        return f"PasswordAuth(username={self._username!r})"


async def _refresh(
    login: _Login,
    servers: Callable[[], Sequence[Address]],
    token: _Token,
    delay: float,
    backoff: Backoff,
) -> None:
    delays = backoff.delays()
    while True:
        with anyio.move_on_after(delay):
            await token.wanted.wait()
        token.attempt()
        try:
            result = await login.token(servers())
        except Exception as exc:
            delay = next(delays)
            report_failure(exc, "renew the access token", delay)
            continue
        report_recovery()
        token.value = result.access_token
        delay = _refresh_delay(result.token_ttl)
        delays = backoff.delays()


def _refresh_delay(ttl: int | None) -> float:
    # A server that gives no lifetime, or none that a token could live, leaves the renewal to a refusal.
    if ttl is None or ttl <= 0:
        return math.inf

    # At a random point, so that many clients do not log in together.
    return ttl * random.uniform(0.8, 0.9)
