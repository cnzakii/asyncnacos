import uuid
from typing import Any

import anyio
import pytest
from support.nacos_server import NacosServer
from support.tcp_proxy import TcpProxy

from asyncnacos.auth import PasswordAuth
from asyncnacos.exceptions import LockLostError, ServerError, UnsupportedError
from asyncnacos.lock import LockClient
from asyncnacos.utils.backoff import Backoff

pytestmark = [pytest.mark.nacos, pytest.mark.anyio]

_FAST = Backoff(initial=0.1, maximum=0.5)


@pytest.fixture
def key(nacos_server: NacosServer) -> str:
    """A lock no other test uses; locks need Nacos 3.3 or later."""
    if nacos_server.release < (3, 3):
        pytest.skip("locks need Nacos 3.3 or later")
    return f"asyncnacos-{uuid.uuid4().hex[:12]}"


def _client(server: NacosServer, credentials: PasswordAuth | None, **options: Any) -> LockClient:
    return LockClient(servers=[str(server.address)], auth=credentials, timeout=10, **options)


def _through(proxy: TcpProxy, server: NacosServer, credentials: PasswordAuth | None) -> LockClient:
    """A client whose gRPC connection goes through `proxy`, while its login goes to the server directly."""
    return _client(server, credentials, grpc_port_offset=proxy.port - server.address.port, backoff=_FAST)


async def _free(client: LockClient, key: str) -> bool:
    """Return whether `client` takes lock `key` without waiting, which it then releases at once."""
    lease = await client.try_acquire(key)
    if lease is not None:
        await lease.release()
    return lease is not None


async def test_a_held_lock_refuses_other_owners_until_its_block_ends(
    nacos_server: NacosServer, credentials: PasswordAuth | None, key: str
) -> None:
    with anyio.fail_after(20):
        async with _client(nacos_server, credentials) as first, _client(nacos_server, credentials) as second:
            async with first.lock(key, ttl=30) as lease:
                refused, again = await _free(second, key), await _free(first, key)
            granted = await _free(second, key)

    assert (lease.key, refused, again, granted) == (key, False, False, True)


async def test_a_waiting_lock_is_granted_soon_after_the_holder_leaves(
    nacos_server: NacosServer, credentials: PasswordAuth | None, key: str
) -> None:
    acquired = anyio.Event()

    async def wait(client: LockClient) -> None:
        async with client.lock(key):
            acquired.set()

    with anyio.fail_after(20):
        async with (
            _client(nacos_server, credentials) as first,
            _client(nacos_server, credentials) as second,
            anyio.create_task_group() as task_group,
        ):
            async with first.lock(key):
                task_group.start_soon(wait, second)
                # The waiter has long joined the queue when the holder leaves.
                await anyio.sleep(1)
                waited = not acquired.is_set()
            # The waiter asks again only every 5 seconds, so a grant within 3 comes from the notification.
            with anyio.fail_after(3):
                await acquired.wait()

    assert waited


async def test_renewal_keeps_a_lock_past_its_ttl(
    nacos_server: NacosServer, credentials: PasswordAuth | None, key: str
) -> None:
    with anyio.fail_after(20):
        async with (
            _client(nacos_server, credentials) as first,
            _client(nacos_server, credentials) as second,
            first.lock(key, ttl=2),
        ):
            await anyio.sleep(4)
            refused = not await _free(second, key)

    assert refused


async def test_without_renewal_a_lock_held_past_its_ttl_is_lost(
    nacos_server: NacosServer, credentials: PasswordAuth | None, key: str
) -> None:
    with anyio.fail_after(20), pytest.raises(LockLostError, match="its TTL ran out without renewal"):
        async with _client(nacos_server, credentials) as client, client.lock(key, ttl=2, renew=False):
            await anyio.sleep_forever()


async def test_a_cancelled_holder_frees_the_lock_without_waiting_for_its_ttl(
    nacos_server: NacosServer, credentials: PasswordAuth | None, key: str
) -> None:
    with anyio.fail_after(20):
        async with _client(nacos_server, credentials) as first, _client(nacos_server, credentials) as second:
            with anyio.CancelScope() as scope:
                async with first.lock(key, ttl=60):
                    scope.cancel()
                    await anyio.sleep_forever()
            with anyio.fail_after(3):
                while not await _free(second, key):
                    await anyio.sleep(0.1)


async def test_an_acquired_lease_refuses_other_owners_until_it_is_released(
    nacos_server: NacosServer, credentials: PasswordAuth | None, key: str
) -> None:
    with anyio.fail_after(20):
        async with _client(nacos_server, credentials) as first, _client(nacos_server, credentials) as second:
            lease = await first.acquire(key, ttl=30)
            held = lease.held
            refused = await second.try_acquire(key)
            await lease.release()
            granted = await second.try_acquire(key)
            assert granted is not None
            granted_held = granted.held
            await granted.release()

    assert (lease.key, held, refused, lease.held, granted_held, granted.held) == (key, True, None, False, True, False)


async def test_an_acquired_lease_is_renewed_past_its_ttl_and_a_waiting_acquire_gets_the_lock_at_its_release(
    nacos_server: NacosServer, credentials: PasswordAuth | None, key: str
) -> None:
    acquired = anyio.Event()

    async def wait(client: LockClient) -> None:
        lease = await client.acquire(key, timeout=15)
        acquired.set()
        await lease.release()

    with anyio.fail_after(30):
        async with (
            _client(nacos_server, credentials) as first,
            _client(nacos_server, credentials) as second,
            anyio.create_task_group() as task_group,
        ):
            lease = await first.acquire(key, ttl=2)
            task_group.start_soon(wait, second)
            await anyio.sleep(4)
            renewed = (lease.held, acquired.is_set())
            await lease.release()
            # The waiter asks again only every 5 seconds, so a grant within 3 comes from the notification.
            with anyio.fail_after(3):
                await acquired.wait()

    assert renewed == (True, False)


async def test_closing_the_connection_of_the_holder_loses_an_acquired_lease_and_frees_the_lock(
    nacos_server: NacosServer, credentials: PasswordAuth | None, key: str
) -> None:
    with anyio.fail_after(30):
        async with (
            TcpProxy(nacos_server.address.host, nacos_server.address.port + 1000) as proxy,
            _through(proxy, nacos_server, credentials) as holder,
            _client(nacos_server, credentials) as other,
        ):
            lease = await holder.acquire(key, ttl=60)
            proxy.cut()
            # Far below the TTL, so only the closed connection loses the lease and frees the lock.
            with anyio.fail_after(2):
                while lease.held:
                    await anyio.sleep(0.05)
            with pytest.raises(LockLostError, match="the connection that held it closed"):
                await lease.release()
            taken = await other.acquire(key, ttl=60, timeout=5)
            await taken.release()

    assert (lease.held, taken.key) == (False, key)


async def test_locks_raise_unsupported_on_nacos_2(nacos_server: NacosServer, credentials: PasswordAuth | None) -> None:
    if nacos_server.version != 2:
        pytest.skip("needs a Nacos 2 server")

    with anyio.fail_after(20):
        async with _client(nacos_server, credentials) as client:
            with pytest.raises(UnsupportedError, match="Nacos 3"):
                async with client.lock("asyncnacos-unsupported"):
                    pass
            with pytest.raises(UnsupportedError, match="Nacos 3"):
                await client.try_acquire("asyncnacos-unsupported")


async def test_waiters_acquire_in_queue_order_when_the_lock_is_held_past_their_wait_time(
    nacos_server: NacosServer, credentials: PasswordAuth | None, key: str
) -> None:
    order: list[str] = []

    async def wait(client: LockClient, name: str) -> None:
        async with client.lock(key):
            order.append(name)

    with anyio.fail_after(60):
        async with (
            _client(nacos_server, credentials) as holder,
            _client(nacos_server, credentials) as second,
            _client(nacos_server, credentials) as third,
            _client(nacos_server, credentials) as fourth,
            anyio.create_task_group() as task_group,
            holder.lock(key, ttl=5),
        ):
            for name, client in [("second", second), ("third", third), ("fourth", fourth)]:
                task_group.start_soon(wait, client, name)
                # Each waiter joins the queue before the next one starts.
                await anyio.sleep(1)
            # The server keeps a waiter queued for 15 seconds after it last asked to join.
            await anyio.sleep(20)

    assert order == ["second", "third", "fourth"]


async def test_closing_the_connection_of_the_holder_ends_its_block_at_once_and_frees_the_lock(
    nacos_server: NacosServer, credentials: PasswordAuth | None, key: str
) -> None:
    entered = anyio.Event()
    errors: list[str] = []

    async def hold(holder: LockClient) -> None:
        try:
            async with holder.lock(key, ttl=60):
                entered.set()
                await anyio.sleep_forever()
        except LockLostError as exc:
            errors.append(str(exc))

    with anyio.fail_after(30):
        async with (
            TcpProxy(nacos_server.address.host, nacos_server.address.port + 1000) as proxy,
            _through(proxy, nacos_server, credentials) as holder,
            _client(nacos_server, credentials) as other,
        ):
            async with anyio.create_task_group() as task_group:
                task_group.start_soon(hold, holder)
                await entered.wait()
                proxy.cut()
                cut = anyio.current_time()
            lost = anyio.current_time() - cut
            async with other.lock(key, ttl=60):
                acquired = anyio.current_time() - cut

    # Far below the TTL, so only the closed connection ended the block and freed the lock.
    assert (errors, lost < 2, acquired < 5) == (
        [f"Lock {key} was lost: the connection that held it closed"],
        True,
        True,
    )


async def test_a_cancelled_waiter_never_frees_the_lock_of_another_holder(
    nacos_server: NacosServer, credentials: PasswordAuth | None, key: str
) -> None:
    refused: list[bool] = []

    with anyio.fail_after(60):
        async with (
            _client(nacos_server, credentials) as holder,
            _client(nacos_server, credentials) as waiter,
            _client(nacos_server, credentials) as other,
            holder.lock(key, ttl=30),
        ):
            for _ in range(5):
                with pytest.raises(TimeoutError):
                    async with waiter.lock(key, timeout=0.5):
                        pass
                refused.append(not await _free(other, key))

    assert refused == [True] * 5


async def test_nacos_3_0_to_3_2_refuse_the_lock_type_of_3_3(
    nacos_server: NacosServer, credentials: PasswordAuth | None
) -> None:
    if not (3,) <= nacos_server.release < (3, 3):
        pytest.skip("needs Nacos 3.0 to 3.2, which lack the lock type of 3.3")
    key = f"asyncnacos-{uuid.uuid4().hex[:12]}"

    with anyio.fail_after(20):
        async with _client(nacos_server, credentials) as client:
            with pytest.raises(ServerError, match="NON_REENTRANT"):
                async with client.lock(key):
                    pass
            with pytest.raises(ServerError, match="NON_REENTRANT"):
                await client.try_acquire(f"{key}-try")
