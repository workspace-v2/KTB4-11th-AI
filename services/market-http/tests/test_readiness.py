import asyncio
import threading
from types import SimpleNamespace

from fastapi.testclient import TestClient
from market_http.app import create_app
from market_http.observability.prometheus import MarketMetrics
from market_http.readiness import DependencyReadiness
from redis.exceptions import ConnectionError as RedisConnectionError

from .test_market_subscription import FakeValkey


def test_probes_separate_dependency_failure_and_shutdown_from_liveness():
    ready = True

    async def check():
        return ready

    metrics = MarketMetrics()
    with TestClient(
        create_app(FakeValkey(), "unused", readiness_check=check, prometheus=metrics)
    ) as client:
        assert client.get("/readyz").status_code == 200
        ready = False
        assert client.get("/readyz").status_code == 503
        assert client.get("/livez").status_code == client.get("/health").status_code == 200
        ready = True
        assert client.get("/readyz").status_code == 200
        metrics.shutting_down = True
        assert client.get("/readyz").status_code == 503
        assert client.get("/livez").status_code == 200


def test_readiness_fails_closed_without_dependency_checker():
    with TestClient(create_app(FakeValkey(), "unused")) as client:
        assert client.get("/readyz").status_code == 503
        assert "/readyz" not in client.get("/openapi.json").json()["paths"]


def test_readiness_tracks_reconnect_acknowledgements():
    async def check():
        return True

    valkey = FakeValkey()
    app = create_app(valkey, "unused", readiness_check=check)

    async def reconnect_started():
        async with asyncio.timeout(5):
            while len(valkey.pubsubs) < 2:
                await asyncio.sleep(0.01)
            await valkey.pubsubs[1].subscribed.wait()

    async def acknowledge():
        for channel in ("market:prices", "market:orderbooks"):
            await valkey.pubsubs[1].acks.put({"type": "subscribe", "channel": channel})
        async with asyncio.timeout(5):
            while not app.state.market_subscription.is_ready():
                await asyncio.sleep(0.01)

    with TestClient(app) as client:
        assert client.get("/readyz").status_code == 200
        valkey.acknowledge = False
        client.portal.call(valkey.pubsubs[0].messages.put, RedisConnectionError("synthetic"))
        client.portal.call(reconnect_started)
        assert client.get("/readyz").status_code == 503
        assert client.get("/livez").status_code == 200
        client.portal.call(acknowledge)
        assert client.get("/readyz").status_code == 200
    assert not app.state.market_subscription.is_ready()
    assert all(pubsub.closed for pubsub in valkey.pubsubs)


def test_dependency_checks_handle_redis_and_datastore_failures():
    async def scenario():
        async def ping():
            return True

        probe = DependencyReadiness(SimpleNamespace(ping=ping), None, "unused", 1)
        probe._datastores = lambda: None
        assert await probe()

        def failed():
            raise OSError("synthetic datastore unavailable")

        probe._datastores = failed
        assert not await probe()

        async def unavailable():
            raise RedisConnectionError("synthetic")

        probe.valkey.ping = unavailable
        assert not await probe()

    asyncio.run(scenario())


def test_slow_dependency_does_not_accumulate_parallel_workers():
    async def scenario():
        async def ping():
            return True

        release = threading.Event()
        calls = []

        def slow():
            calls.append(1)
            release.wait(5)

        probe = DependencyReadiness(SimpleNamespace(ping=ping), None, "unused", 0.02)
        probe._datastores = slow
        try:
            assert not await probe()
            assert not await probe()
            assert not await probe()
            assert len(calls) == 1
        finally:
            release.set()
            assert await probe._pending

    asyncio.run(scenario())
