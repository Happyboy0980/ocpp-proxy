"""Transaction ids are translated between the charger and each service."""

import asyncio
import json

import pytest

from src.ocpp_proxy import ocpp_service_manager as osm


class Conn:
    """A backend service: records what it gets, start answers are optional."""

    def __init__(self, tx=None):
        self.sent, self.inbox, self.tx = [], asyncio.Queue(), tx

    async def send(self, raw):
        msg = json.loads(raw)
        self.sent.append(msg)
        if msg[0] == 2 and msg[2] == "StartTransaction" and self.tx:
            asyncio.get_running_loop().call_later(0.02, self.answer, msg[1], self.tx)
            self.tx += 1

    def answer(self, uid, tx):
        self.inbox.put_nowait(json.dumps([3, uid, {"transactionId": tx}]))

    def __aiter__(self):
        return self

    async def __anext__(self):
        return await self.inbox.get()


class Adapter:
    def __init__(self):
        self.calls = []

    async def proxy_call_to_charger(self, conn, uid, action, payload):
        self.calls.append((action, payload))


@pytest.fixture
def make(tmp_path, monkeypatch):
    monkeypatch.setattr(osm, "TX_STATE_FILE", str(tmp_path / "tx.json"))
    tasks = []

    def _make(conn, manager=None, name="ha"):
        manager = manager or osm.OCPPServiceManager(object())
        client = osm.RawOCPPServiceClient(name, conn, service_manager=manager)
        client.adapter = Adapter()
        client._get_adapter = lambda: client.adapter
        manager.services[name] = client
        tasks.append(asyncio.create_task(client.start()))
        return manager, client

    return _make


pytestmark = pytest.mark.asyncio
N = iter(range(10**6))


def start(connector=1, tag="T"):
    return json.dumps([2, f"u{next(N)}", "StartTransaction", {"connectorId": connector, "idTag": tag}])


def meter(tx, connector=1):
    return json.dumps(
        [2, f"u{next(N)}", "MeterValues", {"connectorId": connector, "transactionId": tx, "meterValue": []}]
    )


def stop(tx, **extra):
    return json.dumps([2, f"u{next(N)}", "StopTransaction", {"transactionId": tx, **extra}])


def ids(conn):
    return [(m[2], m[3].get("transactionId")) for m in conn.sent]


async def push(manager, *msgs):
    for m in msgs:
        await manager.forward_raw_to_services(m)
    await asyncio.sleep(0.25)


async def test_burst_keeps_order_and_reused_charger_ids(make):
    conn = Conn(500)
    manager, _ = make(conn)
    await push(manager, start(), meter(1), meter(1), stop(1), meter(1), start(), meter(1), stop(1))
    assert ids(conn) == [
        ("StartTransaction", None), ("MeterValues", 500), ("MeterValues", 500),
        ("StopTransaction", 500), ("MeterValues", 500),
        ("StartTransaction", None), ("MeterValues", 501), ("StopTransaction", 501),
    ]


async def test_each_service_gets_its_own_id(make):
    a, b = Conn(500), Conn(168)
    manager, _ = make(a)
    make(b, manager, "joulo")
    await push(manager, start(), meter(2), stop(2, idTag="T"))
    assert [i for _, i in ids(a)] == [None, 500, 500]
    assert [i for _, i in ids(b)] == [None, 168, 168]


async def test_survives_service_reconnect(make):
    manager, _ = make(Conn(500))
    await push(manager, start(), meter(2))
    conn = Conn()
    make(conn, manager)
    await push(manager, meter(2), stop(2))
    assert [i for _, i in ids(conn)] == [500, 500]


async def test_survives_proxy_restart(make):
    manager, _ = make(Conn(500))
    await push(manager, start(), meter(2))
    conn = Conn()
    manager, _ = make(conn)  # a new manager, as after a restart
    await push(manager, meter(2), stop(2), meter(2))
    assert [i for _, i in ids(conn)] == [500, 500, 500]


async def test_damaged_state_file_is_ignored(make):
    with open(osm.TX_STATE_FILE, "w") as f:
        f.write("{broken")
    conn = Conn(500)
    manager, _ = make(conn)
    await push(manager, start(), meter(2))
    assert ids(conn)[-1] == ("MeterValues", 500)


async def test_two_connectors(make):
    conn = Conn(500)
    manager, _ = make(conn)
    await push(manager, start(1, "A"), start(2, "B"), meter(8, 2), meter(7, 1), stop(7), stop(8))
    assert [i for _, i in ids(conn)] == [None, None, 501, 500, 500, 501]


async def test_unknown_session_and_other_messages_unchanged(make):
    conn = Conn(500)
    manager, _ = make(conn)
    sent = [meter(9), stop(9), json.dumps([2, "h", "Heartbeat", {}]),
            json.dumps([2, "m", "MeterValues", {"connectorId": 1, "meterValue": []}])]
    await push(manager, *sent)
    assert conn.sent == [json.loads(m) for m in sent]


async def test_stop_without_meter_values_uses_tag(make):
    conn = Conn(500)
    manager, _ = make(conn)
    await push(manager, start(), stop(3, idTag="T"))
    assert ids(conn)[-1] == ("StopTransaction", 500)


async def test_silent_service_does_not_block(make, monkeypatch):
    monkeypatch.setattr(osm, "START_TX_TIMEOUT", 0.05)
    conn = Conn()
    manager, _ = make(conn)
    await push(manager, start(), meter(2), meter(2))
    assert [i for _, i in ids(conn)] == [None, 2, 2]
    conn.answer(conn.sent[0][1], 500)  # late answer still counts
    await asyncio.sleep(0.02)
    await push(manager, meter(2))
    assert ids(conn)[-1] == ("MeterValues", 500)


async def test_commands_to_charger(make):
    conn = Conn(500)
    manager, client = make(conn)
    await push(manager, start(), meter(2))
    profile = {"connectorId": 1, "csChargingProfiles": {"transactionId": 500, "stackLevel": 1}}
    for action, payload in [
        ("SetChargingProfile", profile),
        ("RemoteStopTransaction", {"transactionId": 500}),
        ("RemoteStopTransaction", {"transactionId": 999}),
        ("SetChargingProfile", {"connectorId": 0, "csChargingProfiles": {"stackLevel": 1}}),
    ]:
        conn.inbox.put_nowait(json.dumps([2, "c", action, payload]))
    await asyncio.sleep(0.05)
    got = [p for _, p in client.adapter.calls]
    assert got[0]["csChargingProfiles"] == {"transactionId": 2, "stackLevel": 1}
    assert got[1] == {"transactionId": 2}
    assert got[2] == {"transactionId": 999}
    assert got[3] == {"connectorId": 0, "csChargingProfiles": {"stackLevel": 1}}
