import pytest

from orders import system as sysmod
from orders.system import Broker, Db, OrderSystem


@pytest.fixture
def sys_():
    s = OrderSystem(Db(), Broker())
    s.add_stock("widget", 10)
    return s


def test_happy_path_confirms_order_and_reserves_stock(sys_):
    sys_.place_order("o1", "widget", 3, 50.0)
    sys_.run_until_idle()
    assert sys_.order_status("o1") == "CONFIRMED"
    assert sys_.stock("widget") == 7


def test_insufficient_stock_cancels_without_charging(sys_):
    sys_.place_order("o2", "widget", 99, 50.0)
    sys_.run_until_idle()
    assert sys_.order_status("o2") == "CANCELLED"
    assert sys_.stock("widget") == 10
    assert sys_.broker.log["PaymentSucceeded"] == [] and sys_.broker.log["PaymentFailed"] == []


def test_payment_failure_compensates_by_releasing_stock(sys_):
    sys_.place_order("o3", "widget", 4, 5000.0)  # over the limit: declined
    sys_.run_until_idle()
    assert sys_.order_status("o3") == "CANCELLED"
    assert sys_.stock("widget") == 10  # reserved then released by the saga


def test_relay_crash_causes_duplicate_delivery_but_stock_moves_once(sys_):
    sys_.place_order("o4", "widget", 3, 50.0)
    with pytest.raises(RuntimeError):
        sys_.relay(crash_after=1)  # published, but the outbox row is still unpublished
    sys_.relay()                   # retry publishes the same event again
    assert len(sys_.broker.log["OrderPlaced"]) == 2
    sys_.run_until_idle()
    assert sys_.stock("widget") == 7  # the duplicate was recognized by the processed table
    assert sys_.order_status("o4") == "CONFIRMED"


def test_consumer_crash_rolls_back_effects_then_retries_cleanly(sys_, monkeypatch):
    sys_.place_order("o5", "widget", 2, 50.0)
    sys_.relay()
    original = sysmod.inventory_handler
    calls = {"n": 0}

    def flaky(c, ev):
        calls["n"] += 1
        if calls["n"] == 1:
            original(c, ev)  # do the work...
            raise RuntimeError("crash before commit")  # ...then fail: the transaction must roll back
        original(c, ev)

    with pytest.raises(RuntimeError):
        sys_.consume("inventory", ["OrderPlaced"], flaky)
    assert sys_.stock("widget") == 10  # the failed attempt's stock change was rolled back

    sys_.run_until_idle()
    assert sys_.stock("widget") == 8  # exactly one reservation after the successful retry
    assert sys_.order_status("o5") == "CONFIRMED"


def test_events_are_emitted_only_when_the_order_commits(sys_):
    with pytest.raises(Exception):
        sys_.place_order("o6", "widget", 1, 1.0)
        sys_.place_order("o6", "widget", 1, 1.0)  # duplicate primary key fails the second insert
    assert sys_.order_status("o6") == "PENDING"
    assert len(sys_.db.all("SELECT * FROM outbox WHERE type='OrderPlaced'")) == 1
