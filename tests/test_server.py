import pytest

from mini_redis.protocol import CommandError
from mini_redis.server import Server


@pytest.fixture
def server(tmp_path):
    return Server(log_path=str(tmp_path / "append.log"))


def test_set_and_get(server):
    server.set(b"a", b"1")
    assert server.get(b"a") == b"1"


def test_get_missing_key_returns_none(server):
    assert server.get(b"missing") is None


def test_delete(server):
    server.set(b"a", b"1")
    assert server.delete(b"a") == 1
    assert server.delete(b"a") == 0
    assert server.get(b"a") is None


def test_flush(server):
    server.set(b"a", b"1")
    server.set(b"b", b"2")
    assert server.flush() == 2
    assert server.get(b"a") is None


def test_mset_and_mget(server):
    server.mset(b"a", b"1", b"b", b"2")
    assert server.mget(b"a", b"b", b"c") == [b"1", b"2", None]


def test_mset_requires_even_args(server):
    with pytest.raises(CommandError):
        server.mset(b"a", b"1", b"b")


def test_incr_and_decr(server):
    assert server.incr(b"counter") == 1
    assert server.incr(b"counter") == 2
    assert server.decr(b"counter") == 1


def test_incrby_on_non_integer_value_raises(server):
    server.set(b"a", b"not-a-number")
    with pytest.raises(CommandError):
        server.incrby(b"a", 1)


def test_list_push_pop_order(server):
    server.rpush(b"queue", b"job1")
    server.rpush(b"queue", b"job2")
    assert server.llen(b"queue") == 2
    assert server.lpop(b"queue") == b"job1"
    assert server.rpop(b"queue") == b"job2"


def test_lrange(server):
    for v in (b"a", b"b", b"c"):
        server.rpush(b"list", v)
    assert server.lrange(b"list", 0, -1) == [b"a", b"b", b"c"]
    assert server.lrange(b"list", 1, 1) == [b"b"]


def test_expire_and_ttl(server):
    server.set(b"a", b"1")
    assert server.ttl(b"a") == -1  # no expiry set
    server.expire(b"a", 100)
    ttl = server.ttl(b"a")
    assert 0 < ttl <= 100


def test_ttl_on_missing_key(server):
    assert server.ttl(b"missing") == -2


def test_persist_clears_expiry(server):
    server.set(b"a", b"1")
    server.expire(b"a", 100)
    assert server.persist(b"a") == 1
    assert server.ttl(b"a") == -1


def test_persistence_replay(tmp_path):
    log_path = str(tmp_path / "append.log")

    s1 = Server(log_path=log_path)
    s1.set(b"a", b"1")
    s1.incr(b"counter")
    s1.rpush(b"queue", b"job1")

    s2 = Server(log_path=log_path)
    assert s2.get(b"a") == b"1"
    assert s2.get(b"counter") == 1
    assert s2.lrange(b"queue", 0, -1) == [b"job1"]
