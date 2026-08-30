import json
import time
from typing import Any

from gevent.pool import Pool
from gevent.server import StreamServer
from gevent import monkey

from mini_redis.protocol import ProtocolHandler, CommandError, Disconnect, Error


def _b64_encode(data: bytes) -> dict:
    import base64
    return {"__type__": "bytes", "b64": base64.b64encode(data).decode("ascii")}


def _b64_decode(obj: dict) -> bytes:
    import base64
    return base64.b64decode(obj["b64"].encode("ascii"))


def encode_for_log(obj: Any) -> Any:
    if isinstance(obj, bytes):
        return _b64_encode(obj)
    if isinstance(obj, list):
        return [encode_for_log(x) for x in obj]
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            out[encode_for_log(k)] = encode_for_log(v)
        return out
    return obj


def decode_from_log(obj: Any) -> Any:
    if isinstance(obj, dict) and obj.get("__type__") == "bytes":
        return _b64_decode(obj)
    if isinstance(obj, list):
        return [decode_from_log(x) for x in obj]
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            out[decode_from_log(k)] = decode_from_log(v)
        return out
    return obj


class Server:
    def __init__(self, host="127.0.0.1", port=31337, max_clients=64, log_path="append.log"):
        self._host = host
        self._port = port
        self._protocol = ProtocolHandler()
        self._kv = {}
        self._expires = {}

        self._log_path = log_path
        self._log_fh = None

        self._pool = Pool(max_clients)
        self._server = StreamServer(
            (host, port),
            self.connection_handler,
            spawn=self._pool,
        )

        self._commands = {
            "GET": self.get,
            "SET": self.set,
            "DELETE": self.delete,
            "FLUSH": self.flush,
            "MGET": self.mget,
            "MSET": self.mset,

            "EXPIRE": self.expire,
            "TTL": self.ttl,
            "PERSIST": self.persist,

            "INCR": self.incr,
            "DECR": self.decr,
            "INCRBY": self.incrby,

            "LPUSH": self.lpush,
            "RPUSH": self.rpush,
            "LPOP": self.lpop,
            "RPOP": self.rpop,
            "LRANGE": self.lrange,
            "LLEN": self.llen,
        }

        self._open_log()
        self._replay_log()

    def run(self):
        print(f"listening on {self._host}:{self._port}")
        self._server.serve_forever()

    def _open_log(self):
        self._log_fh = open(self._log_path, "a+", encoding="utf-8")
        self._log_fh.flush()

    def _log_write(self, cmd: str, args: list[Any]):
        rec = {
            "t": time.time(),
            "cmd": cmd,
            "args": encode_for_log(args),
        }
        self._log_fh.write(json.dumps(rec) + "\n")
        self._log_fh.flush()

    def _replay_log(self):
        self._log_fh.seek(0)
        for line in self._log_fh:
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
                cmd = rec["cmd"]
                args = decode_from_log(rec["args"])
                self._apply_without_logging(cmd, args)
            except Exception:
                continue
        self._log_fh.seek(0, 2)

    def _apply_without_logging(self, cmd: str, args: list[Any]):
        fn = self._commands.get(cmd)
        if fn is None:
            return
        fn(*args, _from_log=True)

    def connection_handler(self, conn, address):
        socket_file = conn.makefile("rwb")
        while True:
            try:
                req = self._protocol.handle_request(socket_file)
            except Disconnect:
                break

            try:
                resp = self.handle_command(req)
            except CommandError as exc:
                resp = Error(str(exc))

            self._protocol.write_response(socket_file, resp)

    def handle_command(self, req):
        if not isinstance(req, list) or not req:
            raise CommandError("command must be a non empty array")

        cmd = req[0]
        if isinstance(cmd, bytes):
            cmd = cmd.decode("utf-8", errors="replace")
        cmd = str(cmd).upper()

        fn = self._commands.get(cmd)
        if fn is None:
            raise CommandError(f"unknown command {cmd}")

        args = req[1:]
        return fn(*args)

    def _now(self) -> float:
        return time.time()

    def _is_expired(self, key) -> bool:
        exp = self._expires.get(key)
        if exp is None:
            return False
        if self._now() >= exp:
            self._expires.pop(key, None)
            self._kv.pop(key, None)
            return True
        return False

    def _touch_key(self, key):
        self._is_expired(key)

    def _clear_expire(self, key):
        self._expires.pop(key, None)

    def get(self, key, _from_log: bool = False):
        self._touch_key(key)
        return self._kv.get(key)

    def set(self, key, value, _from_log: bool = False):
        self._kv[key] = value
        self._clear_expire(key)
        if not _from_log:
            self._log_write("SET", [key, value])
        return 1

    def delete(self, key, _from_log: bool = False):
        self._touch_key(key)
        existed = 1 if key in self._kv else 0
        self._kv.pop(key, None)
        self._expires.pop(key, None)
        if not _from_log:
            self._log_write("DELETE", [key])
        return existed

    def flush(self, _from_log: bool = False):
        n = len(self._kv)
        self._kv.clear()
        self._expires.clear()
        if not _from_log:
            self._log_write("FLUSH", [])
        return n

    def mget(self, *keys, _from_log: bool = False):
        out = []
        for k in keys:
            self._touch_key(k)
            out.append(self._kv.get(k))
        return out

    def mset(self, *items, _from_log: bool = False):
        if len(items) % 2 != 0:
            raise CommandError("MSET requires an even number of arguments")
        pairs = list(zip(items[::2], items[1::2]))
        for k, v in pairs:
            self._kv[k] = v
            self._clear_expire(k)
        if not _from_log:
            self._log_write("MSET", list(items))
        return len(pairs)

    def expire(self, key, seconds, _from_log: bool = False):
        self._touch_key(key)
        if key not in self._kv:
            return 0
        try:
            sec = int(seconds) if not isinstance(seconds, bytes) else int(seconds.decode("utf-8"))
        except Exception:
            raise CommandError("EXPIRE seconds must be an integer")
        self._expires[key] = self._now() + sec
        if not _from_log:
            self._log_write("EXPIRE", [key, sec])
        return 1

    def ttl(self, key, _from_log: bool = False):
        self._touch_key(key)
        if key not in self._kv:
            return -2
        exp = self._expires.get(key)
        if exp is None:
            return -1
        remaining = int(exp - self._now())
        if remaining < 0:
            remaining = 0
        return remaining

    def persist(self, key, _from_log: bool = False):
        self._touch_key(key)
        if key not in self._kv:
            return 0
        existed = 1 if key in self._expires else 0
        self._expires.pop(key, None)
        if not _from_log:
            self._log_write("PERSIST", [key])
        return existed

    def incr(self, key, _from_log: bool = False):
        return self.incrby(key, 1, _from_log=_from_log)

    def decr(self, key, _from_log: bool = False):
        return self.incrby(key, -1, _from_log=_from_log)

    def incrby(self, key, amount, _from_log: bool = False):
        self._touch_key(key)
        if isinstance(amount, bytes):
            amount = int(amount.decode("utf-8"))
        else:
            amount = int(amount)
        cur = self._kv.get(key, 0)
        if cur is None:
            cur = 0
        if isinstance(cur, bytes):
            try:
                cur = int(cur.decode("utf-8"))
            except Exception:
                raise CommandError("value is not an integer")
        if not isinstance(cur, int):
            raise CommandError("value is not an integer")
        cur = cur + amount
        self._kv[key] = cur
        self._clear_expire(key)
        if not _from_log:
            self._log_write("INCRBY", [key, amount])
        return cur

    def _get_list(self, key):
        self._touch_key(key)
        val = self._kv.get(key)
        if val is None:
            val = []
            self._kv[key] = val
        if not isinstance(val, list):
            raise CommandError("value is not a list")
        return val

    def llen(self, key, _from_log: bool = False):
        lst = self._get_list(key)
        return len(lst)

    def lpush(self, key, value, _from_log: bool = False):
        lst = self._get_list(key)
        lst.insert(0, value)
        self._clear_expire(key)
        if not _from_log:
            self._log_write("LPUSH", [key, value])
        return len(lst)

    def rpush(self, key, value, _from_log: bool = False):
        lst = self._get_list(key)
        lst.append(value)
        self._clear_expire(key)
        if not _from_log:
            self._log_write("RPUSH", [key, value])
        return len(lst)

    def lpop(self, key, _from_log: bool = False):
        lst = self._get_list(key)
        if not lst:
            return None
        val = lst.pop(0)
        if not _from_log:
            self._log_write("LPOP", [key])
        return val

    def rpop(self, key, _from_log: bool = False):
        lst = self._get_list(key)
        if not lst:
            return None
        val = lst.pop()
        if not _from_log:
            self._log_write("RPOP", [key])
        return val

    def lrange(self, key, start, stop, _from_log: bool = False):
        lst = self._get_list(key)

        def to_int(x):
            if isinstance(x, bytes):
                x = x.decode("utf-8")
            return int(x)

        s = to_int(start)
        e = to_int(stop)

        n = len(lst)
        if s < 0:
            s = n + s
        if e < 0:
            e = n + e
        if s < 0:
            s = 0
        if e < 0:
            return []
        if s >= n:
            return []
        e = min(e, n - 1)

        return lst[s : e + 1]


if __name__ == "__main__":
    monkey.patch_all()
    Server().run()
