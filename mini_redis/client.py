from gevent import socket
from mini_redis.protocol import ProtocolHandler, Error, CommandError


class Client:
    def __init__(self, host="127.0.0.1", port=31337):
        self._protocol = ProtocolHandler()
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._socket.connect((host, port))
        self._fh = self._socket.makefile("rwb")

    def execute(self, *args):
        self._protocol.write_response(self._fh, list(args))
        resp = self._protocol.handle_request(self._fh)
        if isinstance(resp, Error):
            raise CommandError(resp.message)
        return resp

    def get(self, key):
        return self.execute("GET", key)

    def set(self, key, value):
        return self.execute("SET", key, value)

    def delete(self, key):
        return self.execute("DELETE", key)

    def flush(self):
        return self.execute("FLUSH")

    def mget(self, *keys):
        return self.execute("MGET", *keys)

    def mset(self, *items):
        return self.execute("MSET", *items)

    def expire(self, key, seconds):
        return self.execute("EXPIRE", key, seconds)

    def ttl(self, key):
        return self.execute("TTL", key)

    def persist(self, key):
        return self.execute("PERSIST", key)

    def incr(self, key):
        return self.execute("INCR", key)

    def decr(self, key):
        return self.execute("DECR", key)

    def incrby(self, key, amount):
        return self.execute("INCRBY", key, amount)

    def lpush(self, key, value):
        return self.execute("LPUSH", key, value)

    def rpush(self, key, value):
        return self.execute("RPUSH", key, value)

    def lpop(self, key):
        return self.execute("LPOP", key)

    def rpop(self, key):
        return self.execute("RPOP", key)

    def lrange(self, key, start, stop):
        return self.execute("LRANGE", key, start, stop)

    def llen(self, key):
        return self.execute("LLEN", key)

