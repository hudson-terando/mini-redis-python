from collections import namedtuple
from io import BytesIO


class CommandError(Exception):
    pass


class Disconnect(Exception):
    pass


Error = namedtuple("Error", ("message",))


class ProtocolHandler:
    """
    Minimal RESP like protocol.

    Types supported
    + simple string
    - error
    : integer
    $ bulk string bytes and NULL
    * array
    % dict
    """

    def __init__(self):
        self.handlers = {
            b"+": self._read_simple_string,
            b"-": self._read_error,
            b":": self._read_integer,
            b"$": self._read_bulk_string,
            b"*": self._read_array,
            b"%": self._read_dict,
        }

    def handle_request(self, socket_file):
        first = socket_file.read(1)
        if not first:
            raise Disconnect()

        handler = self.handlers.get(first)
        if handler is None:
            raise CommandError("bad request")
        return handler(socket_file)

    def write_response(self, socket_file, data):
        buf = BytesIO()
        self._write(buf, data)
        socket_file.write(buf.getvalue())
        socket_file.flush()

    # ---------- Readers ----------

    def _readline(self, socket_file) -> bytes:
        line = socket_file.readline()
        if not line:
            raise Disconnect()
        if not line.endswith(b"\r\n"):
            raise CommandError("protocol error: expected CRLF")
        return line[:-2]

    def _read_simple_string(self, socket_file):
        return self._readline(socket_file).decode("utf-8", errors="replace")

    def _read_error(self, socket_file):
        msg = self._readline(socket_file).decode("utf-8", errors="replace")
        return Error(msg)

    def _read_integer(self, socket_file):
        return int(self._readline(socket_file))

    def _read_bulk_string(self, socket_file):
        length = int(self._readline(socket_file))
        if length == -1:
            return None
        data = socket_file.read(length + 2)
        if len(data) != length + 2 or not data.endswith(b"\r\n"):
            raise CommandError("protocol error: bad bulk string length")
        return data[:-2]

    def _read_array(self, socket_file):
        n = int(self._readline(socket_file))
        return [self.handle_request(socket_file) for _ in range(n)]

    def _read_dict(self, socket_file):
        n = int(self._readline(socket_file))
        items = [self.handle_request(socket_file) for _ in range(n * 2)]
        return dict(zip(items[::2], items[1::2]))

    # ---------- Writers ----------

    def _write(self, buf: BytesIO, data):
        if isinstance(data, str):
            data = data.encode("utf-8")

        if isinstance(data, bytes):
            buf.write(b"$%d\r\n" % len(data))
            buf.write(data)
            buf.write(b"\r\n")
            return

        if isinstance(data, int):
            buf.write(b":%d\r\n" % data)
            return

        if isinstance(data, Error):
            msg = data.message
            if isinstance(msg, str):
                msg = msg.encode("utf-8")
            buf.write(b"-")
            buf.write(msg)
            buf.write(b"\r\n")
            return

        if isinstance(data, (list, tuple)):
            buf.write(b"*%d\r\n" % len(data))
            for item in data:
                self._write(buf, item)
            return

        if isinstance(data, dict):
            buf.write(b"%%%d\r\n" % len(data))
            for k, v in data.items():
                self._write(buf, k)
                self._write(buf, v)
            return

        if data is None:
            buf.write(b"$-1\r\n")
            return

        raise CommandError(f"unrecognized type: {type(data)}")
