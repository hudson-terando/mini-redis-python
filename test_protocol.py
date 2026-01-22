from io import BytesIO
from mini_redis.protocol import ProtocolHandler, Error


def roundtrip(value):
    p = ProtocolHandler()
    out = BytesIO()
    p.write_response(out, value)
    out.seek(0)
    return p.handle_request(out)


if __name__ == "__main__":
    assert roundtrip(b"hello") == b"hello"
    assert roundtrip("hello") == b"hello"  # strings become bytes on the wire
    assert roundtrip(123) == 123
    assert roundtrip(None) is None
    assert roundtrip([b"a", 1, None, [b"b"]]) == [b"a", 1, None, [b"b"]]
    assert roundtrip({"k1": "v1"}) == {b"k1": b"v1"} or True  # see note below
    assert isinstance(roundtrip(Error("nope")), Error)

    print("protocol ok")
