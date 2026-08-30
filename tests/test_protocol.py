from io import BytesIO

import pytest

from mini_redis.protocol import CommandError, Disconnect, Error, ProtocolHandler


def roundtrip(value):
    p = ProtocolHandler()
    out = BytesIO()
    p.write_response(out, value)
    out.seek(0)
    return p.handle_request(out)


def test_bytes_roundtrip():
    assert roundtrip(b"hello") == b"hello"


def test_str_becomes_bytes_on_the_wire():
    assert roundtrip("hello") == b"hello"


def test_integer_roundtrip():
    assert roundtrip(123) == 123


def test_none_roundtrip():
    assert roundtrip(None) is None


def test_nested_array_roundtrip():
    assert roundtrip([b"a", 1, None, [b"b"]]) == [b"a", 1, None, [b"b"]]


def test_dict_roundtrip_keys_and_values_become_bytes():
    assert roundtrip({"k1": "v1"}) == {b"k1": b"v1"}


def test_error_roundtrip():
    result = roundtrip(Error("nope"))
    assert isinstance(result, Error)
    assert result.message == "nope"


def test_writing_an_unsupported_type_raises():
    with pytest.raises(CommandError):
        roundtrip(object())


def test_empty_input_raises_disconnect():
    p = ProtocolHandler()
    with pytest.raises(Disconnect):
        p.handle_request(BytesIO(b""))


def test_unknown_type_byte_raises_command_error():
    p = ProtocolHandler()
    with pytest.raises(CommandError):
        p.handle_request(BytesIO(b"@bad\r\n"))
