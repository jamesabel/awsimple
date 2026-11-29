"""
An S3 object that is only written if there is no object with its key (overwrite=False): S3 decides it as part of the write.

All tests, helpers and constants in this file are AI-generated (Claude Code).
"""

import pytest

from awsimple import AWSimpleException, S3Access, S3ObjectAlreadyExists

from test_awsimple import test_awsimple_str

write_once_prefix = "write_once/"  # nothing else writes under this prefix


def _new_key(s3_access: S3Access, name: str) -> str:
    # a real bucket keeps the objects of earlier runs, so the key is made free first
    s3_key = f"{write_once_prefix}{name}"
    s3_access.delete_object(s3_key)
    assert not s3_access.object_exists(s3_key)
    return s3_key


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_s3_write_once():
    s3_access = S3Access(test_awsimple_str)
    s3_key = _new_key(s3_access, "string.txt")
    s3_access.write_string("first", s3_key, overwrite=False)  # there is no object with this key: written
    assert s3_access.read_string(s3_key) == "first"

    with pytest.raises(S3ObjectAlreadyExists) as exception_info:
        s3_access.write_string("second", s3_key, overwrite=False)
    assert exception_info.value.bucket_name == test_awsimple_str and exception_info.value.s3_key == s3_key
    assert test_awsimple_str in str(exception_info.value) and s3_key in str(exception_info.value)
    assert isinstance(exception_info.value, AWSimpleException)
    assert s3_access.read_string(s3_key) == "first"  # the object is as it was

    s3_access.write_string("third", s3_key)  # the default is to write the object whether there is one or not, as it always was
    assert s3_access.read_string(s3_key) == "third"


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_s3_write_once_bytes_and_lines():
    s3_access = S3Access(test_awsimple_str)
    bytes_key = _new_key(s3_access, "bytes.bin")
    s3_access.write_bytes(b"\x00\xff", bytes_key, overwrite=False)
    with pytest.raises(S3ObjectAlreadyExists):
        s3_access.write_bytes(b"\x01", bytes_key, overwrite=False)
    assert s3_access.read_bytes(bytes_key) == b"\x00\xff"

    lines_key = _new_key(s3_access, "lines.txt")
    s3_access.write_lines(["a", "b"], lines_key, overwrite=False)
    with pytest.raises(S3ObjectAlreadyExists):
        s3_access.write_lines(["c"], lines_key, overwrite=False)
    assert s3_access.read_lines(lines_key) == ["a", "b"]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_s3_write_once_of_two_writers():
    # what it is for: writers that do not know of each other, e.g. applications on different computers, of which one is to write the key
    s3_key = _new_key(S3Access(test_awsimple_str), "two_writers.txt")
    written_by = []
    for writer in ("a", "b"):
        try:
            S3Access(test_awsimple_str).write_string(writer, s3_key, overwrite=False)
            written_by.append(writer)
        except S3ObjectAlreadyExists:
            pass
    assert written_by == ["a"]
    assert S3Access(test_awsimple_str).read_string(s3_key) == "a"


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_s3_write_once_requests():
    # S3 decides in the write itself: a write that it refuses is that one request (no request first to see if there is an object, and no check of what was written)
    s3_access = S3Access(test_awsimple_str)
    s3_key = _new_key(s3_access, "requests.txt")
    s3_access.write_string("first", s3_key, overwrite=False)
    s3_access.usage.reset()
    with pytest.raises(S3ObjectAlreadyExists):
        s3_access.write_string("second", s3_key, overwrite=False)
    assert s3_access.usage.get_request_counts() == {("PutObject", "STANDARD"): 1}
