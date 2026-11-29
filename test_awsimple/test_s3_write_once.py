"""
An S3 object that is only written if there is no object with its key (overwrite=False): S3 decides it as part of the write.

All tests, helpers and constants in this file are AI-generated (Claude Code).
"""

from typing import Union

import pytest
from botocore.exceptions import ClientError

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


class _AnswerLostObject:
    """An S3 object whose put is done by S3, and then answered as S3 answers the same request when it is sent again: refused, since the object now exists."""

    def __init__(self, s3_object, retry_attempts: int, written_data: Union[bytes, None]):
        self.s3_object = s3_object
        self.retry_attempts = retry_attempts
        self.written_data = written_data  # what S3 has when the request is refused (None for what was to be written)

    def put(self, **kwargs):
        if self.written_data is not None:
            kwargs["Body"] = self.written_data
        self.s3_object.put(**kwargs)
        response = {"Error": {"Code": "PreconditionFailed", "Message": "from the test"}, "ResponseMetadata": {"HTTPStatusCode": 412, "RetryAttempts": self.retry_attempts}}
        raise ClientError(response, "PutObject")


class _AnswerLostResource:
    """An S3 resource whose objects are _AnswerLostObject."""

    def __init__(self, resource, retry_attempts: int, written_data: Union[bytes, None] = None):
        self.resource = resource
        self.retry_attempts = retry_attempts
        self.written_data = written_data

    def Object(self, bucket_name: str, s3_key: str):  # the name boto3 has
        return _AnswerLostObject(self.resource.Object(bucket_name, s3_key), self.retry_attempts, self.written_data)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_s3_write_once_request_sent_again(monkeypatch):
    # botocore sends a request again when it gets no response. If S3 wrote the object for the first one, it refuses the second: that is this write's own object.
    s3_access = S3Access(test_awsimple_str)
    s3_key = _new_key(s3_access, "sent_again.txt")
    monkeypatch.setattr(s3_access, "resource", _AnswerLostResource(s3_access.resource, 1))
    s3_access.write_string("mine", s3_key, overwrite=False)  # not S3ObjectAlreadyExists
    assert S3Access(test_awsimple_str).read_string(s3_key) == "mine"


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_s3_write_once_request_sent_again_for_the_object_of_another_writer(monkeypatch):
    # the request was sent again, but the object has other contents: it is another writer's
    s3_access = S3Access(test_awsimple_str)
    s3_key = _new_key(s3_access, "sent_again_other.txt")
    monkeypatch.setattr(s3_access, "resource", _AnswerLostResource(s3_access.resource, 1, b"theirs"))
    with pytest.raises(S3ObjectAlreadyExists):
        s3_access.write_string("mine", s3_key, overwrite=False)
    assert S3Access(test_awsimple_str).read_string(s3_key) == "theirs"


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_s3_write_once_refusal_of_a_request_that_was_not_sent_again(monkeypatch):
    # a refusal of the only request says there was an object before the write, also when it has the same contents: no request is made to compare them
    s3_access = S3Access(test_awsimple_str)
    s3_key = _new_key(s3_access, "not_sent_again.txt")
    monkeypatch.setattr(s3_access, "resource", _AnswerLostResource(s3_access.resource, 0))
    s3_access.usage.reset()
    with pytest.raises(S3ObjectAlreadyExists):
        s3_access.write_string("same", s3_key, overwrite=False)
    assert s3_access.usage.get_request_counts() == {("PutObject", "STANDARD"): 1}
