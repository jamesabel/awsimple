"""
S3 objects written and read as bytes (S3Access.write_bytes() and read_bytes()).

All tests, helpers and constants in this file are AI-generated (Claude Code).
"""

import gzip

from hashy import get_bytes_sha512

from awsimple import S3Access, get_bytes_crc64nvme

from test_awsimple import test_awsimple_str

bytes_prefix = "bytes/"  # nothing else writes under this prefix


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_s3_bytes():
    s3_access = S3Access(test_awsimple_str)
    s3_key = f"{bytes_prefix}not_text.bin"
    contents = bytes(range(256)) * 3  # every byte value: not UTF-8, so this can not be written or read as a string
    s3_access.write_bytes(contents, s3_key)
    assert s3_access.read_bytes(s3_key) == contents

    # as every object awsimple writes, it has the CRC64NVME and the SHA-512 of its contents
    s3_object_metadata = s3_access.get_s3_object_metadata(s3_key)
    assert s3_object_metadata.size == len(contents)
    assert s3_object_metadata.crc64nvme == get_bytes_crc64nvme(contents)
    assert s3_object_metadata.get_content_sha512() == get_bytes_sha512(contents)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_s3_bytes_compressed():
    # what bytes are for: e.g. a compressed object
    s3_access = S3Access(test_awsimple_str)
    s3_key = f"{bytes_prefix}lines.json.gz"
    text = "\n".join(f'{{"line": {number}}}' for number in range(1000))
    s3_access.write_bytes(gzip.compress(text.encode()), s3_key)
    assert gzip.decompress(s3_access.read_bytes(s3_key)).decode() == text
    assert s3_access.get_s3_object_metadata(s3_key).size < len(text)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_s3_bytes_and_strings_are_the_same_objects():
    s3_access = S3Access(test_awsimple_str)
    s3_key = f"{bytes_prefix}text.txt"
    s3_access.write_string("héllo", s3_key)
    assert s3_access.read_bytes(s3_key) == "héllo".encode()
    s3_access.write_bytes("wörld".encode(), s3_key)
    assert s3_access.read_string(s3_key) == "wörld"


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_s3_bytes_empty():
    s3_access = S3Access(test_awsimple_str)
    s3_key = f"{bytes_prefix}empty.bin"
    s3_access.write_bytes(b"", s3_key)
    assert s3_access.read_bytes(s3_key) == b""
    assert s3_access.get_s3_object_metadata(s3_key).size == 0


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_s3_bytes_requests():
    # a write is the write and the check of what was written, and a read is one request
    s3_access = S3Access(test_awsimple_str)
    s3_key = f"{bytes_prefix}requests.bin"
    s3_access.write_bytes(b"\x00\x01", s3_key)  # the first write of an S3Access also asks for the bucket's region
    s3_access.usage.reset()
    s3_access.write_bytes(b"\x00\x01\x02", s3_key)
    assert s3_access.usage.get_request_counts() == {("PutObject", "STANDARD"): 1, ("HeadObject", "STANDARD"): 1}
    s3_access.usage.reset()
    assert s3_access.read_bytes(s3_key) == b"\x00\x01\x02"
    assert s3_access.usage.get_request_counts() == {("GetObject", "STANDARD"): 1}
