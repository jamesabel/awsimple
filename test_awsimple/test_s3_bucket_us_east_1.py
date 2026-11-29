"""
A bucket in us-east-1, the one region S3 makes a bucket in without a location constraint.

All tests, helpers and constants in this file are AI-generated (Claude Code).
"""

import time

from awsimple import S3Access, __application_name__
from awsimple.platform import get_user_name, get_computer_name

from test_awsimple import test_awsimple_str

bucket_name = f"{__application_name__}-tests3bucketuseast1-{get_user_name()}-{get_computer_name()}".lower()  # must not contain underscores, be globally unique, and all lower case


def _wait_for_bucket(s3_access: S3Access, exists: bool):
    """
    Wait until the bucket exists (or no longer exists): with real AWS that can take a moment.
    """
    timeout_count = 100
    while s3_access.bucket_exists() != exists and timeout_count > 0:
        time.sleep(3)
        timeout_count -= 1


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_s3_bucket_us_east_1():
    # S3 answers InvalidLocationConstraint to CreateBucket with a location constraint of us-east-1, so the bucket has to be made without one
    s3_access = S3Access(bucket_name, profile_name=test_awsimple_str, region_name="us-east-1")
    assert s3_access.get_region() == "us-east-1"

    if s3_access.bucket_exists():  # left by a run that did not finish
        s3_access.delete_bucket()
        _wait_for_bucket(s3_access, False)

    assert s3_access.create_bucket()
    _wait_for_bucket(s3_access, True)
    assert s3_access.bucket_exists()
    s3_access.create_bucket()  # already exists: S3 answers this with success in us-east-1 (and with BucketAlreadyOwnedByYou in every other region)
    assert s3_access.client.get_bucket_location(Bucket=bucket_name)["LocationConstraint"] is None  # how S3 gives us-east-1

    assert s3_access.delete_bucket()
    _wait_for_bucket(s3_access, False)
    assert not s3_access.bucket_exists()
