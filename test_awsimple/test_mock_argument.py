"""
The mock argument of AWSAccess (and so of every awsimple access class, and of pub/sub): the moto mock or AWS for one instance, whatever the AWSIMPLE_USE_MOTO_MOCK
environment variable says.

Every test and helper in this file is AI-generated (Claude Code).
"""

import time

import pytest

from awsimple import AWSAccess, AWSimpleException, DynamoDBAccess, LogsAccess, S3Access, SNSAccess, SQSAccess, SQSPollAccess, is_mock, use_moto_mock_env_var
from awsimple.pubsub import Pub, Sub, remove_old_queues

from test_awsimple import test_awsimple_str

# These tests start the moto mock themselves (mock=True), which would take over a test session that runs with AWS.
pytestmark = pytest.mark.skipif(not is_mock(), reason="uses the moto mock in the process")


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_mock_true_is_the_mock_whatever_the_environment_variable_says(monkeypatch):
    monkeypatch.setenv(use_moto_mock_env_var, "0")
    assert not is_mock()

    s3_access = S3Access(test_awsimple_str, mock=True)
    assert s3_access.is_mocked()
    s3_access.write_string("mock argument", "test_mock_argument.txt")  # answered by the mock: the test bucket is the mock's
    assert s3_access.read_string("test_mock_argument.txt") == "mock argument"


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
@pytest.mark.parametrize("environment_value", ["0", "1"])
def test_mock_none_is_what_the_environment_variable_says(monkeypatch, environment_value):
    monkeypatch.setenv(use_moto_mock_env_var, environment_value)
    for aws_access in (AWSAccess(region_name="us-west-2"), AWSAccess(region_name="us-west-2", mock=None)):  # no resource name: no client is made and no request is sent
        assert aws_access.is_mocked() == (environment_value == "1")


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_every_access_class_takes_mock():
    accesses = [
        AWSAccess("sqs", mock=True),
        S3Access(test_awsimple_str, mock=True),
        DynamoDBAccess("test_mock_argument", mock=True),
        SQSAccess("test_mock_argument", mock=True),
        SQSPollAccess("test_mock_argument", mock=True),
        SNSAccess("test_mock_argument", mock=True),
        LogsAccess("test_mock_argument", mock=True),
    ]
    for access in accesses:
        assert access.is_mocked(), type(access).__name__


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_mock_false_raises_while_the_mock_is_in_use():
    mocked = AWSAccess(mock=True)  # the mock is in use for as long as this instance is
    assert mocked.is_mocked()
    for access_class, args in ((AWSAccess, ("sqs",)), (S3Access, (test_awsimple_str,)), (SQSAccess, ("test_mock_argument",))):
        with pytest.raises(AWSimpleException, match="mock=False"):
            access_class(*args, mock=False)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_mock_false_is_aws_when_the_mock_is_not_in_use(monkeypatch):
    # The test session keeps the mock in use (conftest.py), so the answer to "is it in use" is replaced. No request is sent: this only makes the boto3 objects.
    monkeypatch.setattr("awsimple.aws._is_moto_in_use", lambda: False)
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-west-2")

    sqs = AWSAccess("sqs", region_name="us-west-2", mock=False)
    assert not sqs.is_mocked()
    assert sqs.client is not None


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_pubsub_takes_mock(monkeypatch):
    monkeypatch.setenv(use_moto_mock_env_var, "0")  # so that only the argument can have selected the mock

    channel = "test_mock_argument"
    sent_message = {"number": 1}

    pub = Pub(channel, mock=True)
    pub.start()
    sub = Sub(channel, mock=True)
    sub.start()

    # SNS does not retain messages, so a message sent before the subscriber has subscribed is lost: publish until one is received
    received_message = None
    count = 0
    while count < 600 and received_message is None:
        if count % 10 == 0:
            pub.publish(sent_message)
        if len(messages := sub.get_messages()) > 0:
            received_message = messages[0]
        else:
            time.sleep(0.1)
        count += 1

    pub.request_exit()
    sub.request_exit()
    pub.join(60)
    sub.join(60)
    assert not pub.is_alive()
    assert not sub.is_alive()
    pub.raise_if_failed()
    sub.raise_if_failed()

    assert received_message == sent_message
    assert remove_old_queues(pub.channel, mock=True) == []  # lists the queues of the channel in the mock: the queue was just used, so it stays


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_pubsub_mock_false_fails_while_the_mock_is_in_use():
    mocked = AWSAccess(mock=True)
    assert mocked.is_mocked()
    with pytest.raises(AWSimpleException, match="mock=False"):
        remove_old_queues("test_mock_argument", mock=False)
