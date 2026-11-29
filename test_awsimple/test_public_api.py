"""
The names awsimple exports from its __init__, which is the public API.

All tests, helpers and constants in this file are AI-generated (Claude Code).
"""

import awsimple


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_public_api_is_exported_explicitly():
    # mypy --strict and pyright report "from awsimple import S3Access" in an application unless the name is in __all__
    assert len(awsimple.__all__) == len(set(awsimple.__all__))
    for name in awsimple.__all__:
        assert hasattr(awsimple, name), name
    for name in ("S3Access", "DynamoDBAccess", "SQSAccess", "SNSAccess", "Pub", "Sub", "LogsAccess", "AWSimpleException"):
        assert name in awsimple.__all__, name


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_public_api_star_import():
    # a star import binds the API, and not awsimple's __version__ (which would replace the importing module's own)
    namespace: dict = {"__version__": "the application's"}
    exec("from awsimple import *", namespace)
    assert set(awsimple.__all__) <= set(namespace)
    assert namespace["__version__"] == "the application's"
    assert awsimple.__version__ != "the application's"
