"""
awsimple: a simple API for basic AWS services (S3, DynamoDB, SNS, SQS and CloudWatch Logs).

The public API is what this module imports. Every name of it is exported explicitly, in ``__all__``: a type checker only
takes a name from a package's ``__init__`` as part of the package's API if it is (mypy with ``--strict``, pyright), and
otherwise reports ``from awsimple import S3Access`` in an application. ruff reports a name that is imported here but is
not exported (F401), and ``test_public_api.py`` checks that every name in ``__all__`` is here.
"""

# The redundant aliases export these four explicitly without putting them in __all__, where a star import would bind them
# in the importing module (and replace a __version__ of its own).
from .__version__ import __application_name__ as __application_name__, __version__ as __version__, __author__ as __author__, __title__ as __title__
from .mock import use_moto_mock_env_var, is_mock
from .exceptions import DynamoDBItemAlreadyExists, S3BucketAlreadyExistsNotOwnedByYou, PubSubFailed, BucketNotFound, S3ObjectAlreadyExists
from .aws import AWSAccess, AWSimpleException, boto_error_to_string
from .cache import get_disk_free, get_directory_size, lru_cache_write, lru_cache_mark_used, atomic_write_path, CacheAccess, CACHE_DIR_ENV_VAR
from .dynamodb import DynamoDBAccess, dict_to_dynamodb, DBItemNotFound, DynamoDBTableNotFound, dynamodb_to_json, dynamodb_to_dict, QuerySelection, DictKey, convert_serializable_special_cases
from .dynamodb import KeyType, aws_name_to_key_type
from .dynamodb_miv import DynamoDBMIVUI, miv_string, get_time_us, miv_us_to_timestamp
from .crc64nvme import get_bytes_crc64nvme, get_file_crc64nvme, get_crc64nvme_implementation, Crc64NvmeImplementation
from .s3_object import S3DownloadStatus, S3ObjectMetadata, S3ListedObject
from .s3_paths import s3_key_to_local_path
from .s3_cache import S3ContentCache
from .s3_sync import S3SyncOutcome, S3SyncObject, S3SyncResult
from .s3_verify import S3VerifyOutcome, S3VerifyObject, S3VerifyResult, S3ObjectHash, get_s3_object_hash
from .s3_usage import S3Usage, S3RequestTier, get_s3_request_tier, standard_storage_class
from .s3 import S3Access
from .sqs import SQSAccess, SQSPollAccess, aws_sqs_long_poll_max_wait_time, aws_sqs_max_messages, get_all_sqs_queues
from .sns import SNSAccess
from .pubsub import Pub, Sub
from .logs import LogsAccess

__all__ = [
    "use_moto_mock_env_var",
    "is_mock",
    "DynamoDBItemAlreadyExists",
    "S3BucketAlreadyExistsNotOwnedByYou",
    "PubSubFailed",
    "BucketNotFound",
    "S3ObjectAlreadyExists",
    "AWSAccess",
    "AWSimpleException",
    "boto_error_to_string",
    "get_disk_free",
    "get_directory_size",
    "lru_cache_write",
    "lru_cache_mark_used",
    "atomic_write_path",
    "CacheAccess",
    "CACHE_DIR_ENV_VAR",
    "DynamoDBAccess",
    "dict_to_dynamodb",
    "DBItemNotFound",
    "DynamoDBTableNotFound",
    "dynamodb_to_json",
    "dynamodb_to_dict",
    "QuerySelection",
    "DictKey",
    "convert_serializable_special_cases",
    "KeyType",
    "aws_name_to_key_type",
    "DynamoDBMIVUI",
    "miv_string",
    "get_time_us",
    "miv_us_to_timestamp",
    "get_bytes_crc64nvme",
    "get_file_crc64nvme",
    "get_crc64nvme_implementation",
    "Crc64NvmeImplementation",
    "S3DownloadStatus",
    "S3ObjectMetadata",
    "S3ListedObject",
    "s3_key_to_local_path",
    "S3ContentCache",
    "S3SyncOutcome",
    "S3SyncObject",
    "S3SyncResult",
    "S3VerifyOutcome",
    "S3VerifyObject",
    "S3VerifyResult",
    "S3ObjectHash",
    "get_s3_object_hash",
    "S3Usage",
    "S3RequestTier",
    "get_s3_request_tier",
    "standard_storage_class",
    "S3Access",
    "SQSAccess",
    "SQSPollAccess",
    "aws_sqs_long_poll_max_wait_time",
    "aws_sqs_max_messages",
    "get_all_sqs_queues",
    "SNSAccess",
    "Pub",
    "Sub",
    "LogsAccess",
]
