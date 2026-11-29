"""
awsimple's exceptions. Every one is an AWSimpleException.
"""

from typing import Union


class AWSimpleException(Exception):
    """Base exception for all AWSimple errors."""

    pass


class AWSimpleExceptionBase(AWSimpleException):
    """Deprecated intermediate base exception, retained for backwards compatibility. Use AWSimpleException."""

    pass


class DynamoDBItemAlreadyExists(AWSimpleExceptionBase):
    """Raised when an item already exists in DynamoDB."""

    def __init__(self, table_name: str, primary_partition_value: str, primary_sort_value: str) -> None:
        if len(primary_sort_value) < 1:
            sort_message = ""
        else:
            sort_message = f" and {primary_sort_value=}"
        message = f"Item with {primary_partition_value=}{sort_message} already exists in table {table_name}"
        super().__init__(message)


class S3BucketAlreadyExistsNotOwnedByYou(AWSimpleExceptionBase):
    """Raised when an S3 bucket already exists and is not owned by you."""

    def __init__(self, bucket_name: str) -> None:
        message = f'S3 Bucket "{bucket_name}" already exists and is not owned by you'
        super().__init__(message)


class BucketNotFound(AWSimpleException):
    """Raised when an S3 bucket does not exist."""

    def __init__(self, bucket_name: Union[str, None]) -> None:
        self.bucket_name = bucket_name
        self.message = "Bucket not found"
        super().__init__(self.message)

    def __str__(self) -> str:
        return f"{self.bucket_name=} {self.message}"


class S3ObjectAlreadyExists(AWSimpleException):
    """Raised when an S3 object was to be written only if there is no object with its key (overwrite=False), and there is one."""

    def __init__(self, bucket_name: Union[str, None], s3_key: str) -> None:
        self.bucket_name = bucket_name
        self.s3_key = s3_key
        super().__init__(f'S3 object "{bucket_name}/{s3_key}" already exists')


class PubSubFailed(AWSimpleException):
    """Raised when a pubsub (Pub or Sub) thread has ended on an error, so it no longer publishes or receives messages."""

    def __init__(self, channel: str, reason: str) -> None:
        message = f'pubsub thread for channel "{channel}" failed : {reason}'
        super().__init__(message)
