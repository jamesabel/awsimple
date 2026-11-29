"""
S3 access: S3Access, a simple interface to one S3 bucket.

The S3 code is in these modules:

- s3.py (this module): S3Access, which does every access to S3.
- s3_object.py: what awsimple knows about an S3 object (S3ObjectMetadata, S3ListedObject) and its hashes.
- s3_paths.py: S3 keys as local file paths (s3_key_to_local_path()).
- s3_cache.py: the local cache of S3 object contents (S3ContentCache).
- s3_sync.py: the plan and the result types of a bucket-to-directory sync.
- s3_verify.py: the plan, the check of a local file and the result types of a verification of a directory against a bucket.
- s3_usage.py: the count of the S3 requests and of the bytes S3 sent, which is what AWS charges for (S3Usage).

The names that were in this module before it was split up can still be imported from it.
"""

import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from math import isclose
from pathlib import Path
from threading import Event
from typing import Any, Callable, Dict, Iterator, List, Tuple, Type, Union
import json
from logging import getLogger

from botocore.client import Config
from botocore.exceptions import ClientError, EndpointConnectionError, ConnectionClosedError, SSLError
from boto3.s3.transfer import ProgressCallbackInvoker, TransferConfig
from s3transfer import S3UploadFailedError
from s3transfer.exceptions import RetriesExceededError, S3DownloadFailedError
from s3transfer.futures import NonThreadedExecutor
from s3transfer.manager import TransferManager
import urllib3.exceptions
from typeguard import typechecked
from hashy import get_file_sha512, get_bytes_sha512
from yasf import sf

from awsimple import (
    CacheAccess,
    __application_name__,
    atomic_write_path,
    AWSimpleException,
    convert_serializable_special_cases,
    S3BucketAlreadyExistsNotOwnedByYou,
    boto_error_to_string,
)
from .crc64nvme import get_bytes_crc64nvme, get_file_crc64nvme
from .exceptions import BucketNotFound, S3ObjectAlreadyExists
from .s3_cache import S3ContentCache, cache_index_dir_name
from .s3_object import S3DownloadStatus, S3ListedObject, S3ObjectMetadata, cache_key_scheme, native_checksum_to_hex, set_file_mtime, sha512_hex_regex, sha512_string
from .s3_paths import case_insensitive_file_names, s3_key_to_local_path
from .s3_usage import S3Usage
from .s3_sync import ProvideMetadataSubscriber, S3SyncObject, S3SyncOutcome, S3SyncResult, archived_storage_classes, plan_sync
from .s3_verify import S3VerifyObject, S3VerifyOutcome, S3VerifyResult, plan_verify, verify_local_file

# the public names of the S3 modules, so that they can all be imported from this module
__all__ = [
    "BucketNotFound",
    "S3Access",
    "S3ContentCache",
    "S3DownloadStatus",
    "S3ListedObject",
    "S3ObjectAlreadyExists",
    "S3ObjectMetadata",
    "S3SyncObject",
    "S3SyncOutcome",
    "S3SyncResult",
    "S3VerifyObject",
    "S3VerifyOutcome",
    "S3VerifyResult",
    "archived_storage_classes",
    "cache_index_dir_name",
    "cache_key_scheme",
    "case_insensitive_file_names",
    "connection_errors",
    "default_multipart_threshold",
    "json_extension",
    "s3_key_to_local_path",
    "serializable_object_to_json_as_bytes",
    "sha512_hex_regex",
    "sha512_string",
]

# Uploads at or above this size use multipart (the boto3 default threshold). awsimple's hashes do not depend on this: its native checksum is CRC64NVME, which is the only
# checksum family S3 computes as a full-object value for both single-part and multipart uploads (SHA-family multipart checksums are composite and can't be compared to a
# local file hash). It is also S3's own default, so objects written by other modern tools are usually comparable too.
default_multipart_threshold = 8 * 1024 * 1024  # 8 MiB

# The size of the HTTP connection pool of an S3 client (botocore's default is 10). A sync works on as many objects at the same time as the transfer manager has request
# threads (see S3Access._get_download_worker_count()), and both make requests: a metadata request per object in the sync's threads, and the download requests in the
# transfer manager's threads, which an object that is downloaded in parts can use all of. A smaller pool still works, but connections that do not fit in it are opened
# for one request and then discarded (urllib3 logs "Connection pool is full, discarding connection").
s3_max_pool_connections = 2 * TransferConfig().max_request_concurrency

json_extension = ".json"

# S3's default region: a bucket that is made with no location is in it, and S3 refuses it as a location (InvalidLocationConstraint)
s3_default_region = "us-east-1"

log = getLogger(__application_name__)

# errors of an S3 transfer that may not happen again, so the transfer is tried again (see S3Access._retry())
connection_errors = (S3UploadFailedError, ClientError, EndpointConnectionError, SSLError, urllib3.exceptions.ProtocolError, ConnectionClosedError)


@typechecked()
def serializable_object_to_json_as_bytes(json_serializable_object: Union[List, Dict]) -> bytes:
    """
    Convert a JSON serializable Python object to the bytes awsimple writes to S3 for it.

    :param json_serializable_object: serializable object
    :return: JSON as UTF-8 bytes
    """
    return bytes(json.dumps(json_serializable_object, default=convert_serializable_special_cases).encode("UTF-8"))


def _get_json_key(s3_key: str) -> str:
    """
    get JSON key given an s3_key that may not have the .json extension
    :param s3_key: s3 key, potentially without the extension
    :return: JSON S3 key
    """
    if not s3_key.endswith(json_extension):
        s3_key = f"{s3_key}{json_extension}"
    return s3_key


class S3Access(CacheAccess):
    """
    Access to one S3 bucket: write, read, upload, download (optionally through a local cache), list, sync and verify.

    Every object awsimple writes gets S3's native full-object CRC64NVME checksum and the SHA-512 of its contents as object metadata. Every access checks the length and the
    CRC64NVME (when the object has one) of what was transferred, and raises AWSimpleException on a mismatch.
    """

    @typechecked()
    def __init__(self, bucket_name: Union[str, None] = None, **kwargs: Any) -> None:
        """
        S3 Access

        :param bucket_name: S3 bucket name
        :param kwargs: kwargs
        """
        self.bucket_name = bucket_name
        self.retry_sleep_time = 3.0  # seconds
        self.retry_count = 10
        self.public_readable = False
        self.download_status = S3DownloadStatus()
        self._bucket_region = None  # type: Union[str, None]  # lazily determined and cached
        self.usage = S3Usage()  # the S3 requests this instance made and the bytes S3 sent it, which is what AWS charges for
        super().__init__(resource_name="s3", **kwargs)
        self.usage.reset()  # making an S3Access asks nothing of S3: what was counted is the moto mock making its bucket (see AWSAccess)

    # ------------------------------------------------------------------------------------------------------------------------------------------------------------------
    # configuration
    # ------------------------------------------------------------------------------------------------------------------------------------------------------------------

    def _upload_extra_args(self, content_sha512: str) -> Dict[str, Any]:
        """
        Arguments for writing an S3 object: the native full-object CRC64NVME checksum, the SHA-512 of the contents as object metadata and an optional public-read ACL.

        :param content_sha512: SHA-512 of the contents being written (as hex string)
        :return: arguments dict (ExtraArgs for an upload, keyword arguments for a put)
        """
        # S3 validates the data against the (SDK computed) checksum before storing
        extra_args: Dict[str, Any] = {"ChecksumAlgorithm": "CRC64NVME", "Metadata": {sha512_string: content_sha512}}
        if self.public_readable:
            extra_args["ACL"] = "public-read"
        return extra_args

    def get_s3_transfer_config(self) -> TransferConfig:
        """
        The transfer configuration for uploads. A derived class can override this if a different configuration is desired. The hashes awsimple writes do not depend on it.

        :return: transfer configuration
        """
        # workaround threading issue https://github.com/boto/s3transfer/issues/197
        s3_transfer_config = TransferConfig(use_threads=False, multipart_threshold=default_multipart_threshold)
        return s3_transfer_config

    def get_s3_download_transfer_config(self) -> TransferConfig:
        """
        The transfer configuration for downloads. A derived class can override this if a different configuration is desired. The connection pool is sized for the
        default number of concurrent requests (see s3_max_pool_connections).

        :return: transfer configuration
        """
        # This is boto3's default (threads, 10 concurrent requests, 8 MiB multipart threshold and chunk size), which is what downloads have always used.
        return TransferConfig()

    def _get_config(self) -> Config:
        """
        :return: the botocore configuration of every AWSAccess, with a connection pool for the requests a sync makes at the same time (see s3_max_pool_connections)
        """
        return super()._get_config().merge(Config(max_pool_connections=s3_max_pool_connections))

    def _create_client_and_resource(self, factory: Any, **kwargs: Any) -> None:
        """
        Make the boto3 client and resource, with the S3 API calls of both counted in this instance's usage. The resource has a client of its own.

        :param factory: what makes them: the boto3 module (default session) or a boto3 session
        :param kwargs: keyword arguments for both, e.g. region_name or config
        """
        super()._create_client_and_resource(factory, **kwargs)
        self.usage.instrument(self.client)
        self.usage.instrument(self.resource.meta.client)

    def _create_session_client(self, service_name: str, **kwargs: Any) -> Any:
        """
        Make a further boto3 client from this instance's session, with its S3 API calls counted in this instance's usage.

        :param service_name: AWS service name, e.g. s3 or sts
        :param kwargs: keyword arguments for the client, e.g. config
        :return: the boto3 client
        """
        client = super()._create_session_client(service_name, **kwargs)
        if service_name == "s3":
            self.usage.instrument(client)
        return client

    @typechecked()
    def set_public_readable(self, public_readable: bool) -> None:
        """
        Make the objects this instance writes from now on (and a bucket it creates) readable by anyone.

        :param public_readable: True for public-read
        """
        self.public_readable = public_readable

    def _get_content_cache(self) -> S3ContentCache:
        """
        :return: the local cache of S3 object contents, with the cache directory and limits this instance has now
        """
        return S3ContentCache(self.cache_dir, self.cache_max_absolute, self.cache_max_of_free)

    # ------------------------------------------------------------------------------------------------------------------------------------------------------------------
    # common parts of S3 accesses
    # ------------------------------------------------------------------------------------------------------------------------------------------------------------------

    def _retry(self, attempt: Callable[[int], bool], description: str, retry_on: Tuple[Type[BaseException], ...] = connection_errors) -> None:
        """
        Try an S3 transfer until it is successful, with a sleep between attempts. Raises AWSimpleException if every attempt fails.

        :param attempt: does one attempt, given the attempt number (from 0), and returns True if it was successful. An exception in retry_on is also a failed attempt.
        :param description: what is attempted, for the log and for the exception, e.g. "upload a.txt to bucket/a.txt"
        :param retry_on: the exceptions after which the transfer is tried again
        """
        for attempt_number in range(self.retry_count):
            try:
                if attempt(attempt_number):
                    return
                log.warning(f"{description} : {attempt_number=} : not successful")
            except retry_on as e:
                # e.g. ProtocolError can happen for a broken connection
                log.warning(f"{description} : {attempt_number=} : {e}")
            if attempt_number + 1 < self.retry_count:
                time.sleep(self.retry_sleep_time)
        raise AWSimpleException(f"couldn't {description} after {self.retry_count} attempts")

    def _list_contents(self, prefix: str, start_after: str = "") -> Iterator[Dict[str, Any]]:
        """
        List this S3 bucket (every page of the listing). Raises BucketNotFound if the bucket does not exist.

        The listing is the only request: S3 answers it with NoSuchBucket if there is no such bucket, so no request is made first to find out.

        :param prefix: only list objects that have this prefix in their keys ("" for all objects)
        :param start_after: only list objects whose keys are after this one in the order of the listing ("" for all objects)
        :return: the "Contents" entries of the bucket listing, one per object
        """
        paginator = self.client.get_paginator("list_objects_v2")
        listing: Dict[str, Any] = {"Bucket": self.bucket_name, "Prefix": prefix}
        if start_after:
            listing["StartAfter"] = start_after
        try:
            for page in paginator.paginate(**listing):
                yield from page.get("Contents", [])  # an empty bucket has no "Contents"
        except ClientError as e:
            if boto_error_to_string(e) == "NoSuchBucket":
                raise BucketNotFound(self.bucket_name) from e
            raise

    def _read_object(self, s3_key: str) -> bytes:
        """
        Read the contents of an S3 object, and check the length and the CRC64NVME (if the S3 object has one) of what was received.
        Raises AWSimpleException if they are not the S3 object's.

        :param s3_key: S3 key
        :return: S3 object contents
        """
        assert self.resource is not None
        response = self.resource.Object(self.bucket_name, s3_key).get(ChecksumMode="ENABLED")
        body = response["Body"].read()
        if len(body) != response["ContentLength"]:
            raise AWSimpleException(f"{self.bucket_name}/{s3_key} : read {len(body)} bytes but the S3 object is {response['ContentLength']} bytes")
        s3_crc64nvme = native_checksum_to_hex(response.get("ChecksumCRC64NVME"))
        if s3_crc64nvme is not None and (body_crc64nvme := get_bytes_crc64nvme(body)) != s3_crc64nvme:
            raise AWSimpleException(f"{self.bucket_name}/{s3_key} : the CRC64NVME of what was read is {body_crc64nvme} but the S3 object's is {s3_crc64nvme}")
        return body

    def _write_object(self, data: bytes, s3_key: str, data_sha512: str, data_crc64nvme: str, retry: bool, overwrite: bool = True) -> None:
        """
        Write bytes to an S3 object, and check that the S3 object has the length and the CRC64NVME of what was written. Raises AWSimpleException if it does not.

        :param data: the contents to write
        :param s3_key: S3 key
        :param data_sha512: SHA-512 of the contents (as hex string)
        :param data_crc64nvme: CRC64NVME of the contents (as hex string)
        :param retry: True to try again after a connection error (not with overwrite=False: a refusal is an answer, not a connection error)
        :param overwrite: False to only write the object if there is no object with this key. Raises S3ObjectAlreadyExists if there is one.
        """
        assert self.resource is not None
        s3_object = self.resource.Object(self.bucket_name, s3_key)
        put_args = self._upload_extra_args(data_sha512)
        if not overwrite:
            assert not retry
            put_args["IfNoneMatch"] = "*"  # S3 then decides: it writes the object if there is none with this key, and otherwise refuses with PreconditionFailed (412)

        def _put(_unused_attempt_number: int = 0) -> bool:
            s3_object.put(Body=data, **put_args)
            return True

        if retry:
            self._retry(_put, f"upload to {self.bucket_name}/{s3_key}")
        else:
            try:
                _put()
            except ClientError as e:
                if overwrite or boto_error_to_string(e) != "PreconditionFailed":
                    raise
                if not self._is_written_by_request_sent_again(e, s3_key, len(data), data_sha512):
                    raise S3ObjectAlreadyExists(self.bucket_name, s3_key) from e
        self._check_written_object(s3_key, len(data), data_crc64nvme)

    def _is_written_by_request_sent_again(self, refusal: ClientError, s3_key: str, size: int, sha512: str) -> bool:
        """
        Determine if S3 refused a write that does not overwrite (overwrite=False) because of this write itself. botocore sends a request again when it gets no
        response to it (e.g. the connection was lost). If S3 had already written the object for the request that got no response, it refuses the request that is sent
        again, since the object now exists. That is this write's own object, so the write was successful.

        A refusal of a request that was not sent again says that there was an object before this write, and no request is made to find out more.

        :param refusal: the PreconditionFailed that S3 answered the write with
        :param s3_key: S3 key
        :param size: size of the contents that were to be written in bytes
        :param sha512: SHA-512 of the contents that were to be written (as hex string)
        :return: True if the request was sent again and the S3 object has the contents that were to be written
        """
        if refusal.response.get("ResponseMetadata", {}).get("RetryAttempts", 0) < 1:
            return False
        s3_object_metadata = self._get_s3_object_metadata_if_exists(s3_key)
        written = s3_object_metadata is not None and s3_object_metadata.size == size and s3_object_metadata.get_content_sha512() == sha512
        log.warning(f"{self.bucket_name}/{s3_key} : S3 refused a write that was sent again, since the object exists : it has the contents that were to be written : {written}")
        return written

    def _check_written_object(self, s3_key: str, expected_size: int, expected_crc64nvme: str) -> None:
        """
        Check that an S3 object that was just written has the length and the CRC64NVME of what was written. Raises AWSimpleException if it does not.

        :param s3_key: S3 key
        :param expected_size: size of what was written in bytes
        :param expected_crc64nvme: CRC64NVME of what was written (as hex string)
        """
        s3_object_metadata = self.get_s3_object_metadata(s3_key)
        if s3_object_metadata.size != expected_size:
            raise AWSimpleException(f"{self.bucket_name}/{s3_key} : wrote {expected_size} bytes but the S3 object is {s3_object_metadata.size} bytes")
        if s3_object_metadata.crc64nvme != expected_crc64nvme:
            raise AWSimpleException(f"{self.bucket_name}/{s3_key} : the CRC64NVME of what was written is {expected_crc64nvme} but the S3 object's is {s3_object_metadata.crc64nvme}")

    def _get_download_fault(self, dest_path: Path, s3_object_metadata: S3ObjectMetadata) -> Union[str, None]:
        """
        Check that a file that was just downloaded has the length and the CRC64NVME (if the S3 object has one) of the S3 object.

        :param dest_path: path to the downloaded file
        :param s3_object_metadata: S3 object metadata
        :return: None if the file has the S3 object's length and CRC64NVME, otherwise what is wrong with it (with the values that differ)
        """
        fault = None
        if (dest_size := os.path.getsize(dest_path)) != s3_object_metadata.size:
            fault = f"downloaded {dest_size} bytes but the S3 object is {s3_object_metadata.size} bytes"
        elif s3_object_metadata.crc64nvme is not None and (dest_crc64nvme := get_file_crc64nvme(dest_path)) != s3_object_metadata.crc64nvme:
            fault = f"the downloaded CRC64NVME is {dest_crc64nvme} but the S3 object's is {s3_object_metadata.crc64nvme} (both are {dest_size} bytes)"
        if fault is not None:
            log.warning(f"{self.bucket_name}/{s3_object_metadata.key} to {dest_path} : {fault}")
        return fault

    def _make_download_transfer_manager(self) -> TransferManager:
        """
        :return: a transfer manager for downloads with this instance's download transfer configuration (a context manager)
        """
        transfer_config = self.get_s3_download_transfer_config()
        executor_cls = None if transfer_config.use_threads else NonThreadedExecutor
        return TransferManager(self.client, transfer_config, executor_cls=executor_cls)

    def _get_download_worker_count(self) -> int:
        """
        :return: the number of S3 objects that are worked on at the same time (downloaded by a sync, or verified), from this instance's download transfer configuration
        """
        transfer_config = self.get_s3_download_transfer_config()
        return transfer_config.max_request_concurrency if transfer_config.use_threads else 1

    def _transfer_download(
        self,
        transfer_manager: TransferManager,
        s3_object_metadata: S3ObjectMetadata,
        file_path: Path,
        callback: Union[Callable[[int], None], None] = None,
        extra_args: Union[Dict[str, Any], None] = None,
    ) -> None:
        """
        Download an S3 object to a file with a transfer manager, and wait for it. The transfer manager is given the size and ETag from the metadata, so it makes no
        metadata request of its own: the metadata request the caller made is the only one. Every download of awsimple to a file is done here. What was downloaded is
        not checked here (see _finish_download()).

        :param transfer_manager: transfer manager to download with
        :param s3_object_metadata: metadata of the S3 object to download
        :param file_path: path of the file to download to
        :param callback: called as bytes are transferred, with the number of bytes transferred since the last call
        :param extra_args: extra arguments of the download, e.g. the VersionId
        """
        assert self.bucket_name is not None
        subscribers: List[Any] = [ProvideMetadataSubscriber(s3_object_metadata)]
        if callback is not None:
            subscribers.append(ProgressCallbackInvoker(callback))
        transfer_manager.download(self.bucket_name, s3_object_metadata.key, str(file_path), extra_args, subscribers).result()

    def _finish_download(self, file_path: Path, s3_object_metadata: S3ObjectMetadata) -> Union[str, None]:
        """
        The last step of every download: check the downloaded file against the S3 object (see _get_download_fault()) and, if it is intact, give it the modification time
        of the S3 object.

        :param file_path: path to the downloaded file
        :param s3_object_metadata: S3 object metadata
        :return: None if the file is intact, otherwise what is wrong with it
        """
        if (fault := self._get_download_fault(file_path, s3_object_metadata)) is None:
            set_file_mtime(file_path, s3_object_metadata.mtime)
        return fault

    def _is_upload_needed(self, s3_key: str, size: int, crc64nvme: str, sha512: str, mtime: Union[float, None] = None) -> bool:
        """
        Determine if contents differ from the S3 object they would be written to. The hashes compared are of the whole contents, so this does not depend on how either
        was (or will be) uploaded.

        :param s3_key: S3 key
        :param size: size of the contents in bytes
        :param crc64nvme: CRC64NVME of the contents (as hex string)
        :param sha512: SHA-512 of the contents (as hex string)
        :param mtime: modification time of the contents (None if they have none, e.g. they are not a file)
        :return: True if the S3 object does not exist, is not known to have these contents, or would gain a checksum or SHA-512 it does not have
        """
        # one request: the metadata of the S3 object, which also tells if there is one
        if (s3_object_metadata := self._get_s3_object_metadata_if_exists(s3_key)) is None:
            return True
        log.info(f"{s3_object_metadata=}")
        if s3_object_metadata.crc64nvme is not None:
            # Use the native full-object checksum, if the object has one. A CRC is not collision resistant, so the size and the SHA-512 must also be the same. An object
            # that has no SHA-512 is written again so that it gains one (every S3 object awsimple writes has its SHA-512, which is what the cache finds it by).
            return not (crc64nvme == s3_object_metadata.crc64nvme and size == s3_object_metadata.size and sha512 == s3_object_metadata.get_content_sha512())
        if s3_object_metadata.sha512 is not None:
            # the object was written by another tool with a native full-object SHA-512 checksum
            return sha512 != s3_object_metadata.sha512
        if s3_object_metadata.metadata_sha512 is not None or mtime is None:
            # No native checksum, so the object is always written again so that it gains one: it has the metadata SHA-512 only (e.g. written by an older awsimple),
            # or there is nothing else to compare.
            return True
        # no hash is available, so compare modification time and file size (free and robust, but weaker than a hash)
        return not (size == s3_object_metadata.size and isclose(mtime, s3_object_metadata.mtime.timestamp(), abs_tol=self.mtime_abs_tol))

    # ------------------------------------------------------------------------------------------------------------------------------------------------------------------
    # buckets
    # ------------------------------------------------------------------------------------------------------------------------------------------------------------------

    @typechecked()
    def bucket_list(self) -> list:
        """
        list out all buckets
        (not called list_buckets() since that's used in boto3 but this returns a list of bucket strings not a list of dicts)

        :return: list of buckets
        """
        return [b["Name"] for b in self.client.list_buckets()["Buckets"]]

    @typechecked()
    def bucket_exists(self) -> bool:
        """
        Test if S3 bucket exists. Only an answer from S3 that says so is taken as "exists" or "does not exist":

        - 200: the bucket exists (True).
        - 404: there is no such bucket (False).
        - 403: the bucket exists, but this account has no access to it, e.g. it is owned by someone else (True, with a warning). What is then done with the bucket fails
          with the access error.
        - 301: the bucket exists, in another region (True, with a warning).
        - anything else (e.g. 400 for a bucket name that is not valid or for credentials that have expired, or 503 once the retries are used up): whether the bucket exists
          is not known, so the ClientError is raised (with a warning that has the details).

        An error that is not an answer from S3 (e.g. no connection or no credentials) is raised as it is.

        :return: True if bucket exists
        """

        # use a "custom" config so that .head_bucket() doesn't take a really long time if the bucket does not exist
        if self.is_mocked():
            s3 = self.client  # the existing client is already the mock's
        else:
            config = Config(connect_timeout=5, retries={"max_attempts": 3, "mode": "standard"})
            s3 = self._create_session_client("s3", config=config)  # from the session, so the configured profile/keys/region are honored
        assert self.bucket_name is not None
        try:
            response = s3.head_bucket(Bucket=self.bucket_name)
        except ClientError as e:
            # the response to a HEAD has no body, so the HTTP status code is all there is to tell the cases apart
            response_metadata = e.response.get("ResponseMetadata", {})
            status_code = response_metadata.get("HTTPStatusCode")
            bucket_region = response_metadata.get("HTTPHeaders", {}).get("x-amz-bucket-region")
            details = f"{status_code=} error={e.response.get('Error')} {bucket_region=} request_id={response_metadata.get('RequestId')} retry_attempts={response_metadata.get('RetryAttempts')}"
            if status_code == 404:
                log.info(f'S3 bucket "{self.bucket_name}" does not exist ({details})')
                return False
            if status_code == 403:
                log.warning(f'S3 bucket "{self.bucket_name}" exists, but access to it is denied: it is owned by another account, or the permission to access it is missing ({details})')
                return True
            if status_code == 301:
                log.warning(f'S3 bucket "{self.bucket_name}" exists, but in another region ({details})')
                return True
            log.warning(f'can not tell if S3 bucket "{self.bucket_name}" exists ({details})')
            raise
        log.debug(f'S3 bucket "{self.bucket_name}" exists (bucket_region={response.get("BucketRegion")})')
        return True

    @typechecked()
    def create_bucket(self) -> bool:
        """
        create S3 bucket

        :return: True if bucket created. In us-east-1, S3 also answers a request to create a bucket that this account already has with success (in every other region
          with BucketAlreadyOwnedByYou), so there True does not say that the bucket is new.
        """

        # this is ugly, but create_bucket needs to be told the region explicitly (it doesn't just take it from the config)
        if (region := self.get_region()) is None:
            raise RuntimeError("no region given (check ~.aws/config")
        # except for us-east-1: a bucket is made there by giving no location, and S3 refuses "us-east-1" as one (InvalidLocationConstraint)
        location: Dict[str, Any] = {} if region == s3_default_region else {"CreateBucketConfiguration": {"LocationConstraint": region}}

        try:
            self.client.create_bucket(Bucket=self.bucket_name, **location)
            self.client.get_waiter("bucket_exists").wait(Bucket=self.bucket_name)
            if self.public_readable:
                # Enable per-object ACLs by setting ObjectOwnership to BucketOwnerPreferred (the default BucketOwnerEnforced disallows ACLs).
                # This allows mixing public and private objects in the same bucket via per-object ACL on upload.
                self.client.put_bucket_ownership_controls(
                    Bucket=self.bucket_name,
                    OwnershipControls={"Rules": [{"ObjectOwnership": "BucketOwnerPreferred"}]},
                )
                self.client.put_public_access_block(
                    Bucket=self.bucket_name,
                    PublicAccessBlockConfiguration={"BlockPublicAcls": False, "IgnorePublicAcls": False, "BlockPublicPolicy": False, "RestrictPublicBuckets": False},
                )
            created = True
        except self.client.exceptions.BucketAlreadyOwnedByYou:
            created = False  # already exists and owned by you
        except self.client.exceptions.BucketAlreadyExists as e:
            # bucket already exists and is owned by someone else
            raise S3BucketAlreadyExistsNotOwnedByYou(str(self.bucket_name)) from e
        return created

    @typechecked()
    def delete_bucket(self) -> bool:
        """
        delete S3 bucket

        :return: True if bucket deleted (False if didn't exist in the first place)
        """
        try:
            self.client.delete_bucket(Bucket=self.bucket_name)
            deleted = True
        except ClientError as e:
            log.info(f"{self.bucket_name=}{e=}")  # does not exist
            deleted = False
        return deleted

    # ------------------------------------------------------------------------------------------------------------------------------------------------------------------
    # objects: metadata and listings
    # ------------------------------------------------------------------------------------------------------------------------------------------------------------------

    @typechecked()
    def get_s3_object_url(self, s3_key: str) -> str:
        """
        Get S3 object URL

        :param s3_key: S3 key
        :return: object URL
        """
        if self._bucket_region is None:
            bucket_location = self.client.get_bucket_location(Bucket=self.bucket_name)
            self._bucket_region = bucket_location["LocationConstraint"] or s3_default_region  # LocationConstraint is None for us-east-1
        url = f"https://{self.bucket_name}.s3.{self._bucket_region}.amazonaws.com/{s3_key}"
        return url

    @typechecked()
    def get_s3_object_metadata(self, s3_key: str) -> S3ObjectMetadata:
        """
        Get S3 object metadata. Raises AWSimpleException if the object does not exist.

        :param s3_key: S3 key
        :return: S3ObjectMetadata
        """
        if (s3_object_metadata := self._get_s3_object_metadata_if_exists(s3_key)) is None:
            raise AWSimpleException(f"{self.bucket_name=} {s3_key=} does not exist")
        return s3_object_metadata

    def _get_s3_object_metadata_if_exists(self, s3_key: str) -> Union[S3ObjectMetadata, None]:
        """
        Get S3 object metadata, with one request to S3 (which is also how to find out if an S3 object exists when its metadata is needed if it does).

        :param s3_key: S3 key
        :return: S3ObjectMetadata, or None if the object does not exist
        """
        try:
            head = self.client.head_object(Bucket=self.bucket_name, Key=s3_key, ChecksumMode="ENABLED")
        except ClientError as e:
            if boto_error_to_string(e) in ("404", "NoSuchKey", "NotFound"):
                log.debug(f"{self.bucket_name=} {s3_key=} does not exist ({e})")
                return None
            raise
        assert isinstance(self.bucket_name, str)  # mainly for the type checker
        # sha512 and crc64nvme are S3's native (server-validated) full-object checksums; metadata_sha512 is the SHA-512 in awsimple's object metadata (not validated by S3)
        s3_object_metadata = S3ObjectMetadata(
            self.bucket_name,
            s3_key,
            head["ContentLength"],
            head["LastModified"],
            head["ETag"][1:-1].lower(),
            native_checksum_to_hex(head.get("ChecksumSHA512")),
            self.get_s3_object_url(s3_key),
            head.get("Metadata", {}).get(sha512_string),
            native_checksum_to_hex(head.get("ChecksumCRC64NVME")),
            head.get("VersionId"),
            head.get("ChecksumType"),
            {name: value for name, value in head.items() if name.startswith("Checksum") and name != "ChecksumType"},  # e.g. ChecksumCRC64NVME, ChecksumSHA512, ChecksumCRC32
        )
        log.debug(f"{s3_object_metadata=}")
        return s3_object_metadata

    @typechecked()
    def object_exists(self, s3_key: str) -> bool:
        """
        determine if an s3 object exists

        :param s3_key: the S3 object key
        :return: True if object exists
        """
        assert self.resource is not None
        bucket_resource = self.resource.Bucket(self.bucket_name)
        objs = list(bucket_resource.objects.filter(Prefix=s3_key))
        object_exists = len(objs) > 0 and objs[0].key == s3_key
        log.debug(f"{self.bucket_name}:{s3_key} : {object_exists=}")
        return object_exists

    @typechecked()
    def list_objects(self, prefix: str = "", start_after: str = "") -> Dict[str, S3ListedObject]:
        """
        List the objects in this S3 bucket, with what the bucket listing itself gives for each one: size, modification time, ETag and storage class.

        This makes no request per object (a listing request returns up to 1000 objects), so use it instead of .dir() when that is all you need, e.g. to compare a bucket with
        local files. Use .dir() for all of an object's metadata, including its checksums. Raises BucketNotFound if the bucket does not exist.

        A bucket is listed in the order of its keys (as UTF-8 bytes). With start_after, S3 starts the listing after that key, so what was listed before is not listed (or
        paid for) again: e.g. give the last key of the previous listing to get the objects that were written since with keys after it. It does not have to be the key of
        an object, and it is the whole key (it includes the prefix).

        :param prefix: only list objects that have this prefix in their keys (omit for all objects)
        :param start_after: only list objects whose keys are after this key (omit for all objects)
        :return: a dict where key is the S3 key and the value is S3ListedObject, in the order of the bucket listing
        """
        # an object's storage class is not given by every S3 implementation when it is the default
        return {
            content["Key"]: S3ListedObject(content["Key"], content["Size"], content["LastModified"], content["ETag"][1:-1].lower(), content.get("StorageClass", "STANDARD"))
            for content in self._list_contents(prefix, start_after)
        }

    @typechecked()
    def dir(self, prefix: str = "", start_after: str = "") -> Dict[str, S3ObjectMetadata]:
        """
        Do a "directory" of an S3 bucket where the returned dict key is the S3 key and the value is an S3ObjectMetadata object.

        This makes a request for every object. Use .list_objects() if the size, modification time, ETag and storage class are all you need.
        Use the faster .keys() method if all you need are the keys. Raises BucketNotFound if the bucket does not exist.

        :param prefix: only do a dir on objects that have this prefix in their keys (omit for all objects)
        :param start_after: only do a dir on objects whose keys are after this key in the order of the bucket listing (omit for all objects, see .list_objects())
        :return: a dict where key is the S3 key and the value is S3ObjectMetadata
        """
        return {content["Key"]: self.get_s3_object_metadata(content["Key"]) for content in self._list_contents(prefix, start_after)}

    def keys(self, prefix: str = "", start_after: str = "") -> List[str]:
        """
        List all the keys in this S3 Bucket.

        Note that this should be faster than .dir() if all you need are the keys and not the metadata. Raises BucketNotFound if the bucket does not exist.

        :param prefix: only do a dir on objects that have this prefix in their keys (omit for all objects)
        :param start_after: only list keys that are after this key in the order of the bucket listing (omit for all keys, see .list_objects())
        :return: a sorted list of all the keys in this S3 Bucket (sorted for consistency)
        """
        return sorted(content["Key"] for content in self._list_contents(prefix, start_after))

    # ------------------------------------------------------------------------------------------------------------------------------------------------------------------
    # objects: write and read
    # ------------------------------------------------------------------------------------------------------------------------------------------------------------------

    @typechecked()
    def read_bytes(self, s3_key: str) -> bytes:
        """
        Read contents of an S3 object as bytes. The length and the CRC64NVME (when the S3 object has one) of what was read are checked, as for every read.

        :param s3_key: S3 key
        :return: S3 object as bytes
        """
        log.debug(f"reading {self.bucket_name}/{s3_key}")
        return self._read_object(s3_key)

    @typechecked()
    def read_string(self, s3_key: str) -> str:
        """
        Read contents of an S3 object as a string

        :param s3_key: S3 key
        :return: S3 object as a string
        """
        return self.read_bytes(s3_key).decode()

    @typechecked()
    def read_lines(self, s3_key: str) -> List[str]:
        """
        Read contents of an S3 object as a list of strings

        :param s3_key: S3 key
        :return: a list of strings
        """
        return self.read_string(s3_key).splitlines()

    @typechecked()
    def write_bytes(self, input_bytes: bytes, s3_key: str, overwrite: bool = True) -> None:
        """
        Write bytes to an S3 object, e.g. contents that are compressed or are not text. As every object awsimple writes, it gets the CRC64NVME and the SHA-512 of its
        contents, and what was written is checked.

        With overwrite=False the object is only written if there is no object with this key, and S3ObjectAlreadyExists is raised if there is one. S3 decides that as part
        of the write itself (a conditional write), so of several writers of one key exactly one writes it, also when they write at the same time: there is no check
        before the write that another writer could get in after. An object store that is S3 compatible has to support conditional writes for this.

        A write whose request had to be sent again (S3 gave no response to it, e.g. the connection was lost) may have been written by the request that got no response,
        and S3 then refuses the one sent again. Such a refusal is only S3ObjectAlreadyExists if the S3 object does not have the contents that were to be written.

        :param input_bytes: input bytes
        :param s3_key: S3 key
        :param overwrite: False to only write the object if there is no object with this key
        """
        log.debug(f"writing {self.bucket_name}/{s3_key}")
        self._write_object(input_bytes, s3_key, get_bytes_sha512(input_bytes), get_bytes_crc64nvme(input_bytes), retry=False, overwrite=overwrite)

    @typechecked()
    def write_string(self, input_str: str, s3_key: str, overwrite: bool = True) -> None:
        """
        Write a string to an S3 object

        :param input_str: input string
        :param s3_key: S3 key
        :param overwrite: False to only write the object if there is no object with this key (S3ObjectAlreadyExists is raised if there is one, see .write_bytes())
        """
        self.write_bytes(input_str.encode(), s3_key, overwrite)

    @typechecked()
    def write_lines(self, input_lines: List[str], s3_key: str, overwrite: bool = True) -> None:
        """
        Write a list of strings to an S3 bucket

        :param input_lines: a list of  strings
        :param s3_key: S3 key
        :param overwrite: False to only write the object if there is no object with this key (S3ObjectAlreadyExists is raised if there is one, see .write_bytes())
        """
        self.write_string("\n".join(input_lines), s3_key, overwrite)

    @typechecked()
    def delete_object(self, s3_key: str) -> None:
        """
        Delete an S3 object

        :param s3_key: S3 key
        """
        log.info(f"deleting {self.bucket_name}/{s3_key}")
        assert self.resource is not None
        self.resource.Object(self.bucket_name, s3_key).delete()

    # ------------------------------------------------------------------------------------------------------------------------------------------------------------------
    # objects: upload
    # ------------------------------------------------------------------------------------------------------------------------------------------------------------------

    @typechecked()
    def upload(self, file_path: Union[str, Path], s3_key: str, force: bool = False) -> bool:
        """
        Upload a file to an S3 object

        :param file_path: path to file to upload
        :param s3_key: S3 key
        :param force: True to force the upload, even if the file hash matches the S3 contents
        :return: True if uploaded, False if the S3 object was already up to date. Raises AWSimpleException if the upload fails after all retries.
        """

        log.info(f'S3 upload : "{file_path}" to {self.bucket_name}/{s3_key}')

        file_path = Path(file_path)
        file_size = os.path.getsize(file_path)
        file_crc64nvme = get_file_crc64nvme(file_path)
        file_sha512 = get_file_sha512(file_path)

        if not (force or self._is_upload_needed(s3_key, file_size, file_crc64nvme, file_sha512, os.path.getmtime(file_path))):
            log.info(f"file checksum of {file_crc64nvme} is the same as is already on S3 and force={force} - not uploading")
            return False

        log.info(f"local file : {file_crc64nvme=},{file_sha512=},force={force} - uploading")
        extra_args = self._upload_extra_args(file_sha512)

        def _upload(_unused_attempt_number: int) -> bool:
            self.client.upload_file(str(file_path), self.bucket_name, s3_key, ExtraArgs=extra_args, Config=self.get_s3_transfer_config())
            return True

        # a RuntimeError is also tried again (see the threading issue in get_s3_transfer_config())
        self._retry(_upload, f"upload {file_path} to {self.bucket_name}/{s3_key}", (*connection_errors, RuntimeError))
        self._check_written_object(s3_key, file_size, file_crc64nvme)
        return True

    @typechecked()
    def upload_object_as_json(self, json_serializable_object: Union[List, Dict], s3_key: str, force: bool = False) -> bool:
        """
        Upload a serializable Python object to an S3 object

        :param json_serializable_object: serializable object
        :param s3_key: S3 key (".json" is added if it does not end with it)
        :param force: True to force the upload, even if the file hash matches the S3 contents
        :return: True if uploaded, False if the S3 object was already up to date. Raises AWSimpleException if the upload fails after all retries.
        """

        s3_key = _get_json_key(s3_key)
        json_as_bytes = serializable_object_to_json_as_bytes(json_serializable_object)
        json_crc64nvme = get_bytes_crc64nvme(json_as_bytes)
        json_sha512 = get_bytes_sha512(json_as_bytes)

        # an S3 object without a native checksum or without a SHA-512 is always written again, so that it gains one
        if not (force or self._is_upload_needed(s3_key, len(json_as_bytes), json_crc64nvme, json_sha512)):
            log.info(f"checksum of {json_crc64nvme} is the same as is already on S3 and force={force} - not uploading")
            return False

        log.info(f"{json_crc64nvme=},force={force} - uploading")
        self._write_object(json_as_bytes, s3_key, json_sha512, json_crc64nvme, retry=True)
        return True

    # ------------------------------------------------------------------------------------------------------------------------------------------------------------------
    # objects: download
    # ------------------------------------------------------------------------------------------------------------------------------------------------------------------

    @typechecked()
    def download(self, s3_key: str, dest_path: Union[str, Path], s3_object_metadata: Union[S3ObjectMetadata, None] = None, callback: Union[Callable[[int], None], None] = None) -> bool:
        """
        Download an S3 object

        :param s3_key: S3 key
        :param dest_path: destination file or directory path. If the path is a directory, the file will be downloaded under that directory, at the path s3_key_to_local_path() gives the S3 key.
        :param s3_object_metadata: the S3 object's metadata, if the caller already has it (from get_s3_object_metadata()). It is what the downloaded file's length and CRC64NVME are
          checked against and where its mtime comes from, so no request for the metadata is made at all. If the download or the check fails, the download is tried
          again with new metadata, since what the caller had may be out of date. Without it, one request for the metadata is made.
        :param callback: called as bytes are transferred, with the number of bytes transferred since the last call (may be called from other threads). If the download is tried
          again, the bytes of every attempt are reported.
        :return: True if downloaded successfully. Raises AWSimpleException if the download fails after all retries.
        """

        if isinstance(dest_path, str):
            log.info(f"{dest_path} is not Path object.  Non-Path objects will be deprecated in the future")
            dest_path = Path(dest_path)

        if dest_path.is_dir():
            dest_path = s3_key_to_local_path(dest_path, s3_key)

        log.info(f'S3 download : {self.bucket_name}:{s3_key} to "{dest_path}" ("{dest_path.absolute()}")')

        dest_path.parent.mkdir(parents=True, exist_ok=True)
        known_metadata = s3_object_metadata

        def _download(attempt_number: int) -> bool:
            # One request for the metadata, before the download, if the caller did not give it or it may be out of date since an attempt with it failed. The transfer
            # manager gets its size and ETag from it and so makes no request of its own.
            metadata = self.get_s3_object_metadata(s3_key) if known_metadata is None or attempt_number > 0 else known_metadata
            log.debug(sf("S3 download", bucket_name=self.bucket_name, s3_key=s3_key, dest_path=dest_path, s3_object_metadata=metadata))
            with self._make_download_transfer_manager() as transfer_manager:
                self._transfer_download(transfer_manager, metadata, dest_path, callback)
            # not intact: an incomplete or corrupted transfer, or the S3 object was written again during the download
            return self._finish_download(dest_path, metadata) is None

        # the transfer manager's own errors are also tried again, e.g. the S3 object was written again during a download in parts (its ETag is no longer the metadata's)
        self._retry(_download, f"download {self.bucket_name}/{s3_key} to {dest_path}", (*connection_errors, RetriesExceededError, S3DownloadFailedError))
        return True

    @typechecked()
    def download_cached(self, s3_key: str, dest_path: Path) -> S3DownloadStatus:
        """
        download from AWS S3 with caching

        :param dest_path: destination full path or directory. If the path is a directory, the file will be downloaded under that directory, at the path s3_key_to_local_path() gives the S3 key.
        :param s3_key: S3 key of source
        :return: S3DownloadStatus instance
        """

        if dest_path.is_dir():
            dest_path = s3_key_to_local_path(dest_path, s3_key)
        log.info(f'S3 download_cached : {self.bucket_name}:{s3_key} to "{dest_path}" ("{dest_path.absolute()}")')

        self.download_status = S3DownloadStatus()  # init
        content_cache = self._get_content_cache()
        s3_object_metadata = self.get_s3_object_metadata(s3_key)

        self.download_status.cache_hit = content_cache.copy_to(s3_object_metadata, dest_path)
        if not self.download_status.cache_hit:
            log.info(f"{self.bucket_name=}/{s3_key=} cache miss : {dest_path=} ({dest_path.absolute()})")
            self.download(s3_key, dest_path, s3_object_metadata)  # raises AWSimpleException on failure, so we don't write a bad cache entry or falsely report success
            self.download_status.cache_write = content_cache.write(s3_object_metadata, dest_path, get_file_sha512(dest_path))
        self.download_status.success = True

        return self.download_status

    @typechecked()
    def download_object_as_json(self, s3_key: str) -> Union[List, Dict]:
        """
        Download an S3 object that is JSON as a Python object

        :param s3_key: S3 key (".json" is added if it does not end with it)
        :return: the Python object
        """
        s3_key = _get_json_key(s3_key)
        obj = json.loads(self._read_object(s3_key).decode("utf-8"))
        return obj

    @typechecked()
    def download_object_as_json_cached(self, s3_key: str) -> Union[List, Dict]:
        """
        Download an S3 object that is JSON as a Python object, with caching. What was done is in self.download_status.

        :param s3_key: S3 key (".json" is added if it does not end with it)
        :return: the Python object
        """
        s3_key = _get_json_key(s3_key)

        self.download_status = S3DownloadStatus()  # init
        content_cache = self._get_content_cache()
        s3_object_metadata = self.get_s3_object_metadata(s3_key)

        body = content_cache.read(s3_object_metadata)
        self.download_status.cache_hit = body is not None
        if body is None:
            log.info(f"{self.bucket_name=}/{s3_key=} cache miss)")
            body = self._read_object(s3_key)
            object_from_json = json.loads(body)  # before the cache write, so that contents that are not JSON are not cached
            self.download_status.cache_write = content_cache.write(s3_object_metadata, body, get_bytes_sha512(body))
        else:
            object_from_json = json.loads(body)
        self.download_status.success = True

        return object_from_json

    # ------------------------------------------------------------------------------------------------------------------------------------------------------------------
    # sync
    # ------------------------------------------------------------------------------------------------------------------------------------------------------------------

    def _sync_download_object(self, transfer_manager: TransferManager, sync_object: S3SyncObject, stop_event: Union[Event, None]) -> S3SyncObject:
        """
        Download one S3 object of a sync to its local file, with one metadata request. The download is to a temporary file that only becomes the local file once its
        length and CRC64NVME (if the S3 object has one) are the S3 object's. A failure is put in the sync object, not raised.

        :param transfer_manager: transfer manager to download with
        :param sync_object: the object to download
        :param stop_event: set to request a stop
        :return: the sync object, with the outcome of the download
        """
        local_path = sync_object.local_path
        assert local_path is not None
        assert self.bucket_name is not None
        if stop_event is not None and stop_event.is_set():
            sync_object.set_outcome(S3SyncOutcome.not_attempted)
            return sync_object
        try:
            s3_object_metadata = self.get_s3_object_metadata(sync_object.key)
            sync_object.size = s3_object_metadata.size  # the object may have been written again since the listing
            # on a versioned bucket, download the version the metadata is of
            extra_args = {} if s3_object_metadata.version_id is None else {"VersionId": s3_object_metadata.version_id}
            local_path.parent.mkdir(parents=True, exist_ok=True)
            with atomic_write_path(local_path) as temp_path:
                self._transfer_download(transfer_manager, s3_object_metadata, temp_path, extra_args=extra_args)
                if (fault := self._finish_download(temp_path, s3_object_metadata)) is not None:
                    raise AWSimpleException(f"{self.bucket_name}/{sync_object.key} : {fault}")  # the reason of the failed object, so it says what differs
            sync_object.set_outcome(S3SyncOutcome.downloaded)
        except (AWSimpleException, OSError, RetriesExceededError, S3DownloadFailedError, *connection_errors) as e:
            # a failure of one object is an outcome of a sync, which goes on with the other objects
            log.warning(f'{self.bucket_name}/{sync_object.key} to "{local_path}" : {e}')
            sync_object.set_outcome(S3SyncOutcome.failed, str(e))
        return sync_object

    @typechecked()
    def sync_to_directory(
        self,
        dest_dir: Path,
        prefix: str = "",
        size_only: bool = False,
        dry_run: bool = False,
        stop_event: Union[Event, None] = None,
        callback: Union[Callable[[S3SyncObject], None], None] = None,
    ) -> S3SyncResult:
        """
        Bring a local directory up to date with this S3 bucket (or the objects with a prefix), like "aws s3 sync" from a bucket to a directory. Local files are never deleted.

        The bucket is listed once (see list_objects()). An object is downloaded when its local file is missing, has a different size, or is older than the S3 object. Only an
        object that is downloaded takes a metadata request (one), which the length and CRC64NVME of what was downloaded are checked against. A downloaded file gets the
        modification time of the S3 object, and only replaces the local file once it is complete and checked.

        The local file of a key is s3_key_to_local_path() of the key without the prefix, under dest_dir. Not downloaded, and in the result as skipped with the reason: keys that
        end with "/" (folder markers), objects in a storage class that has to be restored first (GLACIER, DEEP_ARCHIVE - also when they have been restored), every key of a
        group that is the same local file (e.g. "a/b" and "a//b", or on Windows and macOS keys that only differ in case), and a key that is a file where other keys need a
        directory ("a" when there is also "a/b"). A key that can not be a local file, or a download that fails, is in the result as failed with the reason, and the sync goes
        on with the other objects. Raises BucketNotFound if the bucket does not exist.

        Downloads use get_s3_download_transfer_config() (by default 10 at a time).

        :param dest_dir: destination directory (made if it does not exist)
        :param prefix: only sync objects that have this prefix in their keys (omit for all objects). It is a string prefix, so it normally ends with "/".
        :param size_only: True to only compare sizes, not modification times
        :param dry_run: True to download nothing (and make no directory): the objects that a sync downloads are in the result as S3SyncOutcome.would_download
        :param stop_event: set this event (e.g. from the callback or another thread) to request a stop: downloads that have started are completed, and the others are in the
          result as S3SyncOutcome.not_attempted
        :param callback: called with every object when its outcome is known, from the thread that called this method
        :return: the outcome of every listed object. Its get_count() and get_size() without an outcome are the object count and total size of the listing.
        """
        result = S3SyncResult(plan_sync(self.list_objects(prefix), dest_dir, prefix, size_only, self.mtime_abs_tol))
        to_download = result.get_objects(S3SyncOutcome.would_download)
        if callback is not None:
            for sync_object in result.objects.values():
                if dry_run or sync_object.outcome != S3SyncOutcome.would_download:
                    callback(sync_object)
        if dry_run or len(to_download) == 0:
            return result

        log.info(f'S3 sync : {self.bucket_name}/{prefix} to "{dest_dir}" : downloading {len(to_download)} of {len(result.objects)} objects')
        dest_dir.mkdir(parents=True, exist_ok=True)
        with self._make_download_transfer_manager() as transfer_manager, ThreadPoolExecutor(self._get_download_worker_count()) as executor:
            futures = [executor.submit(self._sync_download_object, transfer_manager, sync_object, stop_event) for sync_object in to_download]
            for future in as_completed(futures):
                if callback is not None:
                    callback(future.result())
        result.stopped = result.get_count(S3SyncOutcome.not_attempted) > 0
        return result

    # ------------------------------------------------------------------------------------------------------------------------------------------------------------------
    # verify
    # ------------------------------------------------------------------------------------------------------------------------------------------------------------------

    def _verify_object(self, verify_object: S3VerifyObject, stop_event: Union[Event, None]) -> S3VerifyObject:
        """
        Verify the local file of one S3 object against the metadata of the S3 object, with one metadata request. A failure is put in the verify object, not raised.

        :param verify_object: the object to verify
        :param stop_event: set to request a stop
        :return: the verify object, with the outcome of the verification
        """
        if stop_event is not None and stop_event.is_set():
            return verify_object  # stays not attempted
        try:
            s3_object_metadata = self.get_s3_object_metadata(verify_object.key)
        except (AWSimpleException, OSError, *connection_errors) as e:
            # e.g. the object was deleted since the listing, or the request failed. A failure of one object is an outcome of a verification, which goes on with the others.
            log.warning(f"{self.bucket_name}/{verify_object.key} : could not get the metadata to verify with : {e}")
            verify_object.set_outcome(S3VerifyOutcome.failed, f"could not get the metadata of the S3 object ({e})")
            return verify_object
        verify_local_file(verify_object, s3_object_metadata, self.mtime_abs_tol)
        return verify_object

    @typechecked()
    def verify_directory(
        self,
        dest_dir: Path,
        prefix: str = "",
        sync_result: Union[S3SyncResult, None] = None,
        stop_event: Union[Event, None] = None,
        callback: Union[Callable[[S3VerifyObject], None], None] = None,
    ) -> S3VerifyResult:
        """
        Verify the files of a local directory against this S3 bucket (or the objects with a prefix), e.g. a directory that sync_to_directory() brought up to date: every
        local file of an S3 object is compared with the metadata of the S3 object. Nothing is changed, locally or in S3.

        For every S3 object that has a local file to verify, the metadata of the object is requested (so, unlike a sync, this makes a request per object, and it reads
        every local file to calculate its hash). The local file is verified when it has:

        - the size of the S3 object,
        - the hash of the S3 object: the strongest hash of the whole contents that S3 has for it, which is its SHA-512 (S3's native one, or the one awsimple writes as
          object metadata), otherwise S3's native full-object SHA-256, SHA-1, CRC64NVME, CRC32C or CRC32 checksum. An object S3 has no such hash for (it was written
          without a checksum, or it has a composite checksum of its parts) is verified without one, and S3VerifyObject.hash_name is then None.
        - the modification time of the S3 object, to within mtime_abs_tol seconds (a downloaded file gets the modification time of its S3 object).

        A local file that is missing, or whose size or hash is not the S3 object's, has the outcome S3VerifyOutcome.differs. One that has the contents of the S3 object
        but not its modification time is S3VerifyOutcome.mtime_differs. An object that could not be verified (e.g. its metadata could not be had) is S3VerifyOutcome.failed,
        and the verification goes on with the other objects.

        The S3 objects that have a local file to verify are, without a sync result, those of a listing of the bucket that a sync downloads to a local file: folder markers,
        archived objects and keys that can not all be local files (see sync_to_directory()) are S3VerifyOutcome.skipped. Raises BucketNotFound if the bucket does not
        exist. With the result of a sync_to_directory() of the same directory and prefix, there is no listing, and the objects verified are those the sync downloaded or
        found up to date. Any other object of the sync result is S3VerifyOutcome.skipped.

        Objects are verified as many at a time as a sync downloads (see get_s3_download_transfer_config(), by default 10).

        :param dest_dir: the local directory
        :param prefix: only verify objects that have this prefix in their keys (omit for all objects). It is a string prefix, so it normally ends with "/".
        :param sync_result: the result of a sync_to_directory() of this directory and prefix, to verify what that sync says is local (omit to list the bucket)
        :param stop_event: set this event (e.g. from the callback or another thread) to request a stop: verifications that have started are completed, and the others are
          in the result as S3VerifyOutcome.not_attempted
        :param callback: called with every object when its outcome is known, from the thread that called this method
        :return: the outcome of every object of the listing or of the sync result
        """
        if sync_result is None:
            # everything a sync has (or would make) a local file for: what is not current is then found to differ
            sync_objects = plan_sync(self.list_objects(prefix), dest_dir, prefix, False, self.mtime_abs_tol)
            verified_outcomes = (S3SyncOutcome.would_download, S3SyncOutcome.up_to_date)
        else:
            sync_objects = sync_result.objects
            verified_outcomes = (S3SyncOutcome.downloaded, S3SyncOutcome.up_to_date)
        result = S3VerifyResult(plan_verify(sync_objects, verified_outcomes))
        to_verify = result.get_objects(S3VerifyOutcome.not_attempted)
        if callback is not None:
            for verify_object in result.get_objects(S3VerifyOutcome.skipped):
                callback(verify_object)
        if len(to_verify) == 0:
            return result

        log.info(f'S3 verify : "{dest_dir}" against {self.bucket_name}/{prefix} : verifying {len(to_verify)} of {len(result.objects)} objects')
        with ThreadPoolExecutor(self._get_download_worker_count()) as executor:
            futures = [executor.submit(self._verify_object, verify_object, stop_event) for verify_object in to_verify]
            for future in as_completed(futures):
                if callback is not None:
                    callback(future.result())
        result.stopped = result.get_count(S3VerifyOutcome.not_attempted) > 0
        return result
