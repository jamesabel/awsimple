"""
DynamoDB access
"""

import io
import pickle
import time
from collections import OrderedDict, defaultdict, namedtuple
import datetime
from pathlib import Path
import os
from os.path import getsize, getmtime
from typing import List, Tuple, Union, Any, Type, Dict, Callable, Generator
from pprint import pformat
from itertools import islice
import json
from enum import Enum
import decimal
from decimal import Decimal
from collections.abc import Iterable
from contextlib import contextmanager
from logging import getLogger


from botocore.exceptions import ClientError
from boto3.dynamodb.conditions import Key
from typeguard import typechecked
from dictim import dictim

from . import CacheAccess, __application_name__, AWSimpleException, atomic_write_path
from .exceptions import DynamoDBItemAlreadyExists

# don't require pillow, but convert images with it if it exists
pil_exists = False
try:
    from PIL import Image

    pil_exists = True
except ImportError:
    pass

# Handles Inexact error.
decimal_context = decimal.getcontext().copy()
decimal_context.prec = 38  # Numbers can have 38 digits precision
handle_inexact_error = True

# for scan to dict
DictKey = namedtuple("DictKey", ["partition", "sort"])  # only for Primary Key with both partition and sort keys

metadata_table_name = f"__{__application_name__}_metadata__"
dynamodb_name = "dynamodb"

log = getLogger(__application_name__)


class QuerySelection(Enum):
    """
    Which item a query for one item returns (see DynamoDBAccess.query_one()).
    """

    lowest = 0
    highest = 1


class KeyType(Enum):
    """
    The types of key in a DynamoDB key schema, with AWS's names for them.
    """

    partition = "HASH"
    sort = "RANGE"


aws_name_to_key_type = {k.value: k for k in KeyType}  # AWS's key type as a string (HASH, RANGE) to KeyType


def get_accommodated_clock_skew() -> float:
    """
    :return: the clock skew between systems that a cached table scan allows for, in seconds
    """
    return 100.0  # seconds


def convert_serializable_special_cases(o: Any) -> Union[str, int, float]:
    """
    Convert an object to a type that is fairly generally serializable (e.g. json serializable).
    This only handles the cases that need converting.  The json module handles all the rest.
    For JSON, with json.dump or json.dumps with argument default=convert_serializable.
    Example:
    json.dumps(my_animal, indent=4, default=convert_serializable)

    :param o: object to be converted to a type that is serializable
    :return: a serializable representation
    """

    if isinstance(o, Enum):
        serializable_representation = o.name
    elif isinstance(o, Decimal):
        # decimal.Decimal (e.g. in AWS DynamoDB), both integer and floating point

        try:
            is_int = o % 1 == 0  # doesn't work for numbers greater than decimal.MAX_EMAX
        except decimal.InvalidOperation:
            is_int = False  # numbers larger than decimal.MAX_EMAX will get a decimal.DivisionImpossible, so we'll just have to represent those as a float

        if is_int:
            # if representable with an integer, use an integer
            serializable_representation = int(o)
        else:
            # not representable with an integer so use a float
            serializable_representation = float(o)
    elif isinstance(o, bytes) or isinstance(o, bytearray) or isinstance(o, Path):
        serializable_representation = str(o)
    elif hasattr(o, "value"):
        # e.g. PIL images
        serializable_representation = str(o.value)
    else:
        raise NotImplementedError(f"can not serialize {o} since type={type(o)}")
    return serializable_representation


@typechecked()
def dynamodb_to_json(item: Any, indent: Union[int, str, None] = None) -> str:
    """
    Convert a DynamoDB item to JSON

    :param item: DynamoDB item
    :param indent: JSON indent
    :return: JSON encoded string
    """
    return json.dumps(item, default=convert_serializable_special_cases, sort_keys=True, indent=indent)


@typechecked()
def dynamodb_to_dict(item: Any) -> dict:
    """

    Convert a DynamoDB item to a serializable dict

    :param item: DynamoDB item
    :return: serializable dict
    """

    return json.loads(dynamodb_to_json(item))


def _mapping_to_dynamodb(input_value: Any, convert_images: bool, raise_exception: bool) -> dict:
    """
    Convert a mapping to a dict that DynamoDB takes, converting its keys and values (see dict_to_dynamodb()).
    """
    resp = dict(input_value) if type(input_value) is dictim else {}
    for k, v in input_value.items():
        if type(k) is int:
            k = str(k)  # allow int as key since it is unambiguous (e.g. bool and float are ambiguous)
        elif isinstance(k, Enum):
            k = dict_to_dynamodb(k, False, raise_exception)  # convert Enum, including StrEnum, etc. as keys
        resp[k] = dict_to_dynamodb(v, convert_images, raise_exception)
    return resp


def _number_to_dynamodb(input_value: Union[float, int]) -> decimal.Decimal:
    """
    Convert a number to the Decimal that boto3 uses for DynamoDB numbers.
    """
    # Handle the 'inexact error' via decimal_context.create_decimal
    # 'casting' to str may work as well, but decimal_context.create_decimal should be better at maintaining precision
    if handle_inexact_error:
        return decimal_context.create_decimal(input_value)
    return decimal.Decimal(input_value)


def _object_to_dynamodb(input_value: Any, convert_images: bool, raise_exception: bool) -> Any:
    """
    Convert a value that is not a container, string, number or other native DynamoDB type.
    """
    resp = None  # type: Any
    if isinstance(input_value, Enum):
        resp = input_value.name
    elif isinstance(input_value, bytes):
        resp = str(input_value)
    elif convert_images and pil_exists and isinstance(input_value, Image.Image):
        # save pillow (PIL) image as PNG binary
        image_byte_array = io.BytesIO()
        input_value.save(image_byte_array, format="PNG")
        resp = image_byte_array.getvalue()
    elif isinstance(input_value, datetime.datetime):
        resp = input_value.isoformat()
    elif isinstance(input_value, Path):
        resp = input_value.as_posix()
    elif raise_exception:
        raise NotImplementedError(type(input_value), input_value)
    return resp


@typechecked()
def dict_to_dynamodb(input_value: Any, convert_images: bool = True, raise_exception: bool = True) -> Any:
    """
    makes a dictionary follow boto3 item standards

    :param input_value: input dictionary
    :param convert_images: set to False to skip over images (they can be too large)
    :param raise_exception: set to False to not raise exceptions on issues

    :return: converted version of the original dictionary

    """
    resp = None  # type: Any
    if type(input_value) is dict or type(input_value) is OrderedDict or type(input_value) is defaultdict or type(input_value) is dictim:
        resp = _mapping_to_dynamodb(input_value, convert_images, raise_exception)
    elif type(input_value) is list or type(input_value) is tuple:
        # converts tuple to list
        resp = [dict_to_dynamodb(v, convert_images, raise_exception) for v in input_value]
    elif type(input_value) is str:
        # DynamoDB supports zero length strings for non-key attributes (since May 2020)
        resp = input_value
    elif type(input_value) is bool or input_value is None or type(input_value) is decimal.Decimal:
        resp = input_value  # native DynamoDB types
    elif type(input_value) is float or type(input_value) is int:
        resp = _number_to_dynamodb(input_value)
    else:
        resp = _object_to_dynamodb(input_value, convert_images, raise_exception)
    return resp


def _key_definition_and_schema(k: str, t: str, kt: str) -> tuple[dict, dict]:
    """
    :param k: key (attribute) name
    :param t: DynamoDB attribute type
    :param kt: DynamoDB key type
    :return: the attribute definition and the key schema element for a table key
    """
    assert t in ("S", "N", "B")  # DynamoDB key types (string, number, binary)
    assert kt in ("HASH", "RANGE")
    definition = {"AttributeName": k, "AttributeType": t}
    schema = {"AttributeName": k, "KeyType": kt}
    return definition, schema


def _type_to_attribute_type(t: type) -> str:
    """
    :param t: Python type of a table key
    :return: DynamoDB attribute type of that key
    """
    if t is str:
        ts = "S"
    elif t is int:
        ts = "N"
    elif t is bytes:
        ts = "B"  # binary
    elif t is bool:
        # DynamoDB "B" is *binary*, not boolean - booleans are not a valid DynamoDB key type
        raise ValueError("DynamoDB does not support boolean key attributes - key types are str ('S'), int ('N'), and bytes ('B' binary)")
    else:
        raise ValueError(t)
    return ts


class DBItemNotFound(AWSimpleException):
    """
    Raised when a DynamoDB item does not exist.
    """

    def __init__(self, key: Any) -> None:
        self.key = key
        self.message = "Item not found"
        super().__init__(self.message)

    def __str__(self) -> str:
        return f"{self.key=} {self.message}"


class DynamoDBTableNotFound(AWSimpleException):
    """
    DynamoDB Table Not Found exception (doesn't require access to a boto3 client instance).
    """

    def __init__(self, table_name: str) -> None:
        self.table_name = table_name
        self.message = f'Table "{self.table_name}" not found'
        super().__init__(self.message)


@typechecked()
def _is_valid_db_pickled_file(file_path: Path, cache_life: Union[float, int, None]) -> bool:
    """
    Determine if a cached table scan can be used.

    :param file_path: path to the cache file
    :param cache_life: how long a cache file is valid for in seconds (None for no limit)
    :return: True if the file exists, is not empty and is not older than the cache life
    """
    is_valid = file_path.exists() and getsize(str(file_path)) > 0
    if is_valid and cache_life is not None:
        is_valid = time.time() <= getmtime(str(file_path)) + cache_life
    return is_valid


class DynamoDBAccess(CacheAccess):
    """
    AWS DynamoDB access
    """

    @typechecked()
    def __init__(self, table_name: Union[str, None] = None, **kwargs: Any) -> None:
        """
        AWS DynamoDB access

        :param table_name: DynamoDB table name
        :param kwargs: kwargs
        """

        self.cache_hit = False
        self.secondary_index_postfix = "-index"

        # per-instance caches (do not use functools.lru_cache on methods - it holds a global reference to self, so instances are never garbage collected)
        self._primary_keys_cache = None  # type: Union[Dict[KeyType, str], None]
        self._secondary_indexes_cache = None  # type: Union[List[Dict[KeyType, str]], None]

        self.table_name = table_name  # can be None (the default) if we're only doing things that don't require a table name such as get_table_names()

        # avoid recursion
        if self.table_name is not None and self.table_name != metadata_table_name:
            self.metadata_table = _DynamoDBMetadataTable(dynamodb_name, self.table_name, **kwargs)
        else:
            self.metadata_table = None

        super().__init__(resource_name="dynamodb", **kwargs)

    def _get_table(self) -> Any:
        """
        :return: the boto3 Table of this instance's table
        """
        assert self.resource is not None
        return self.resource.Table(self.table_name)

    @contextmanager
    def _table_not_found(self) -> Generator[None, None, None]:
        """
        Raise DynamoDBTableNotFound when the table access in the block finds that the table does not exist.
        """
        try:
            yield
        except self.client.exceptions.ResourceNotFoundException as e:
            raise DynamoDBTableNotFound(str(self.table_name)) from e

    def _table_modified(self) -> None:
        """
        Record that the table was modified now (in the metadata table), which is what invalidates a cached table scan. Called after every write to the table.
        """
        if self.metadata_table is not None:
            self.metadata_table.update_table_mtime()

    def _get_item_key(self, partition_key: Union[str, None], partition_value: Union[str, int, None], sort_key: Union[str, None], sort_value: Union[str, int, None]) -> Dict[str, Any]:
        """
        Make the primary key of an item, as boto3 takes it.

        :param partition_key: partition key name (None to use the table's)
        :param partition_value: partition key value
        :param sort_key: sort key name (None to use the table's, if a sort value is given)
        :param sort_value: sort key value (None if the table has no sort key)
        :return: the key, as a dict of key names and values
        """
        if partition_key is None:
            partition_key = self.get_primary_partition_key()
        if sort_key is None and sort_value is not None:
            sort_key = self.get_primary_sort_key()
        key = {partition_key: partition_value}  # type: Dict[str, Any]
        if sort_key is not None:
            key[sort_key] = sort_value
        return key

    @typechecked()
    def get_table_names(self) -> List[str]:
        """
        get all DynamoDB tables

        :return: a list of DynamoDB table names
        """

        table_names = []
        more_to_evaluate = True
        last_evaluated_table_name = None
        while more_to_evaluate:
            if last_evaluated_table_name is None:
                response = self.client.list_tables()
            else:
                response = self.client.list_tables(ExclusiveStartTableName=last_evaluated_table_name)
            partial_table_names = response.get("TableNames")
            last_evaluated_table_name = response.get("LastEvaluatedTableName")
            if partial_table_names is not None and len(partial_table_names) > 0:
                table_names.extend(partial_table_names)
            if last_evaluated_table_name is None:
                more_to_evaluate = False
        table_names.sort()

        return table_names

    def rows_to_dict(self, rows: list, sort_key: Union[Callable, None] = None) -> dict:
        """
        Get table rows as a sorted dict. dict key is the DynamoDB primary key, either as a single value (if only Partition Key used) or a 2 element named tuple (if Partition and Sort key
        used). Input row ends up being sorted.

        :param rows: table rows (sorted after call)
        :param sort_key: function to use to get the sort key from the row or omit to sort based on DynamoDB Primary Key
        :return: dict of data with Primary Key used as key
        """

        # DynamoDB Primary Keys
        db_partition_key = self.get_primary_partition_key()
        db_sort_key = self.get_primary_sort_key()

        if sort_key is None:
            # if a sort key for the output isn't provided by the caller, use the DynamoDB Primary Key
            if db_sort_key is None:
                rows.sort(key=lambda x: x[db_partition_key])
            else:
                rows.sort(key=lambda x: (x[db_partition_key], x[db_sort_key]))
        else:
            rows.sort(key=sort_key)  # caller provided sort

        table_as_dict = {}
        if db_sort_key is None:
            for row in rows:
                table_as_dict[row[db_partition_key]] = row
        else:
            for row in rows:
                table_as_dict[DictKey(row[db_partition_key], row[db_sort_key])] = row

        return table_as_dict

    @typechecked()
    def scan_table(self) -> list:
        """
        returns entire lookup table

        :return: table contents
        """

        # todo: use boto3 paginator

        items = []
        table = self._get_table()

        # connection errors are deliberately not caught here - returning partial results as if they were the complete table would silently corrupt caller data (and caches)
        more_to_evaluate = True
        exclusive_start_key = None
        while more_to_evaluate:
            if exclusive_start_key is None:
                response = table.scan()
            else:
                response = table.scan(ExclusiveStartKey=exclusive_start_key)
            items.extend(response["Items"])
            if "LastEvaluatedKey" not in response:
                more_to_evaluate = False
            else:
                exclusive_start_key = response["LastEvaluatedKey"]

        log.info(f"read {len(items)} items from {self.table_name}")

        return items

    @typechecked()
    def scan_table_as_dict(self, sort_key: Union[Callable, None] = None) -> dict:
        """
        Scan table and return result as a dict with the key being the table's Primary Key.

        :param sort_key:
        :param sort_key: function to use to get the sort key from the row or omit to sort based on DynamoDB Primary Key
        :return: dict of data with Primary Key used as key
        """
        return self.rows_to_dict(self.scan_table(), sort_key)

    @typechecked()
    def get_cache_file_path(self) -> Path:
        """
        :return: path to the file a scan of this table is cached in
        """
        cache_file_path = Path(self.cache_dir, f"{self.table_name}.pickle")
        return cache_file_path

    def _write_scan_cache(self, cache_file_path: Path, table_data: list) -> None:
        """
        Write a table scan to its cache file. The write is atomic, so the cache file never has part of a pickle in it.

        :param cache_file_path: path of the cache file
        :param table_data: the table scan
        """
        try:
            with atomic_write_path(cache_file_path) as temp_path:
                with open(temp_path, "wb") as f:
                    pickle.dump(table_data, f)
                # stamp the cache file with the same clock used for the metadata table mtimes - on Windows the filesystem's own timestamp can lag
                # time.time() by a clock tick (~15 mS), which can make a just-written cache file appear older than the table's metadata mtime
                write_time = time.time()
                os.utime(temp_path, (write_time, write_time))
        except PermissionError as e:
            # e.g. on Windows, another process has the cache file open. The scan is still returned; the cache is not updated this time.
            log.info(f"{cache_file_path=} {e}")

    @typechecked()
    def scan_table_cached(self, invalidate_cache: bool = False) -> list:
        """

        Read data table(s) from AWS with caching.  This is meant for static or slowly changing tables.

        :param invalidate_cache: True to initially invalidate the cache (forcing a table scan)
        :return: a list with the (possibly cached) table data
        """

        self.cache_dir.mkdir(parents=True, exist_ok=True)
        cache_file_path = self.get_cache_file_path()
        log.debug(f"cache_file_path : {cache_file_path.resolve()}")

        if invalidate_cache:
            cache_file_path.unlink(missing_ok=True)  # invalidate by deleting the cache file

        table_data = None
        self.cache_hit = False
        now = time.time()
        try:
            cache_file_mtime = getmtime(str(cache_file_path))
            if now <= cache_file_mtime + self.cache_life:
                # cache file exists and is current, see if it has expired
                if self.metadata_table is None:
                    table_mtime_f = None
                else:
                    try:
                        table_mtime_f = self.metadata_table.get_table_mtime_f()
                    except DBItemNotFound:
                        table_mtime_f = None
                log.info(f"{self.table_name=},{cache_file_path=},{cache_file_mtime=},{table_mtime_f=}")
                # determine if table has been updated since local cache file was written
                # (assumes the clock of the system that wrote the table is in sync with the clock of this system within the clock skew)
                self.cache_hit = table_mtime_f is not None and table_mtime_f + get_accommodated_clock_skew() <= cache_file_mtime
                if self.cache_hit:
                    # only unpickle if we're actually going to use the cached data
                    with open(cache_file_path, "rb") as f:
                        log.info(f"{self.table_name=},{cache_file_path=}")
                        table_data = pickle.load(f)
                        log.debug(f"done reading {cache_file_path=}")
        except FileNotFoundError:
            self.cache_hit = False  # simple cache miss
        except (EOFError, OSError, pickle.PickleError) as e:
            log.info(f"{cache_file_path},{e}")
            cache_file_path.unlink(missing_ok=True)  # cache file is corrupted, so delete it
            self.cache_hit = False

        if not self.cache_hit:
            log.info(f"getting {self.table_name} from DB")
            try:
                table_data = self.scan_table()

                self._write_scan_cache(cache_file_path, table_data)  # update local data cache
            except (DynamoDBTableNotFound, self.client.exceptions.ResourceNotFoundException) as e:
                log.debug(f"{self.table_name=},{e}")
                table_data = []

        assert table_data is not None
        return table_data

    @typechecked()
    def get_item_count(self) -> int:
        """
        Get the number of items in the table.

        :return: number of items in the table
        """
        table = self._get_table()
        item_count = table.item_count
        log.debug(f"{self.table_name=} {item_count=}")
        return item_count

    @typechecked()
    def scan_table_cached_as_dict(self, invalidate_cache: bool = False, sort_key: Union[Callable, None] = None) -> dict:
        """
        Scan table and return result as a dict with the key being the table's Primary Key.

        :param invalidate_cache: True to initially invalidate the cache (forcing a table scan)
        :param sort_key: function to use to get the sort key from the row or omit to sort based on DynamoDB Primary Key
        :return: dict of data with Primary Key used as key
        """
        return self.rows_to_dict(self.scan_table_cached(invalidate_cache), sort_key)

    @typechecked()
    def create_table(
        self,
        partition_key: str,
        sort_key: Union[str, None] = None,
        secondary_index: Union[str, None] = None,
        partition_key_type: Union[Type[str], Type[int], Type[bytes]] = str,
        sort_key_type: Union[Type[str], Type[int], Type[bytes]] = str,
        secondary_key_type: Union[Type[str], Type[int], Type[bytes]] = str,
    ) -> bool:
        """
        Create a DynamoDB table.

        :param partition_key: DynamoDB partition key (AKA hash key)
        :param sort_key: DynamoDB sort key
        :param secondary_index: secondary index key
        :param partition_key_type: partition key type of str, int, bytes (str default)
        :param sort_key_type: sort key type of str, int, bytes (str default)
        :param secondary_key_type: secondary key type of str, int, bytes (str default)
        :return: True if table created
        """

        add_key = _key_definition_and_schema
        type_to_attribute_type = _type_to_attribute_type

        created = False
        if not self.table_exists():
            log.info(f'creating table "{self.table_name}"')

            client = self.client

            # https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/HowItWorks.CoreComponents.html#HowItWorks.CoreComponents.PrimaryKey

            partition_definition, partition_schema = add_key(partition_key, type_to_attribute_type(partition_key_type), "HASH")  # required
            attribute_definitions = [partition_definition]
            key_schema = [partition_schema]
            if sort_key is not None:
                sort_definition, sort_schema = add_key(sort_key, type_to_attribute_type(sort_key_type), "RANGE")  # optional
                attribute_definitions.append(sort_definition)
                key_schema.append(sort_schema)
            log.info(pformat(key_schema, indent=4))

            kwargs = {
                "AttributeDefinitions": attribute_definitions,
                "KeySchema": key_schema,
                "BillingMode": "PAY_PER_REQUEST",  # on-demand
                "TableName": self.table_name,
            }  # type: Dict[str, Any]

            # add a secondary index, if requested
            if secondary_index is not None:
                index_name = f"{secondary_index}{self.secondary_index_postfix}"
                # currently we only support a single index key (thus the HASH type)
                secondary_definition, secondary_schema = add_key(secondary_index, type_to_attribute_type(secondary_key_type), "HASH")
                # global secondary index does not require the secondary index to be of the same form as the primary
                kwargs["GlobalSecondaryIndexes"] = [{"IndexName": index_name, "KeySchema": [secondary_schema], "Projection": {"ProjectionType": "ALL"}}]
                kwargs["AttributeDefinitions"].append(secondary_definition)

            try:
                client.create_table(**kwargs)
                client.get_waiter("table_exists").wait(TableName=self.table_name)
                created = True
            except ClientError as e:
                log.warning(e)
        if self.metadata_table is not None:
            self.metadata_table.create_metadata_table()
            self.metadata_table.update_table_mtime()

        return created

    def _get_keys_from_schema(self, table_schema: List) -> Dict[KeyType, str]:
        """
        :param table_schema: an AWS key schema
        :return: the key names by key type
        """
        key_schema = {}
        for table_key_schema in table_schema:
            key_schema[aws_name_to_key_type[table_key_schema["KeyType"]]] = table_key_schema["AttributeName"]
        return key_schema

    def get_primary_keys_dict(self) -> Dict[KeyType, str]:
        """
        Get the table's primary keys (cached per instance). Raise TableNotFound if table does not exist.

        :return: a dict with the primary key partition key and (optionally) sort key
        """

        if self._primary_keys_cache is None:
            with self._table_not_found():
                key_schema = self._get_table().key_schema
            self._primary_keys_cache = self._get_keys_from_schema(key_schema)
        return self._primary_keys_cache

    def get_primary_partition_key(self) -> str:
        """
        :return: the name of the primary key's partition key
        """
        primary_keys = self.get_primary_keys_dict()
        return primary_keys[KeyType.partition]

    def get_primary_sort_key(self) -> Union[str, None]:
        """
        :return: the name of the primary key's sort key (None if it has none)
        """
        primary_keys = self.get_primary_keys_dict()
        return primary_keys.get(KeyType.sort)

    def get_secondary_indexes(self) -> List[Dict[KeyType, str]]:
        """
        Get the secondary indexes as a list of dicts with the key as the KeyType (cached per instance).

        :return: list of dicts with secondary keys
        """
        if self._secondary_indexes_cache is None:
            secondary_indexes = []
            assert self.resource is not None
            for table_secondary_index in self.resource.Table(self.table_name).global_secondary_indexes:
                secondary_indexes.append(self._get_keys_from_schema(table_secondary_index["KeySchema"]))
            self._secondary_indexes_cache = secondary_indexes
        return self._secondary_indexes_cache

    def _query(self, comp: str, *args: Any) -> List[dict]:
        """
        Query the table with key, value pairs. The first parameter pairs should be the primary key's key/value pairs.  Also supports secondary indexes.

        Examples:
            query(partition_key, partition_value)
            query(partition_key, partition_value, sort_key, sort_value)

        :param comp: compare string (e.g. "eq", "begins_with", etc.)
        :return: a (possibly empty) list of rows matching the query
        """

        primary_keys = self.get_primary_keys_dict()
        secondary_index_name = None

        key_condition_expression = None
        for key, value in zip(islice(args, 0, None, 2), islice(args, 1, None, 2)):
            if key_condition_expression is None:
                key_condition_expression = Key(args[0]).eq(args[1])  # partition key always uses equals (not other queries like "begins_with")
            else:
                key_condition_expression &= getattr(Key(key), comp)(value)
            if key not in primary_keys.values():
                secondary_index_name = f"{key}{self.secondary_index_postfix}"

        kwargs = {"KeyConditionExpression": key_condition_expression}  # type: Dict[str, Any]
        if secondary_index_name is not None:
            kwargs["IndexName"] = secondary_index_name

        table = self._get_table()

        results = []
        more_to_go = True
        last_evaluated_key = None  # pagination
        while more_to_go:
            if last_evaluated_key is not None:
                kwargs["ExclusiveStartKey"] = last_evaluated_key
            query_response = table.query(**kwargs)
            items = query_response.get("Items")
            if items is not None:
                results.extend(items)
            last_evaluated_key = query_response.get("LastEvaluatedKey")
            if last_evaluated_key is None:
                more_to_go = False

        return results

    def _args_kwargs(self, _args: Tuple[Any, ...], _kwargs: Dict[str, Any]) -> Tuple[Any, ...]:
        """
        convert args and kwargs to a list of args for use by query methods
        :param _args: *args
        :param _kwargs: **kwargs
        :return: args with kwargs added to the end as pairs
        """
        args = _args
        for k, v in _kwargs.items():
            args = args + (k,)
            args = args + (v,)
        return args

    def query(self, *args: Any, **kwargs: Any) -> List[dict]:
        """
        Query exact match using arg pairs or keyword args. Primary or secondary indexes allowed.

        :param args: key, value pairs or keyword args
        :return: a list of DB rows matching the query
        """
        args = self._args_kwargs(args, kwargs)
        return self._query("eq", *args)

    def query_begins_with(self, *args: Any, **kwargs: Any) -> List[dict]:
        """
        Query if begins with using arg pairs or keyword args. Primary or secondary indexes allowed.

        :param args: key, value pairs or keyword args
        :return: a list of DB rows matching the query
        """
        args = self._args_kwargs(args, kwargs)
        return self._query("begins_with", *args)

    @typechecked()
    def query_one(
        self, partition_key: Union[str, None] = None, partition_value: Any = None, direction: QuerySelection = QuerySelection.highest, secondary_index_name: Union[str, None] = None
    ) -> Union[dict, None]:
        """
        Query and return one or none items, optionally using the sort key to provide either the start or end of the ordered (sorted) set of items.

        This is particularly useful when the table uses a sort key that orders the items, and you want one value that is at one of the
        ends of that sort. For example, if the sort key is an epoch timestamp (number) and direction is QueryDirection.highest, the most recent item is returned.

        :param partition_key: partition key (optional - if not given AWSimple will use the primary partition key)
        :param partition_value: partition value to match (exactly)
        :param direction: the range extreme to retrieve (Range.lowest or Range.highest)
        :param secondary_index_name: secondary index (if not using primary index)
        :return: an item or None if not found
        """
        if partition_key is None:
            partition_key = self.get_primary_partition_key()
        table = self._get_table()
        element = None
        scan_index_forward = direction == QuerySelection.lowest  # scanning "backwards" and returning one entry gives us the entry with the greatest sort value
        key_condition_expression = Key(partition_key).eq(partition_value)
        if secondary_index_name is None:
            resp = table.query(KeyConditionExpression=key_condition_expression, ScanIndexForward=scan_index_forward, Limit=1)  # we're just getting one of the ends
        else:
            resp = table.query(IndexName=secondary_index_name, KeyConditionExpression=key_condition_expression, ScanIndexForward=scan_index_forward, Limit=1)
        if resp is not None:
            if (count := resp["Count"]) == 1:
                items = resp["Items"]
                if len(items) == 1:
                    element = resp["Items"][0]
                else:
                    log.error(f"{partition_key=} {partition_value=} {self.table_name=} {len(items)=} (1 expected)")
            elif count > 1:
                log.error(f"{partition_key=} {partition_value=} {self.table_name=} query returned {count=}")
            else:
                log.warning(f'{partition_key=} {partition_value=} not found in table "{self.table_name}"')
        return element

    @typechecked()
    def delete_table(self) -> bool:
        """
        Deletes the current table.
        (This is more like the SQL "DROP TABLE", *not* like a SQL "DELETE", which only deletes rows.  See DynamoDBAccess.delete_all_items() to delete all the items
        but leave the table itself.)

        :return: True if actually deleted, False if it didn't exist in the first place
        """
        timeout_count = 10
        done = False
        deleted_it = False
        while not done and timeout_count > 0:
            try:
                self.client.delete_table(TableName=self.table_name)
                self.client.get_waiter("table_not_exists").wait(TableName=self.table_name)
                deleted_it = True
                done = True
            except self.client.exceptions.ResourceInUseException:
                time.sleep(10)
            except self.client.exceptions.ResourceNotFoundException:
                done = True
            timeout_count -= 1
        return deleted_it

    @typechecked()
    def table_exists(self) -> bool:
        """
        Test if table exists

        :return: True if table exists
        """
        assert self.table_name is not None
        try:
            self.client.describe_table(TableName=self.table_name)
            table_exists = True
        except self.client.exceptions.ResourceNotFoundException:
            table_exists = False
        return table_exists

    @typechecked()
    def put_item(self, item: dict) -> None:
        """
        Put (write) a DynamoDB table dict item.

        :param item: item
        """
        with self._table_not_found():
            self._get_table().put_item(Item=item)
            self._table_modified()

    def put_item_if_not_exists(self, item: dict) -> None:
        """
        Put (write) a DynamoDB table dict item if it doesn't already exist.  If the item already exists, it is not modified and DynamoDBItemAlreadyExists is raised.

        :param item: item
        """
        assert self.resource is not None
        primary_partition_key = self.get_primary_partition_key()
        primary_sort_key = self.get_primary_sort_key()
        try:
            table = self.resource.Table(self.table_name)
            if primary_sort_key is None:
                table.put_item(Item=item, ConditionExpression="attribute_not_exists(#pk)", ExpressionAttributeNames={"#pk": primary_partition_key})
            else:
                table.put_item(
                    Item=item,
                    ConditionExpression="attribute_not_exists(#pk) AND attribute_not_exists(#sk)",
                    ExpressionAttributeNames={"#pk": primary_partition_key, "#sk": primary_sort_key},
                )
            self._table_modified()
            already_exists = False
        except self.client.exceptions.ResourceNotFoundException:
            raise DynamoDBTableNotFound(str(self.table_name))
        except self.client.exceptions.ConditionalCheckFailedException:
            already_exists = True
        if already_exists:
            primary_partition_value = str(item.get(primary_partition_key, ""))
            primary_sort_value = str(item.get(primary_sort_key, ""))
            raise DynamoDBItemAlreadyExists(str(self.table_name), primary_partition_value, primary_sort_value)

    # cant' do a @typechecked() since optional item requires a single type
    def get_item(
        self, partition_key: Union[str, None] = None, partition_value: Union[str, int, None] = None, sort_key: Union[str, None] = None, sort_value: Union[str, int, None] = None
    ) -> dict:
        """
        Get a DB item using the primary keys. Raise DBItemNotFound if item does not exist.

        :param partition_key: partition key (optional - if not given or None AWSimple will provide it)
        :param partition_value: partition value (str or int)
        :param sort_key: sort key (optional in case sort not used, but if sort used and not given or None AWSimple will provide it)
        :param sort_value: sort value (optional str or int)
        :return: item dict or raises DBItemNotFound if item does not exist
        """

        key = self._get_item_key(partition_key, partition_value, sort_key, sort_value)
        with self._table_not_found():
            response = self._get_table().get_item(Key=key)
        if (item := response.get("Item")) is None:
            raise DBItemNotFound(key)
        return item

    # cant' do a @typechecked() since optional item requires a single type
    def delete_item(
        self, partition_key: Union[str, None] = None, partition_value: Union[str, int, None] = None, sort_key: Union[str, None] = None, sort_value: Union[str, int, None] = None
    ) -> None:
        """
        Delete table item

        :param partition_key: item partition (aka hash) key
        :param partition_value: item partition (aka hash) value
        :param sort_key: item sort key (if exists)
        :param sort_value: item sort value (if sort key exists)
        """

        self._get_table().delete_item(Key=self._get_item_key(partition_key, partition_value, sort_key, sort_value))
        self._table_modified()

    # cant' do a @typechecked() since optional item requires a single type
    def upsert_item(
        self,
        partition_key: Union[str, None] = None,
        partition_value: Union[str, int, None] = None,
        sort_key: Union[str, None] = None,
        sort_value: Union[str, int, None] = None,
        item: Union[dict, None] = None,
    ) -> None:
        """
        Upsert (update or insert) table item

        :param partition_key: item partition (aka hash) key
        :param partition_value: item partition (aka hash) value
        :param sort_key: item sort key (if exists)
        :param sort_value: item sort value (if sort key exists)
        :param item: item data
        """

        key = self._get_item_key(partition_key, partition_value, sort_key, sort_value)

        if item is None:
            raise AWSimpleException(f"no item given ({item=})")

        if len(item) == 0:
            raise AWSimpleException(f"empty item ({item=})")

        # create the required boto3 strings and dicts for the update
        # (use expression attribute name placeholders so DynamoDB reserved words like "name" or "status" work, and separate clauses with commas)
        update_clauses = []
        expression_attribute_names = {}
        expression_attribute_values = {}
        for attribute_number, (k, v) in enumerate(item.items()):
            name_placeholder = f"#a{attribute_number}"
            value_placeholder = f":v{attribute_number}"
            expression_attribute_names[name_placeholder] = k
            expression_attribute_values[value_placeholder] = v
            update_clauses.append(f"{name_placeholder} = {value_placeholder}")
        update_expression = "SET " + ", ".join(update_clauses)

        self._get_table().update_item(Key=key, UpdateExpression=update_expression, ExpressionAttributeNames=expression_attribute_names, ExpressionAttributeValues=expression_attribute_values)
        self._table_modified()

    def delete_all_items(self) -> int:
        """
        Delete all the items in a table.

        Caution: since DynamoDB doesn't have a built-in mechanism to delete all items, items are deleted one at a time (we don't do a
        table delete/create since it's almost impossible to re-create all the indexes and potential references to other AWS resources).
        Therefore, executing this on large tables will take time and potentially cost money.  You may want to do a delete/create you can
        programmatically recreate the table and its references.

        (This is similar to a SQL "DELETE" with no WHERE clause.)

        :return: number of items deleted
        """
        table = self._get_table()
        hash_key = self.get_primary_partition_key()
        sort_key = self.get_primary_sort_key()
        count = 0
        for item in self.scan_table():
            key = {hash_key: item[hash_key]}
            if sort_key is not None:
                key[sort_key] = item[sort_key]
            table.delete_item(Key=key)
            count += 1
        self._table_modified()
        return count

    @typechecked()
    def dump_to_csv(self, file_path: Path) -> None:
        """
        Dump the table to a CSV file.

        :param file_path: output CSV file path
        """
        import csv

        original_rows = self.scan_table()
        if len(original_rows) == 0:
            log.warning(f"table {self.table_name} is empty, not writing {file_path}")
            return

        # get all field names with simple data types (no iterables)
        field_names_set = set()
        filtered_rows = []
        for original_row in original_rows:
            filtered_row = {}
            for key, value in original_row.items():
                # only include "simple" data types (i.e. no lists, sets, dicts, etc.)
                if not isinstance(value, Iterable) or isinstance(value, (str, bytes, bytearray)):
                    field_names_set.add(key)
                    filtered_row[key] = value
            if len(filtered_row) > 0:
                filtered_rows.append(filtered_row)
        field_names = sorted(field_names_set)
        primary_partition_key = self.get_primary_partition_key()
        primary_sort_key = self.get_primary_sort_key()
        filtered_rows.sort(key=lambda x: (x[primary_partition_key], x.get(primary_sort_key)))  # sort by primary partition key, then sort key if it exists

        file_path.parent.mkdir(parents=True, exist_ok=True)
        with open(file_path, "w", newline="") as csvfile:
            writer = csv.DictWriter(csvfile, fieldnames=field_names)
            writer.writeheader()
            for filtered_row in filtered_rows:
                writer.writerow(dynamodb_to_dict(filtered_row))

        log.info(f"wrote {len(filtered_rows)} rows to {file_path}")


class _DynamoDBMetadataTable(DynamoDBAccess):
    """
    Access metadata (e.g. most recent modification time) for DynamoDB tables.
    """

    @typechecked()
    def __init__(self, service: str, service_name: str, **kwargs: Any) -> None:
        """
        :param service: the service the metadata is for, e.g. "dynamodb" or "sqs"
        :param service_name: what the metadata is for, e.g. a table name or a queue name
        :param kwargs: kwargs for DynamoDBAccess
        """
        self.service = service  # DynamoDB, SNS, SQS, etc.
        self.service_name = service_name  # table name, queue name, topic name, etc.
        self.primary_partition_key = "service"  # e.g. "dynamodb", "sqs", "sns", etc.
        self.primary_sort_key = "name"  # e.g. table name
        self.mtime_f_string = "mtime_f"
        self.mtime_human_string = "mtime_human"
        super().__init__(metadata_table_name, **kwargs)

    def create_metadata_table(self) -> None:
        """
        Create the metadata table (if it does not exist).
        """
        self.create_table(partition_key=self.primary_partition_key, sort_key=self.primary_sort_key, partition_key_type=str, sort_key_type=str)

    def update_table_mtime(self) -> None:
        """
        Update a table's mtime in the metadata table.  Creates metadata table if it doesn't exist.
        """
        m_time = time.time()
        item = dict_to_dynamodb(
            {
                self.primary_partition_key: self.service,
                self.primary_sort_key: self.service_name,
                self.mtime_f_string: m_time,
                self.mtime_human_string: datetime.datetime.fromtimestamp(m_time).astimezone().isoformat(),
            }
        )
        try:
            self.put_item(item=item)
        except DynamoDBTableNotFound:
            self.create_metadata_table()
            self.put_item(item=item)

    @typechecked()
    def get_table_mtime_f(self) -> Union[float, None]:
        """
        Get a table's mtime from the metadata table.
        :return: table's mtime as a float or None if table hasn't been written to
        """
        item = self.get_item(self.primary_partition_key, self.service, self.primary_sort_key, self.service_name)
        if (mtime := item.get(self.mtime_f_string)) is None:
            mtime_f = None
        else:
            mtime_f = float(mtime)

        return mtime_f
