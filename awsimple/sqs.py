"""
SQS Access
"""

from dataclasses import dataclass
from typing import List, Any, Dict, Union
import time
import statistics
from datetime import timedelta
from pathlib import Path
import json
from logging import getLogger

from botocore.exceptions import ClientError, HTTPClientError
from typeguard import typechecked
import appdirs

from awsimple import AWSAccess, __application_name__, __author__, boto_error_to_string, atomic_write_path

log = getLogger(__application_name__)


@dataclass
class SQSMessage:
    """
    SQS Message
    """

    message: str  # payload
    _m: Any  # AWS message itself (from boto3)
    _q: Any  # SQSAccess instance

    def delete(self) -> None:
        """
        Delete this message from the queue (call this when the work for the message is done, unless the queue deletes messages immediately).
        """
        self._m.delete()  # boto3
        self._q._update_response_history(self.get_id())

    def get_id(self) -> str:
        """
        :return: the AWS message ID
        """
        return self._m.message_id

    def get_aws_message(self) -> Any:
        """
        :return: the native AWS message (from boto3)
        """
        return self._m


# AWS defaults
aws_sqs_long_poll_max_wait_time = 20  # seconds
aws_sqs_max_messages = 10


class SQSAccess(AWSAccess):
    """
    Access to one SQS (Simple Queue Service) queue: send and receive messages.

    A received message is either deleted immediately, or deleted by the user when the work for it is done. In the second case the visibility timeout (how long AWS waits
    before giving the message to another receiver) is, unless the user gives it, calculated from a history of how long the work for earlier messages took.
    """

    @typechecked()
    def __init__(
        self, queue_name: str, immediate_delete: bool = True, visibility_timeout: Union[int, None] = None, minimum_visibility_timeout: int = 0, auto_create: bool = False, **kwargs: Any
    ) -> None:
        """
        SQS access

        :param queue_name: queue name
        :param immediate_delete: True to immediately delete read message(s) upon receipt, False to require the user to call delete_message()
        :param visibility_timeout: visibility timeout (if explicitly given) - set to None to automatically attempt to determine the timeout
        :param minimum_visibility_timeout: visibility timeout will be at least this long (do not set if visibility_timeout set)
        :param auto_create: True to create the queue when it is first needed and does not exist
        :param kwargs: kwargs to send to base class
        """
        super().__init__(resource_name="sqs", **kwargs)
        self.queue_name = queue_name

        # visibility timeout
        self.immediate_delete = immediate_delete  # True to immediately delete messages
        self.user_provided_timeout = visibility_timeout  # the queue will re-try a message (make it re-visible) if not deleted within this time
        self.user_provided_minimum_timeout = minimum_visibility_timeout  # the timeout will be at least this long
        self.auto_create = auto_create  # automatically create the queue if it doesn't exist
        self.auto_timeout_multiplier = 10.0  # for automatic timeout calculations, multiply this times the median run time to get the timeout

        self.sqs_call_wait_time = 0  # short (0) or long poll (> 0, usually 20)
        self.queue = None  # since this requires a call to AWS, this will be set only when needed

        self.immediate_delete_timeout: int = 30  # seconds
        self.minimum_nominal_work_time = 1.0  # minimum work time in seconds so we don't timeout too quickly, e.g. in case the user doesn't actually do any work

        # receive/delete times for messages (auto_delete set to False)
        self.response_history: Dict[Any, Any] = {}

        # We write the history out as a file so don't make this too big. We take the median (for the nominal run time) so make this big enough to tolerate a fair number of outliers.
        self.max_history = 20

        self.was_created = False

    def _get_queue(self) -> Any:
        """
        Get the SQS queue instance. If the queue doesn't exist and auto_create is True, it will be created.

        :return: SQS queue instance
        """
        if self.queue is None:
            queue = None
            try_count = 0
            assert self.resource is not None
            while self.queue is None and try_count < 3:
                create_queue = False
                try:
                    queue = self.resource.get_queue_by_name(QueueName=self.queue_name)
                except self.client.exceptions.QueueDoesNotExist as e:
                    if self.auto_create:
                        create_queue = True
                    log.debug(f"{self.queue_name},{e=}")
                    queue = None
                except self.client.exceptions.ClientError as e:
                    error_code = e.response["Error"].get("Code")
                    if "NonExistentQueue" in error_code:
                        log.debug(f"{self.queue_name},{e=},{error_code=}")
                        queue = None
                    else:
                        # other errors (e.g. connection errors, etc.)
                        raise
                if create_queue and self.create_queue() is None:
                    time.sleep(60)  # if we just deleted the queue, we may have to wait 60 seconds before we can re-create it
                try_count += 1

            if queue is not None:
                # kludge so when moto mocking we return None if it can't get the queue
                queue_type = type(queue)
                queue_type_string = str(queue_type)
                if "dict" in queue_type_string:
                    log.warning(f"could not get Queue {self.queue_name}")
                else:
                    self.queue = queue

        return self.queue

    def _get_queue_or_warn(self) -> Any:
        """
        Get the SQS queue instance (see _get_queue()), with a warning in the log if it is not available.

        :return: SQS queue instance, or None if it is not available
        """
        if (queue := self._get_queue()) is None:
            log.warning(f"could not get queue {self.queue_name}")
        return queue

    @typechecked()
    def _get_response_history_file_path(self) -> Path:
        """
        get response history file path

        :return:
        """
        p = Path(appdirs.user_data_dir(__application_name__, __author__), "response", f"{self.queue_name}.json")
        log.debug(f'response history file path : "{p}"')
        return p

    @typechecked()
    def create_queue(self) -> str | None:
        """
        create SQS queue

        :return: queue URL or None if not successful
        """
        try:
            response = self.client.create_queue(QueueName=self.queue_name)
            url = response.get("QueueUrl")
            self.was_created = True
        except self.client.exceptions.QueueDeletedRecently as e:
            log.warning(f"{self.queue_name},{e}")  # can happen if a queue was recently deleted, and we try to re-create it too quickly
            url = None
        return url

    def delete_queue(self) -> None:
        """
        delete queue
        """
        if (queue := self._get_queue_or_warn()) is not None:
            queue.delete()

    @typechecked()
    def exists(self) -> bool:
        """
        test if SQS queue exists

        :return: True if exists
        """
        return self._get_queue() is not None

    def calculate_nominal_work_time(self) -> float:
        """
        Calculate how long the work for a message nominally takes: the median of the times in the response history (an hour if there are none yet).

        :return: nominal work time in seconds
        """
        response_times = []
        for begin, end in self.response_history.values():
            if end is not None:
                response_times.append(end - begin)
        if len(response_times) == 0:
            # no completed messages in the history yet, so be conservative
            nominal_work_time = timedelta(hours=1).total_seconds()
        else:
            nominal_work_time = max(statistics.median(response_times), self.minimum_nominal_work_time)  # tolerate in case the measured work is very short
        log.debug(f"{nominal_work_time=}")
        return nominal_work_time

    def calculate_visibility_timeout(self) -> int:
        """
        Determine the visibility timeout: what the user gave, a short time if messages are deleted immediately, otherwise a multiple of the nominal work time.
        Raises ValueError for parameters that do not make sense together.

        :return: visibility timeout in seconds
        """
        if self.user_provided_timeout is None:
            if self.immediate_delete:
                visibility_timeout = self.immediate_delete_timeout  # we immediately delete the message so this doesn't need to be very long
            else:
                visibility_timeout = max(self.user_provided_minimum_timeout, round(self.auto_timeout_multiplier * self.calculate_nominal_work_time()))
        else:
            if self.immediate_delete:
                # if we immediately delete the message it doesn't make sense for the user to try to specify the timeout
                raise ValueError(f"nonsensical values: {self.user_provided_timeout=} and {self.immediate_delete=}")
            elif self.user_provided_minimum_timeout > 0:
                raise ValueError(f"do not specify both timeout ({self.user_provided_timeout}) and minimum_timeout {self.user_provided_minimum_timeout}")
            else:
                visibility_timeout = self.user_provided_timeout  # timeout explicitly given by the user

        return visibility_timeout

    def _read_response_history(self) -> None:
        """
        Read in the response history (and initialize it if it doesn't exist).
        """
        try:
            with open(self._get_response_history_file_path()) as f:
                self.response_history = json.load(f)
        except FileNotFoundError:
            pass
        except IOError as e:
            log.warning(f'IOError : "{self._get_response_history_file_path()}" : {e}')
        except json.JSONDecodeError as e:
            log.warning(f'JSONDecodeError : "{self._get_response_history_file_path()}" : {e}')
        if len(self.response_history) == 0:
            now = time.time()
            # we have no history, so the initial nominal run time is a long time (a string sentinel key is used since this dict is JSON round-tripped and None would become "null")
            self.response_history["__initial__"] = (now, now + timedelta(hours=1).total_seconds())

    def _start_response_history(self, message_id: str) -> None:
        """
        Keep history of message processing times for user deletes, by AWS's message id.
        """
        self.response_history[message_id] = [time.time(), None]  # start (finish will be filled in upon delete)

        # if history is too large, delete the oldest
        while len(self.response_history) > self.max_history:
            oldest = None
            for handle, start_finish in self.response_history.items():
                if oldest is None or start_finish[0] < self.response_history[oldest][0]:
                    oldest = handle
            del self.response_history[oldest]

    def _receive_from_queue(self, max_number_of_messages: int, call_wait_time: int) -> Union[List[Any], None]:
        """
        Make one receive call to SQS.

        :return: the AWS messages received (which are deleted or added to the response history, as this queue is set up), or None if the queue is not available
        """
        if (queue := self._get_queue_or_warn()) is None:
            return None

        visibility_timeout = self.calculate_visibility_timeout()
        max_number_of_messages = min(max_number_of_messages, aws_sqs_max_messages)  # AWS limit
        return queue.receive_messages(MaxNumberOfMessages=max_number_of_messages, VisibilityTimeout=visibility_timeout, WaitTimeSeconds=call_wait_time)

    @typechecked()
    def _receive(self, max_number_of_messages_parameter: Union[int, None] = None) -> List[SQSMessage]:
        """
        Receive messages from the queue: one call that may be a long poll, then short polls until there are no more messages (or the maximum is reached).

        :param max_number_of_messages_parameter: maximum number of messages to receive (None for all available messages)
        :return: list of messages
        """
        if self.user_provided_timeout is None and not self.immediate_delete:
            self._read_response_history()

        # receive the message(s)
        messages = []  # type: List[Any]
        continue_to_receive = True
        call_wait_time = self.sqs_call_wait_time  # first time through may be long poll, but after that it's a short poll

        while continue_to_receive:
            aws_messages = None

            if max_number_of_messages_parameter is None:
                max_number_of_messages = aws_sqs_max_messages
            else:
                max_number_of_messages = max_number_of_messages_parameter - len(messages)  # how many left to do

            try:
                aws_messages = self._receive_from_queue(max_number_of_messages, call_wait_time)
                for m in aws_messages if aws_messages is not None else []:
                    if self.immediate_delete:
                        m.delete()
                    elif self.user_provided_timeout is None:
                        self._start_response_history(m.message_id)
                    messages.append(SQSMessage(m.body, m, self))

            except (ClientError, HTTPClientError) as e:
                # Usually we don't catch boto3 exceptions, but during a long poll a quick internet disruption can raise an exception that we'd like to avoid.
                log.debug(f"{self.queue_name=} {e}")
                self.most_recent_error = boto_error_to_string(e)

            call_wait_time = 0  # now, short polls

            if aws_messages is None or len(aws_messages) == 0 or (max_number_of_messages_parameter is not None and len(messages) >= max_number_of_messages_parameter):
                continue_to_receive = False

        return messages

    @typechecked()
    def receive_message(self) -> Union[SQSMessage, None]:
        """
        receive SQS message from this queue
        :return: one SQSMessage if one available, else None
        """

        messages = self._receive(1)
        message_count = len(messages)
        if message_count == 0:
            message = None
        elif message_count == 1:
            message = messages[0]
        else:
            raise RuntimeError(f"{message_count=}")
        return message

    @typechecked()
    def receive_messages(self, max_messages: Union[int, None] = None) -> List[SQSMessage]:
        """
        receive a (possibly empty) list of SQS messages from this queue

        :param max_messages: maximum number of messages to receive (None for all available messages)
        :return: list of messages
        """
        return self._receive(max_messages)

    def _update_response_history(self, message_id: str) -> None:
        """
        update response history

        :param message_id: message ID
        """
        # update response history
        if not self.immediate_delete and self.user_provided_timeout is None and message_id in self.response_history:
            self.response_history[message_id][1] = time.time()  # set finish time

            # save to file
            file_path = self._get_response_history_file_path()
            file_path.parent.mkdir(parents=True, exist_ok=True)
            try:
                with atomic_write_path(file_path) as temp_path:  # so that the history file never has part of the JSON in it
                    with open(temp_path, "w") as f:
                        json.dump(self.response_history, f, indent=4)
            except IOError as e:
                log.info(f'"{file_path}" : {e}')

    @typechecked()
    def send(self, message: str) -> None:
        """
        Send SQS message. If the queue doesn't exist, it will be created.

        :param message: message string
        """
        if (queue := self._get_queue()) is None:
            log.info(f"could not get queue {self.queue_name} - creating it")
            self.create_queue()
            # ensure the queue has indeed been created
            count = 0
            while not self.exists() and count < 100:
                time.sleep(3)
                count += 1
            if (queue := self._get_queue()) is None:
                log.error(f"could not create queue {self.queue_name}")
        if queue is not None:
            queue.send_message(MessageBody=message)

    @typechecked()
    def get_arn(self) -> str:
        """
        get SQS ARN

        :return: ARN string
        """
        queue = self._get_queue_or_warn()
        return "" if queue is None else queue.attributes["QueueArn"]

    @typechecked()
    def add_permission(self, source_arn: str) -> None:
        """
        allow source (e.g. SNS topic) to send to this SQS queue

        :param source_arn: source arn (e.g. SNS queue arn)

        """

        if (queue := self._get_queue_or_warn()) is None:
            return

        statement = {"Effect": "Allow", "Principal": "*", "Action": "SQS:SendMessage", "Resource": self.get_arn(), "Condition": {"StringEquals": {"aws:SourceArn": source_arn}}}

        # merge into any existing policy - replacing the whole policy would revoke permissions granted to other sources (e.g. other SNS topics)
        existing_policy_string = self.client.get_queue_attributes(QueueUrl=queue.url, AttributeNames=["Policy"]).get("Attributes", {}).get("Policy")
        if existing_policy_string is None:
            policy = {"Version": "2012-10-17", "Statement": [statement]}
        else:
            policy = json.loads(existing_policy_string)
            statements = policy.setdefault("Statement", [])
            if statement not in statements:
                statements.append(statement)

        policy_string = json.dumps(policy)
        log.info(f"{policy_string=}")
        self.client.set_queue_attributes(QueueUrl=queue.url, Attributes={"Policy": policy_string})

    def purge(self) -> None:
        """
        purge all messages in the queue
        """
        if (queue := self._get_queue_or_warn()) is not None:
            self.client.purge_queue(QueueUrl=queue.url)

    def messages_available(self) -> int:
        """
        return number of messages available
        :return: number of messages available
        """
        key = "ApproximateNumberOfMessages"
        if (queue := self._get_queue_or_warn()) is None:
            return 0
        response = self.client.get_queue_attributes(QueueUrl=queue.url, AttributeNames=[key])
        return int(response["Attributes"][key])


class SQSPollAccess(SQSAccess):
    """
    SQS Access with long polling.
    """

    def __init__(self, queue_name: str, **kwargs: Any) -> None:
        """
        :param queue_name: queue name
        :param kwargs: kwargs to send to SQSAccess
        """
        super().__init__(queue_name=queue_name, **kwargs)
        self.sqs_call_wait_time = aws_sqs_long_poll_max_wait_time


@typechecked()
def get_all_sqs_queues(prefix: str = "", **kwargs: Any) -> List[str]:
    """
    get all SQS queues


    :param prefix: prefix to filter queue names (empty string for all queues)
    :param kwargs: kwargs for AWSAccess (e.g. profile_name, region_name) so the listing uses the same credentials as the caller
    :return: list of queue names
    """
    queue_names = []

    sqs = AWSAccess("sqs", **kwargs)
    assert sqs.resource is not None
    for queue in list(sqs.resource.queues.all()):
        queue_name = queue.url.split("/")[-1]
        if queue_name.startswith(prefix):
            queue_names.append(queue_name)

    return queue_names
