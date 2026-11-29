"""
SNS Access
"""

from typing import Union, Dict, Any

from typeguard import typechecked

from awsimple import AWSAccess, SQSAccess


class SNSAccess(AWSAccess):
    """
    Access to one SNS (Simple Notification Service) topic: create, subscribe to and publish to it.
    """

    @typechecked()
    def __init__(self, topic_name: str, auto_create: bool = False, **kwargs: Any) -> None:
        """
        SNS Access

        :param topic_name: SNS topic
        :param auto_create: True to create the topic when it is first needed and does not exist
        :param kwargs: kwargs
        """
        super().__init__(resource_name="sns", **kwargs)
        self.topic_name = topic_name
        self.auto_create = auto_create
        # per-instance cache (do not use functools.cache on methods - it holds a global reference to self, so instances are never garbage collected)
        self._topic = None  # type: Any

    def _find_topic(self) -> Any:
        """
        :return: this instance's SNS topic (a boto3 sns.Topic), or None if it does not exist
        """
        assert self.resource is not None
        for t in self.resource.topics.all():
            if t.arn.split(":")[-1] == self.topic_name:
                return t
        return None

    def get_topic(self) -> Any:
        """
        gets the associated SNS Topic instance (cached per instance)

        :return: sns.Topic instance
        """
        if self._topic is None:
            topic = self._find_topic()
            if self.auto_create and topic is None:
                self.create_topic()
                topic = self._find_topic()
            self._topic = topic
        return self._topic

    def get_arn(self) -> str:
        """
        get topic ARN from topic name

        :return: topic ARN
        """
        return self.get_topic().arn

    @typechecked()
    def create_topic(self) -> str:
        """
        create an SNS topic

        :return: the SNS topic's arn
        """
        response = self.client.create_topic(Name=self.topic_name, Attributes={"DisplayName": self.topic_name})
        # todo: see if there are any waiters for SNS topic creation
        # https://stackoverflow.com/questions/50818327/aws-sns-and-waiter-functions-for-boto3
        return response["TopicArn"]

    def delete_topic(self) -> None:
        """
        delete SNS topic

        """
        self.client.delete_topic(TopicArn=self.get_arn())

    @typechecked()
    def subscribe(self, subscriber: Union[str, SQSAccess]) -> str:
        """
        Subscribe to an SNS topic

        :param subscriber: an email address, or the SQSAccess of an SQS queue (which is given permission to receive from this topic)
        :return: subscription ARN
        """
        if isinstance(subscriber, str) and "@" in subscriber:
            # email
            endpoint = subscriber
            protocol = "email"
        elif isinstance(subscriber, SQSAccess):
            # 'hooks up' provided SQS queue to this SNS topic
            subscriber.add_permission(self.get_arn())
            endpoint = subscriber.get_arn()
            protocol = "sqs"
        else:
            raise ValueError(f"{subscriber=}")
        response = self.client.subscribe(TopicArn=self.get_arn(), Protocol=protocol, Endpoint=endpoint, ReturnSubscriptionArn=True)
        return response["SubscriptionArn"]

    @typechecked()
    def publish(self, message: str, subject: Union[str, None] = None, attributes: Union[dict, None] = None) -> str:
        """
        publish to an existing SNS topic

        :param message: message string
        :param subject: subject string
        :param attributes: message attributes (see AWS SNS documentation on SNS MessageAttributes)
        :return: message ID
        """
        topic = self.get_topic()
        kwargs: Dict[str, Union[str, dict]] = {"Message": message}
        if subject is not None:
            kwargs["Subject"] = subject
        if attributes is not None:
            kwargs["MessageAttributes"] = attributes
        response = topic.publish(**kwargs)
        return response["MessageId"]
