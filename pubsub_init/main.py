import contextlib  # noqa: D100, INP001
import os

from google.api_core import exceptions
from google.cloud import pubsub_v1


def main() -> None:
    """Create topic, subscription, dead letter topic, and DLT subscription."""
    project = os.environ["PUBSUB_PROJECT_ID"]

    publisher = pubsub_v1.PublisherClient()
    subscriber = pubsub_v1.SubscriberClient()

    topic = publisher.topic_path(project, os.environ["TOPIC_ID"])
    subscription = subscriber.subscription_path(project, os.environ["SUBSCRIPTION_ID"])

    dead_letter_topic = publisher.topic_path(
        project, os.environ["DEAD_LETTER_TOPIC_ID"]
    )
    dead_letter_subscription = subscriber.subscription_path(
        project,
        os.environ["DEAD_LETTER_SUBSCRIPTION_ID"],
    )

    with contextlib.suppress(exceptions.AlreadyExists):
        publisher.create_topic(request={"name": topic})

    with contextlib.suppress(exceptions.AlreadyExists):
        publisher.create_topic(request={"name": dead_letter_topic})

    with contextlib.suppress(exceptions.AlreadyExists):
        subscriber.create_subscription(
            request={
                "name": subscription,
                "topic": topic,
                "dead_letter_policy": {
                    "dead_letter_topic": dead_letter_topic,
                    "max_delivery_attempts": 5,
                },
            },
        )

    with contextlib.suppress(exceptions.AlreadyExists):
        subscriber.create_subscription(
            request={
                "name": dead_letter_subscription,
                "topic": dead_letter_topic,
            },
        )


if __name__ == "__main__":
    main()
