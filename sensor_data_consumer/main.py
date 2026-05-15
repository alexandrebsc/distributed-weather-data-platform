"""Script that consumes sensor data and dumps into raw data.

Note:
    SensorDataConsumer._pubsub_callback() acks the message immediately
    after enqueueing (before disk write).
    This improves throughput and avoids blocking Pub/Sub delivery,
    but introduces a small risk: if the process crashes before a flush,
    those messages will be lost.

"""  # noqa: INP001

# ruff: noqa: D101, D102, D107
import logging
import os
import signal
import threading
from concurrent.futures import TimeoutError as FuturesTimeoutError
from types import FrameType

from google.cloud import pubsub_v1
from utils.partitioned_writer import (
    OutputFileTypes,
    PartitionedWriterAutoFlush,
    PartitionedWriterConfig,
)

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
log = logging.getLogger(__name__)


class SensorDataConsumer:
    def __init__(
        self,
        project_id: str,
        subscription_id: str,
        writer_config: PartitionedWriterConfig,
        max_messages: int = 20_000,
    ) -> None:
        self.max_messages = max_messages

        self.log = log
        self.shutdown_event = threading.Event()

        self.subscriber = pubsub_v1.SubscriberClient()
        self.subscription_path = self.subscriber.subscription_path(
            project_id,
            subscription_id,
        )

        self.writer = PartitionedWriterAutoFlush(writer_config)
        self._setup_signal_handlers()
        self.log.info("Consumer initialized")

    def start(self) -> None:
        self.streaming_pull_future = self.subscriber.subscribe(
            self.subscription_path,
            callback=self._pubsub_callback,
            flow_control=pubsub_v1.types.FlowControl(max_messages=self.max_messages),
        )

        self.log.info("Listening on %s", self.subscription_path)

        try:
            while not self.shutdown_event.is_set():
                self.shutdown_event.wait(timeout=10)
                self.log.info(
                    "Consumer alive | queued=%s",
                    self.writer.total_events_queued,
                )

        finally:
            self._shutdown()

    def _pubsub_callback(self, message: pubsub_v1.subscriber.message.Message) -> None:
        if self.shutdown_event.is_set():
            message.nack()
            return

        try:
            self.writer.add(message.data, message.attributes)
            message.ack()

        except Exception:
            self.log.exception("Failed to process message")
            message.nack()

    def _setup_signal_handlers(self) -> None:
        def handle_shutdown(signum: int, _: FrameType) -> None:
            self.log.info("Received signal %s. Initiating shutdown...", signum)
            self.shutdown_event.set()

        signal.signal(signal.SIGTERM, handle_shutdown)
        signal.signal(signal.SIGINT, handle_shutdown)

    def _shutdown(self) -> None:
        self.log.info("Stopping subscriber...")
        self.streaming_pull_future.cancel()

        try:
            self.streaming_pull_future.result(timeout=30)
        except FuturesTimeoutError:
            self.log.warning("Subscriber shutdown timeout")
        except Exception:
            self.log.exception("Subscriber shutdown issue:")

        self.writer.close()
        self.subscriber.close()
        self.log.info("Shutdown complete")


if __name__ == "__main__":
    logging.basicConfig(level=logging.getLevelNamesMapping()[LOG_LEVEL])

    consumer = SensorDataConsumer(
        project_id=os.environ["PUBSUB_PROJECT_ID"],
        subscription_id=os.environ["SUBSCRIPTION_ID"],
        writer_config=PartitionedWriterConfig(
            base_path=os.environ["OUTPUT_PATH"],
            batch_size=int(os.environ["BATCH_SIZE"]),
            flush_interval=int(os.environ["FLUSH_INTERVAL_IN_SECONDS"]),
            output_file_type=OutputFileTypes.PARQUET,
        ),
    )

    consumer.start()
