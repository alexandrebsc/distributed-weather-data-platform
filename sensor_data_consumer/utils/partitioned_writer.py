"""Module PartitionedJsonlWriter."""

import logging
import threading
import time
import uuid
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from queue import Empty, Full, Queue

import orjson
import pyarrow as pa
import pyarrow.parquet as pq

from utils.schema import get_datetime_from_attributes, schema

log = logging.getLogger(__name__)


class OutputFileTypes(Enum):
    """Output file types for PartitionedWriter."""

    JSONL = "jsonl"
    PARQUET = "parquet"


@dataclass(slots=True, frozen=True)
class PartitionedWriterConfig:
    """Config for PartitionedWriter.

    Args:
        base_path: Root output directory.
        batch_size: Max events before flush.
        flush_interval: Max seconds between flushes.
        max_queue_size: Max queued events before backpressure.
        output_file_type: Output format (JSONL or PARQUET).

    """

    base_path: Path | str
    batch_size: int
    flush_interval: int
    max_queue_size: int = 1_000_000
    output_file_type: OutputFileTypes = OutputFileTypes.PARQUET


class PartitionedWriter:
    """Batch writer for partitioned event data.

    Ingests events via a thread-safe queue, groups them by date/hour,
    and writes them to disk in batches (JSONL or Parquet).

    Flush must be triggered manually (see `force_flush` / `should_flush`).
    """

    def __init__(self, config: PartitionedWriterConfig) -> None:
        """Initialize a PartitionedWriter."""
        self.base_path = Path(config.base_path)
        self.batch_size = config.batch_size
        self.flush_interval = config.flush_interval
        self.output_file_type = config.output_file_type

        self._parquet_schema = schema

        self.queue: Queue[tuple[bytes, dict]] = Queue(maxsize=config.max_queue_size)

        self.total_events_queued = 0
        self.buffers: dict[str, list[bytes]] = {}
        self.last_flush_time = time.time()
        self._flush_lock = threading.Lock()

    def add(self, event: bytes, attributes: dict) -> None:
        """Add to writer queue. If full forces flush."""
        while True:
            try:
                self.queue.put_nowait((event, attributes))
                break
            except Full:
                log.warning("Queue full, forcing flush.")
                self.force_flush()

    def force_flush(self) -> None:
        """Force writer flush."""
        log.debug("Force flush requested")
        self._flush()

    def should_flush(self) -> bool:
        """Return if the minimum conditions to flush are met."""
        self._drain_queue()

        return self.total_events_queued > 0 and (
            self.total_events_queued >= self.batch_size
            or time.time() - self.last_flush_time >= self.flush_interval
        )

    def _flush(self) -> None:
        with self._flush_lock:
            self._drain_queue()

            now = int(time.time())

            for partition, events in self.buffers.items():
                path = Path(partition)
                path.mkdir(parents=True, exist_ok=True)

                file_path = (
                    path
                    / f"batch_{now}_uuid_{uuid.uuid4()}.{self.output_file_type.value}"
                )
                self._write_file(events, file_path)

                log.info("Flushed %s messages to %s", len(events), file_path)

            self.buffers.clear()
            self.total_events_queued = 0
            self.last_flush_time = time.time()

    def _write_file(self, events: list[bytes], file_path: Path) -> None:
        if self.output_file_type == OutputFileTypes.JSONL:
            with file_path.open("wb") as f:
                f.writelines((e + b"\n") for e in events)

        elif self.output_file_type == OutputFileTypes.PARQUET:
            table = pa.Table.from_pylist(
                [orjson.loads(e) for e in events],
                schema=self._parquet_schema,
            )
            pq.write_table(table, file_path, compression="snappy")

    def _drain_queue(self) -> None:
        drained = 0

        while True:
            try:
                event, attributes = self.queue.get_nowait()
            except Empty:
                break

            partition = str(self._get_partition_path(attributes))
            self.buffers.setdefault(partition, []).append(event)
            drained += 1

        if drained:
            log.debug("Pulled %s messages from queue", drained)

        self.total_events_queued += drained

    def _get_partition_path(self, attributes: dict) -> Path:
        dt = get_datetime_from_attributes(attributes)
        return (
            self.base_path
            / f"year={dt:%Y}"
            / f"month={dt:%m}"
            / f"day={dt:%d}"
            / f"hour={dt:%H}"
        )


class PartitionedWriterAutoFlush(PartitionedWriter):
    """PartitionedWriter with background auto-flushing.

    Runs a worker thread that periodically drains the queue and flushes
    based on batch size or time interval.
    """

    def __init__(
        self,
        config: PartitionedWriterConfig,
        poke_interval_ms: int = 10000,
    ) -> None:
        """Initialize a PartitionedWriterAutoFlush.

        Args:
            config: PartitionedWriter configuration.
            poke_interval_ms: Interval in milliseconds for checking if should flush.

        """
        super().__init__(config)
        self._poke_interval_ms = poke_interval_ms
        self._stop_event = threading.Event()
        self._worker = threading.Thread(target=self._run, daemon=True)
        self._worker.start()

    def close(self) -> None:
        """Manage shutdown."""
        log.debug("Shutting down writer...")
        self._stop_event.set()
        self._worker.join()
        self._flush()

    def _run(self) -> None:
        while not self._stop_event.is_set():
            if self.should_flush():
                log.debug("Flush triggered")
                self._flush()

            time.sleep(self._poke_interval_ms / 1000)
