"""Local partitioned offset broker with deterministic SHA-256 key routing and consumer-group replay."""

from __future__ import annotations

import hashlib
import time
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class BrokerRecord:
    """Immutable broker log record with partition and monotonic offset metadata."""

    topic: str
    partition: int
    offset: int
    key: str
    value: dict[str, Any]
    published_at_ms: int
    sequence_id: int = 0


class LocalPartitionedBroker:
    """In-memory Kafka-style partitioned log: deterministic merchant-key routing, offset commit, and replay.

    Records must be PAN-free: `publish` refuses any event still carrying `card_pan`.
    """

    def __init__(self, partitions: int = 4) -> None:
        if partitions < 1:
            raise ValueError("partitions must be >= 1")
        self.partitions = partitions
        self._topics: dict[str, list[list[BrokerRecord]]] = {}
        self._committed_offsets: dict[tuple[str, str, int], int] = {}
        self._read_cursors: dict[tuple[str, str, int], int] = {}
        self._next_seq: int = 0

    def _ensure_topic(self, topic: str) -> list[list[BrokerRecord]]:
        if topic not in self._topics:
            self._topics[topic] = [[] for _ in range(self.partitions)]
        return self._topics[topic]

    def partition_for_key(self, key: str) -> int:
        """Route `key` deterministically via `sha256(key) % partitions`."""
        digest = hashlib.sha256(key.encode("utf-8")).hexdigest()
        return int(digest, 16) % self.partitions

    def publish(
        self,
        topic: str,
        event: Mapping[str, Any],
        key: str | None = None,
        timestamp_ms: int | None = None,
    ) -> BrokerRecord:
        """Append `event` to its deterministically routed partition and assign a monotonic offset.

        Routing key defaults to `merchant_id` (then `payment_id`); a card number is never a key. `timestamp_ms`
        lets callers stamp a simulated ingest clock for deterministic runs.
        """
        if "card_pan" in event:
            raise ValueError("Refusing to publish an event containing card_pan; tokenize at the ingress edge first")
        partitions = self._ensure_topic(topic)
        routing_key = key
        if routing_key is None:
            routing_key = str(event.get("merchant_id") or event.get("payment_id") or "default")

        part_id = self.partition_for_key(routing_key)
        part_log = partitions[part_id]
        offset = len(part_log)
        seq_id = self._next_seq
        self._next_seq += 1
        record = BrokerRecord(
            topic=topic,
            partition=part_id,
            offset=offset,
            key=routing_key,
            value=dict(event),
            published_at_ms=int(time.time() * 1000) if timestamp_ms is None else timestamp_ms,
            sequence_id=seq_id,
        )
        part_log.append(record)
        return record

    def publish_batch(self, topic: str, events: Iterable[Mapping[str, Any]]) -> list[BrokerRecord]:
        """Publish an ordered sequence of events and return their `BrokerRecord` envelopes."""
        return [self.publish(topic, ev) for ev in events]

    def records(self, topic: str) -> list[BrokerRecord]:
        """Return every record in `topic` in publish order (audit/scan helper)."""
        flat = [rec for part in self._ensure_topic(topic) for rec in part]
        return sorted(flat, key=lambda r: r.sequence_id)

    def position(self, topic: str, group_id: str) -> dict[int, int]:
        """Return the current read cursor per partition (what `commit` would persist)."""
        self._ensure_topic(topic)
        return {
            part_id: self._read_cursors.get(
                (topic, group_id, part_id), self._committed_offsets.get((topic, group_id, part_id), 0)
            )
            for part_id in range(self.partitions)
        }

    def poll(
        self,
        topic: str,
        group_id: str,
        max_records: int | None = None,
    ) -> list[BrokerRecord]:
        """Poll unread records across partitions using sequence-aligned head multiplexing."""
        partitions = self._ensure_topic(topic)
        fetched: list[BrokerRecord] = []
        limit = max_records if max_records is not None else sum(len(p) for p in partitions)
        if limit <= 0:
            return fetched

        while len(fetched) < limit:
            best_part: int | None = None
            best_seq: int | None = None
            best_cur: int = 0
            for part_id in range(self.partitions):
                cursor_key = (topic, group_id, part_id)
                cur = self._read_cursors.get(
                    cursor_key,
                    self._committed_offsets.get(cursor_key, 0),
                )
                if cur < len(partitions[part_id]):
                    candidate_seq = partitions[part_id][cur].sequence_id
                    if best_seq is None or candidate_seq < best_seq:
                        best_seq = candidate_seq
                        best_part = part_id
                        best_cur = cur

            if best_part is None:
                break

            fetched.append(partitions[best_part][best_cur])
            self._read_cursors[(topic, group_id, best_part)] = best_cur + 1
        return fetched

    def commit(
        self,
        topic: str,
        group_id: str,
        offsets: Mapping[int, int] | None = None,
    ) -> dict[int, int]:
        """Commit either explicit `{partition: next_offset}` or the current read cursor per partition."""
        self._ensure_topic(topic)
        committed: dict[int, int] = {}
        for part_id in range(self.partitions):
            cursor_key = (topic, group_id, part_id)
            if offsets is not None and part_id in offsets:
                next_offset = int(offsets[part_id])
                if next_offset < 0:
                    raise ValueError("Committed offset must be >= 0")
                self._committed_offsets[cursor_key] = next_offset
                self._read_cursors[cursor_key] = next_offset
            else:
                cur = self._read_cursors.get(
                    cursor_key,
                    self._committed_offsets.get(cursor_key, 0),
                )
                self._committed_offsets[cursor_key] = cur
            committed[part_id] = self._committed_offsets[cursor_key]
        return committed

    def reset_to_committed(self, topic: str, group_id: str) -> dict[int, int]:
        """Simulate consumer restart/crash recovery by rewinding cursors to last committed offsets."""
        self._ensure_topic(topic)
        rewound: dict[int, int] = {}
        for part_id in range(self.partitions):
            cursor_key = (topic, group_id, part_id)
            committed = self._committed_offsets.get(cursor_key, 0)
            self._read_cursors[cursor_key] = committed
            rewound[part_id] = committed
        return rewound

    def seek(self, topic: str, group_id: str, partition: int, offset: int) -> None:
        """Seek a consumer group's partition cursor to an explicit offset for deterministic replay."""
        partitions = self._ensure_topic(topic)
        if partition < 0 or partition >= self.partitions:
            raise ValueError(f"Invalid partition {partition}")
        if offset < 0 or offset > len(partitions[partition]):
            raise ValueError(f"Offset {offset} out of bounds for partition {partition}")
        cursor_key = (topic, group_id, partition)
        self._read_cursors[cursor_key] = offset

    def high_watermarks(self, topic: str) -> dict[int, int]:
        """Return the log-end offset (`len(partition)`) for each partition."""
        partitions = self._ensure_topic(topic)
        return {part_id: len(partitions[part_id]) for part_id in range(self.partitions)}

    def lag(self, topic: str, group_id: str) -> dict[int, int]:
        """Return uncommitted record lag per partition for `group_id`."""
        hwm = self.high_watermarks(topic)
        return {
            part_id: hwm[part_id] - self._committed_offsets.get((topic, group_id, part_id), 0)
            for part_id in range(self.partitions)
        }
