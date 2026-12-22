"""Summarize physical DLQ deliveries by source partition and event-time bucket."""

from base64 import b64decode
from collections import Counter
from datetime import datetime, timedelta
import json

from benchmarks.metrics import consumer
from benchmarks.model import Schedule
from benchmarks.topics import DLQ
from producer.kafka_read import records


def rejection_distribution(bootstrap: str, schedule: Schedule, dlq: dict, deadline: float) -> dict:
    by_partition: Counter = Counter()
    by_bucket: Counter = Counter()
    no_timestamp: Counter = Counter()
    client = consumer(bootstrap)
    try:
        for record in records(client, DLQ, dlq["offsets"]["start"], dlq["offsets"]["end"], deadline):
            envelope = json.loads(record.value())
            p, reason = envelope["partition"], envelope["reason"]
            by_partition[p, reason] += 1
            try:
                original = json.loads(b64decode(envelope["payload_base64"], validate=True))
                stamp = datetime.fromisoformat(original["event_time"])
                bucket = (stamp - schedule.start) // timedelta(seconds=10) * 10
            except (TypeError, ValueError, KeyError):
                no_timestamp[p, reason] += 1
                continue
            by_bucket[p, bucket, reason] += 1
    finally:
        client.close()
    return {"by_source_partition": [{"partition": p, "reason": reason, "records": count}
                                     for (p, reason), count in sorted(by_partition.items())],
            "by_source_event_time_bucket": [{"partition": p, "seconds_from_start": bucket, "reason": reason,
                                             "records": count} for (p, bucket, reason), count in sorted(by_bucket.items())],
            "unclassified_event_time": [{"partition": p, "reason": reason, "records": count}
                                        for (p, reason), count in sorted(no_timestamp.items())]}
