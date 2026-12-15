import argparse
import csv
import fcntl
import json
import time
from collections import Counter

import pyarrow as pa
from confluent_kafka import KafkaError, KafkaException, TopicPartition

from hw6.src.storage import NAMESPACE, Storage

from .common import ANSWERS, ANSWERS_TABLE, ARROW_FIELDS, RESULTS, RUNTIME, SINK_GROUP, consumer, decode, log, save


SCHEMA = pa.schema([pa.field(name, pa.int64() if name == "vacancy_id" else pa.string(), nullable=False)
                    for name in ARROW_FIELDS])
BATCH_SIZE = 10
FLUSH_SECONDS = 1.5


def write_batch(table, saved, records):
    additions = {}
    for _, payload in records:
        vacancy_id = payload["vacancy_id"]
        previous = additions.get(vacancy_id, saved.get(vacancy_id))
        if previous is None:
            additions[vacancy_id] = payload
        elif previous != payload:
            raise ValueError(f"Conflicting answers for {vacancy_id}; use a fresh table for a separate experiment")
    if additions:
        table.append(pa.Table.from_pylist(list(additions.values()), schema=SCHEMA))
        saved.update(additions)
    return len(additions)


def main():
    RUNTIME.mkdir(exist_ok=True, parents=True)
    with (RUNTIME / "sink.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        storage = Storage()
        table = storage.catalog.create_table_if_not_exists(
            (NAMESPACE, ANSWERS_TABLE), schema=SCHEMA,
            properties={"write.parquet.compression-codec": "zstd"},
        )
        existing = table.scan().to_arrow().to_pylist() if table.current_snapshot() else []
        saved = {row["vacancy_id"]: row for row in existing}
        if len(saved) != len(existing):
            raise ValueError("Answer table already contains duplicate vacancy IDs")
        client = consumer(SINK_GROUP)
        client.subscribe([ANSWERS])
        log("sink_ready", table=table.location(), existing=len(saved), group=SINK_GROUP)
        records = []
        last_received = time.monotonic()
        try:
            while True:
                message = client.poll(0.25)
                if message is not None:
                    records.append((message, decode(ANSWERS, message)))
                    last_received = time.monotonic()
                if not records or (len(records) < BATCH_SIZE and time.monotonic() - last_received < FLUSH_SECONDS):
                    continue
                count = write_batch(table, saved, records)
                last = records[-1][0]
                try:
                    offsets = client.commit(offsets=[TopicPartition(last.topic(), last.partition(), last.offset() + 1)],
                                            asynchronous=False)
                    for offset in offsets:
                        if offset.error:
                            raise KafkaException(offset.error)
                except KafkaException as error:
                    if error.args[0].code() not in {
                        KafkaError.UNKNOWN_MEMBER_ID, KafkaError.ILLEGAL_GENERATION, KafkaError.REBALANCE_IN_PROGRESS
                    }:
                        raise
                    log("sink_checkpoint_retry", inserted=count, total=len(saved), reason=str(error))
                    records.clear()
                    client.unsubscribe()
                    client.subscribe([ANSWERS])
                    continue
                log("iceberg_commit", received=len(records), inserted=count, duplicates_skipped=len(records) - count,
                    total=len(saved), next_offset=last.offset() + 1, snapshot_id=table.current_snapshot().snapshot_id)
                records.clear()
        finally:
            client.close()


def export():
    storage = Storage()
    table = storage.open_table(ANSWERS_TABLE)
    rows = table.scan().to_arrow().to_pylist()
    source = json.loads((RUNTIME / "batch.json").read_text())
    original_ids = [record["vacancy_id"] for record in source]
    counts = Counter(row["vacancy_id"] for row in rows)
    missing = sorted(set(original_ids) - counts.keys())
    extra = sorted(counts.keys() - set(original_ids))
    duplicates = sorted(key for key, count in counts.items() if count > 1)
    if missing or extra or duplicates or len(rows) != len(original_ids):
        raise ValueError(f"Iceberg reconciliation failed: {missing=}, {extra=}, {duplicates=}")
    ordered = {row["vacancy_id"]: row for row in rows}
    temporary = RESULTS / "answers.csv.tmp"
    with temporary.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=ARROW_FIELDS)
        writer.writeheader()
        writer.writerows(ordered[vacancy_id] for vacancy_id in original_ids)
    temporary.replace(RESULTS / "answers.csv")
    data = {"table": ".".join(table.name()), "location": table.location(), "metadata": table.metadata_location,
            "snapshot_id": table.current_snapshot().snapshot_id, "columns": list(ARROW_FIELDS),
            "sent": len(original_ids), "stored": len(rows), "unique_ids": len(counts),
            "missing": missing, "extra": extra, "duplicate_ids": duplicates,
            "grades": dict(Counter(row["grade"] for row in rows)),
            "work_formats": dict(Counter(row["work_format"] for row in rows)),
            "parquet_files": len(table.inspect.data_files()),
            "catalog": "hw6/catalog/hw6.sqlite"}
    save(RESULTS / "integrity.json", data)
    log("iceberg_readback", **data)
    return data


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Append committed answers to the HW6 Iceberg catalog before acknowledging Kafka.")
    parser.add_argument("--export", action="store_true")
    args = parser.parse_args()
    export() if args.export else main()
