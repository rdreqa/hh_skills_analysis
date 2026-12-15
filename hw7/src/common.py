import json
import os
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from confluent_kafka import Consumer, KafkaException, TopicPartition
from dotenv import load_dotenv
from jsonschema import Draft202012Validator

ROOT = Path(__file__).resolve().parents[2]
HW = ROOT / "hw7"
RUNTIME = HW / ".runtime"
RESULTS = HW / "results"
LOGS = HW / "logs"
load_dotenv(HW / ".env")
BROKER = os.getenv("HW7_KAFKA", "127.0.0.1:19092")
VACANCIES = "vacancies"
ANSWERS = "answers"
DECISION_GROUP = os.getenv("HW7_DECISION_GROUP", "hw7-decision")
SINK_GROUP = os.getenv("HW7_SINK_GROUP", "hw7-iceberg")
ANSWERS_TABLE = os.getenv("HW7_ANSWERS_TABLE", "hw7_answers")
ARROW_FIELDS = ("vacancy_id", "grade", "work_format", "model", "answered_at")
SAMPLE_SIZE = 150
CLOCK = ZoneInfo("Europe/Moscow")
SCHEMAS = {topic: Draft202012Validator(
    json.loads((HW / "schemas" / f"{topic}.json").read_text()),
    format_checker=Draft202012Validator.FORMAT_CHECKER,
) for topic in (VACANCIES, ANSWERS)}


def now():
    return datetime.now(CLOCK).isoformat(timespec="milliseconds")


def log(event, **fields):
    print(json.dumps({"at": now(), "event": event, **fields}, ensure_ascii=False), flush=True)


def save(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(data, ensure_ascii=False, indent=2, default=str) + "\n")
    temporary.replace(path)


def encode(topic, payload):
    SCHEMAS[topic].validate(payload)
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode()


def decode(topic, message):
    if message.error():
        raise KafkaException(message.error())
    payload = json.loads(message.value())
    SCHEMAS[topic].validate(payload)
    if message.key() != str(payload["vacancy_id"]).encode():
        raise ValueError(f"{topic}: Kafka key differs from vacancy_id at offset {message.offset()}")
    return payload


def consumer(group):
    return Consumer({"bootstrap.servers": BROKER, "group.id": group, "auto.offset.reset": "earliest",
                     "enable.auto.commit": False, "enable.auto.offset.store": False,
                     "isolation.level": "read_committed", "session.timeout.ms": 45000})


def status(group, topic):
    client = consumer(group)
    try:
        partition = TopicPartition(topic, 0)
        low, high = client.get_watermark_offsets(partition, timeout=10)
        committed = client.committed([partition], timeout=10)[0].offset
        next_offset = committed if committed >= 0 else low
        return {"group": group, "topic": topic, "partition": 0, "next_offset": next_offset,
                "log_end_offset": high, "lag": high - next_offset, "offset_committed": committed >= 0}
    finally:
        client.close()
