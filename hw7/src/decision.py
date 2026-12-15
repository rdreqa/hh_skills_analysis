import argparse
import time

from confluent_kafka import Producer, TopicPartition

from .common import ANSWERS, BROKER, DECISION_GROUP, VACANCIES, consumer, decode, encode, log, now
from .model import FORMATS, MODEL, classify


def main(mode):
    source = consumer(DECISION_GROUP)
    output = Producer({"bootstrap.servers": BROKER, "transactional.id": f"{DECISION_GROUP}-answers",
                       "transaction.timeout.ms": 30000})
    output.init_transactions(60)
    source.subscribe([VACANCIES])
    log("decision_ready", mode=mode, model=MODEL, group=DECISION_GROUP)
    try:
        while True:
            message = source.poll(1)
            if message is None:
                continue
            vacancy = decode(VACANCIES, message)
            vacancy_id = vacancy["vacancy_id"]
            started = time.monotonic()
            log("inference_start", vacancy_id=vacancy_id, offset=message.offset(), partition=message.partition())
            decision = classify(vacancy, mode=mode)
            inference_seconds = time.monotonic() - started
            payload = {"vacancy_id": vacancy_id, "grade": decision["grade"],
                       "work_format": FORMATS[decision["work_format"]], "model": MODEL, "answered_at": now()}
            output.begin_transaction()
            try:
                output.produce(ANSWERS, key=str(vacancy_id), value=encode(ANSWERS, payload))
                output.send_offsets_to_transaction(
                    [TopicPartition(message.topic(), message.partition(), message.offset() + 1)],
                    source.consumer_group_metadata(), 20,
                )
                output.commit_transaction(25)
            except Exception:
                output.abort_transaction(20)
                raise
            log("answer_committed", vacancy_id=vacancy_id, offset=message.offset(),
                next_offset=message.offset() + 1, grade=payload["grade"], work_format=payload["work_format"],
                inference_seconds=round(inference_seconds, 4), total_seconds=round(time.monotonic() - started, 4))
    finally:
        source.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="The decision consumer publishes an answer and its source offset atomically.")
    parser.add_argument("--mode", choices=("whole", "chunks"), required=True)
    main(parser.parse_args().mode)
