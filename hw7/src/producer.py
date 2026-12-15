import json

from confluent_kafka import Producer

from .common import BROKER, RUNTIME, VACANCIES, encode, log, now


def main():
    batch = json.loads((RUNTIME / "batch.json").read_text())
    producer = Producer({"bootstrap.servers": BROKER, "enable.idempotence": True, "delivery.timeout.ms": 15000})
    for vacancy in batch:
        payload = {key: vacancy[key] for key in ("vacancy_id", "name", "description")}
        payload["sent_at"] = now()
        delivered = []

        def delivery(error, message):
            delivered.append((error, message))

        vacancy_id = payload["vacancy_id"]
        producer.produce(VACANCIES, key=str(vacancy_id), value=encode(VACANCIES, payload), on_delivery=delivery)
        if producer.flush(20) or len(delivered) != 1 or delivered[0][0]:
            raise RuntimeError(f"Kafka did not acknowledge vacancy {vacancy_id}: {delivered}")
        message = delivered[0][1]
        log("published", vacancy_id=vacancy_id, partition=message.partition(), offset=message.offset())
    log("producer_complete", records=len(batch))


if __name__ == "__main__":
    main()
