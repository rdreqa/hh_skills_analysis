import argparse
import csv
import json
import statistics
import subprocess
import sys
import time
from datetime import datetime

from confluent_kafka import OFFSET_BEGINNING, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from hw6.src.storage import NAMESPACE, Storage

from .common import (
    ANSWERS, ANSWERS_TABLE, BROKER, DECISION_GROUP, HW, LOGS, RESULTS, ROOT, RUNTIME,
    SINK_GROUP, VACANCIES, consumer, decode, log, now, save, status,
)
from .model import MODEL
from .sink import export


OUTAGE = 120
CHECKPOINT = 75
COMPOSE = ["docker", "compose", "-f", str(HW / "compose.yaml"), "exec", "-T", "kafka"]


def rows(path):
    if not path.exists():
        return []
    records = path.read_text().splitlines()
    result = []
    for index, line in enumerate(records):
        if line.startswith("%") and "|rdkafka#" in line:
            continue
        try:
            result.append(json.loads(line))
        except json.JSONDecodeError:
            if index != len(records) - 1:
                raise
    return result


def cli(*command):
    return subprocess.run(COMPOSE + list(command), text=True, capture_output=True, check=True, timeout=30).stdout


def setup_topics(resume_published, expected):
    admin = AdminClient({"bootstrap.servers": BROKER})
    topics = admin.list_topics(timeout=10).topics
    missing = [NewTopic(topic, num_partitions=1, replication_factor=1)
               for topic in (VACANCIES, ANSWERS) if topic not in topics]
    if missing:
        for future in admin.create_topics(missing).values():
            future.result(timeout=15)
    for topic, group in [(VACANCIES, DECISION_GROUP), (ANSWERS, SINK_GROUP)]:
        meta = admin.list_topics(topic, timeout=10).topics[topic]
        checkpoint = status(group, topic)
        expected_end = expected if topic == VACANCIES and resume_published else 0
        if len(meta.partitions) != 1 or checkpoint["log_end_offset"] != expected_end or checkpoint["next_offset"]:
            raise ValueError(f"Unexpected starting state for {topic}: {checkpoint}")
    with (LOGS / "topics.log").open("w") as stream:
        for topic in (VACANCIES, ANSWERS):
            stream.write(cli("kafka-topics", "--bootstrap-server", "kafka:29092", "--describe", "--topic", topic))
    catalog = Storage().catalog
    name = (NAMESPACE, ANSWERS_TABLE)
    if catalog.table_exists(name) and catalog.load_table(name).current_snapshot():
        raise ValueError(f"{name} already contains results. Choose a new HW7_ANSWERS_TABLE for a new experiment.")


def start(module, path, *args):
    with path.open("w") as stream, path.with_suffix(".stderr.log").open("w") as errors:
        return subprocess.Popen([sys.executable, "-u", "-m", f"hw7.src.{module}", *args], cwd=ROOT,
                                stdout=stream, stderr=errors)


def ensure_running(process, log_path):
    if process.poll() is not None:
        raise RuntimeError(f"Service exited {process.returncode}; see {log_path}")


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=8)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)


def capture_lag(samples, label, with_cli=False, sink_log=None):
    item = {"at": now(), "phase": label, **status(DECISION_GROUP, VACANCIES)}
    sink_events = rows(sink_log or LOGS / "sink.jsonl")
    stored = [row.get("total", row.get("existing", 0)) for row in sink_events]
    item["iceberg_rows"] = stored[-1] if stored and label != "before_consumption" else 0
    item["remaining_to_iceberg"] = item["log_end_offset"] - item["iceberg_rows"]
    samples.append(item)
    save(RESULTS / "lag-samples.json", samples)
    if with_cli:
        command = ("kafka-consumer-groups", "--bootstrap-server", "kafka:29092", "--describe", "--group", DECISION_GROUP)
        result = subprocess.run(COMPOSE + list(command), capture_output=True, text=True, check=False, timeout=30)
        with (LOGS / "lag-cli.log").open("a") as stream:
            stream.write(f"\n{item['at']} {label}\n$ {' '.join(command)}\n{result.stdout}{result.stderr}")
        if (result.returncode or VACANCIES not in result.stdout) and label != "before_consumption":
            raise RuntimeError(f"Kafka CLI offset check failed for {label}")
    log("lag", **{key: item[key] for key in ("phase", "next_offset", "log_end_offset", "lag")})
    return item


def check_kafka_answers(expected):
    client = consumer(f"{SINK_GROUP}-verify")
    records = []
    try:
        client.assign([TopicPartition(ANSWERS, 0, OFFSET_BEGINNING)])
        deadline = time.monotonic() + 30
        while len(records) < expected:
            if time.monotonic() > deadline:
                raise TimeoutError("Kafka committed answer count differs from the Iceberg count")
            message = client.poll(0.5)
            if message is not None:
                records.append(decode(ANSWERS, message))
        extra = client.poll(1)
        if extra is not None:
            raise ValueError(f"Unexpected extra committed answer at {extra.offset()}")
    finally:
        client.close()
    with (RESULTS / "answers.csv").open(newline="", encoding="utf-8") as stream:
        exported = [{**row, "vacancy_id": int(row["vacancy_id"])} for row in csv.DictReader(stream)]
    if records != exported:
        raise ValueError("Committed Kafka answers differ from the Iceberg export")
    return len(records)


def elapsed(started, finished):
    return (datetime.fromisoformat(finished["at"]) - datetime.fromisoformat(started["at"])).total_seconds()


def run(mode, resume_published=False):
    batch = json.loads((RUNTIME / "batch.json").read_text())
    benchmark = json.loads((RESULTS / "long-summary.json").read_text())
    if benchmark["sample_size"] != 20 or benchmark["model"] != MODEL:
        raise ValueError("Run the 20-text comparison with the same model before starting the stream")
    LOGS.mkdir(exist_ok=True)
    setup_topics(resume_published, len(batch))
    (LOGS / "lag-cli.log").write_text("")
    samples = []
    processes = []
    sink_log, first_log, second_log = (LOGS / name for name in (
        "sink.jsonl", "decision-before.jsonl", "decision-after.jsonl"))
    try:
        producer_path = LOGS / "producer.jsonl"
        if not resume_published:
            producer = start("producer", producer_path)
            processes.append(producer)
            if producer.wait(timeout=90):
                raise RuntimeError(f"Producer failed; see {producer_path.with_suffix('.stderr.log')}")
        published = [row for row in rows(producer_path) if row["event"] == "published"]
        if [row["vacancy_id"] for row in published] != [row["vacancy_id"] for row in batch]:
            raise ValueError("Kafka did not acknowledge the entire batch in order")
        capture_lag(samples, "before_consumption", with_cli=True)
        sink = start("sink", sink_log)
        processes.append(sink)
        first = start("decision", first_log, "--mode", mode)
        processes.append(first)

        deadline = time.monotonic() + 1200
        next_sample = time.monotonic() + 5
        while True:
            ensure_running(first, first_log)
            ensure_running(sink, sink_log)
            inflight = [row for row in rows(first_log) if row["event"] == "inference_start"]
            if inflight and inflight[-1]["offset"] >= CHECKPOINT:
                at_kill = now()
                kill_clock = time.monotonic()
                first.kill()
                exit_code = first.wait(timeout=5)
                log("forced_stop", signal="SIGKILL", exit_code=exit_code,
                    pid=first.pid, seen_offset=inflight[-1]["offset"], vacancy_id=inflight[-1]["vacancy_id"])
                break
            if time.monotonic() >= deadline:
                raise TimeoutError("The first service did not reach the failure injection point")
            if time.monotonic() >= next_sample:
                capture_lag(samples, "running_before")
                next_sample = time.monotonic() + 5
            time.sleep(0.05)

        before = capture_lag(samples, "after_kill", with_cli=True)
        if not (CHECKPOINT <= before["next_offset"] < len(batch)) or exit_code != -9:
            raise ValueError(f"Decision was not interrupted halfway: {before}, exit {exit_code}")
        while (remaining := OUTAGE - (time.monotonic() - kill_clock)) > 0:
            ensure_running(sink, sink_log)
            time.sleep(min(5, remaining))
        end_pause = capture_lag(samples, "before_restart", with_cli=True)
        if end_pause["next_offset"] != before["next_offset"] or end_pause["lag"] != before["lag"]:
            raise ValueError("Source offsets changed during the forced outage")

        second = start("decision", second_log, "--mode", mode)
        processes.append(second)
        restart_clock = time.monotonic()
        restarted_at = now()
        log("decision_restarted", pid=second.pid, next_offset_expected=before["next_offset"],
            paused_seconds=round(restart_clock - kill_clock, 3))
        deadline = time.monotonic() + 1200
        next_sample = time.monotonic() + 5
        resumed = None
        while True:
            ensure_running(second, second_log)
            ensure_running(sink, sink_log)
            model_events = rows(second_log)
            if resumed is None:
                resumed = next((row for row in model_events if row["event"] == "inference_start"), None)
                if resumed is not None:
                    if resumed["offset"] != before["next_offset"]:
                        raise ValueError(f"Decision did not resume at the broker offset: {resumed}")
                    log("resume_verified", offset=resumed["offset"], vacancy_id=resumed["vacancy_id"])
            sink_events = rows(sink_log)
            committed = [row for row in sink_events if row["event"] == "iceberg_commit"]
            if committed and committed[-1]["total"] >= len(batch):
                break
            if time.monotonic() >= deadline:
                raise TimeoutError("The restarted service or sink did not finish")
            if time.monotonic() >= next_sample:
                capture_lag(samples, "running_after")
                next_sample = time.monotonic() + 5
            time.sleep(0.1)

        final = capture_lag(samples, "finished", with_cli=True)
        if final["lag"] != 0 or resumed is None:
            raise ValueError(f"Incomplete final state: {final}")
        first_rows, second_rows = rows(first_log), rows(second_log)
        answers = [row for row in first_rows + second_rows if row["event"] == "answer_committed"]
        if [row["offset"] for row in answers] != list(range(len(batch))):
            raise ValueError("Decision log offsets do not exactly cover the source batch")
        integrity = export()
        committed_count = check_kafka_answers(len(batch))
        first_start = next(row for row in first_rows if row["event"] == "inference_start")
        active = elapsed(first_start, {"at": at_kill}) + elapsed(resumed, answers[-1])
        wall = elapsed(first_start, committed[-1])
        stats = {"actual_model": MODEL, "mode": mode, "records": len(answers),
                 "first_pid": first.pid, "new_pid": second.pid, "kill_signal": "SIGKILL", "exit_code": exit_code,
                 "killed_at": at_kill, "restarted_at": restarted_at,
                 "pause_seconds": round(restart_clock - kill_clock, 3), "inflight_at_kill": inflight[-1],
                 "first_after_restart": resumed, "checkpoint_after_kill": before,
                 "checkpoint_before_restart": end_pause, "final": final,
                 "active_seconds": round(active, 3), "elapsed_seconds_to_iceberg": round(wall, 3),
                 "active_vacancies_per_min": round(60 * len(answers) / active, 2),
                 "end_to_end_per_min_including_pause": round(60 * len(answers) / wall, 2),
                 "average_model_seconds": round(statistics.mean(row["inference_seconds"] for row in answers), 4),
                 "kafka_committed_answers": committed_count, "iceberg_rows": integrity["stored"],
                 "sink_batches": len(committed)}
        save(RESULTS / "stream-summary.json", stats)
        log("experiment_passed", model=MODEL, mode=mode, **{key: stats[key] for key in (
            "records", "pause_seconds", "active_vacancies_per_min", "kafka_committed_answers", "iceberg_rows")})
    finally:
        for process in reversed(processes):
            stop(process)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run the streaming acceptance test, including a real two-minute Decision outage.")
    parser.add_argument("--mode", choices=("whole", "chunks"), required=True)
    parser.add_argument("--resume-published", action="store_true", help="Reuse a fully acknowledged batch before the first consumer started")
    args = parser.parse_args()
    run(args.mode, args.resume_published)
