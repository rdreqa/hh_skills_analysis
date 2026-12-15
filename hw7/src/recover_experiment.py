import json
import statistics
import time

from .common import DECISION_GROUP, LOGS, RESULTS, RUNTIME, VACANCIES, log, now, save
from .experiment import capture_lag, check_kafka_answers, elapsed, ensure_running, rows, start, stop
from .model import MODEL
from .sink import export


def events(path, name):
    return [row for row in rows(path) if row["event"] == name]


def main():
    batch = json.loads((RUNTIME / "batch.json").read_text())
    benchmark = json.loads((RESULTS / "format-assessment.json").read_text())
    samples = json.loads((RESULTS / "lag-samples.json").read_text())
    original_log = (LOGS / "experiment.jsonl").read_text()
    original_events = [json.loads(line) for line in original_log.splitlines() if line.startswith("{")]
    forced = next(row for row in original_events if row["event"] == "forced_stop")
    restart = next(row for row in original_events if row["event"] == "decision_restarted")
    before = next(sample for sample in samples if sample["phase"] == "after_kill")
    end_pause = next(sample for sample in samples if sample["phase"] == "before_restart")
    first = LOGS / "decision-before.jsonl"
    initial_resume = LOGS / "decision-after.jsonl"
    resumed = events(initial_resume, "inference_start")[0]
    if forced["exit_code"] != -9 or restart["paused_seconds"] < 120 or resumed["offset"] != before["next_offset"]:
        raise ValueError("The completed restart test must be present in the logs before infrastructure recovery")
    if end_pause["next_offset"] != before["next_offset"]:
        raise ValueError("Source offsets advanced during the planned outage")

    def results(paths):
        return [event for path in paths for event in events(path, "answer_committed")]

    earlier_models = [first, initial_resume, *sorted(LOGS.glob("decision-recovery-*.jsonl"))]
    previous_commits = results(earlier_models)
    if [row["offset"] for row in previous_commits] != list(range(len(previous_commits))):
        raise ValueError("Previous model logs do not form a continuous set of confirmed offsets")
    attempt = len(earlier_models) - 1
    model_log = LOGS / f"decision-recovery-{attempt:02}.jsonl"
    sink_log = LOGS / f"sink-recovery-{attempt:02}.jsonl"
    old_sinks = [LOGS / "sink.jsonl", *sorted(LOGS.glob("sink-recovery-*.jsonl"))]
    checkpoint = capture_lag(samples, "infrastructure_recovery", with_cli=True, sink_log=old_sinks[-1])
    if checkpoint["next_offset"] != len(previous_commits) or checkpoint["log_end_offset"] != len(batch):
        raise ValueError(f"Broker offset differs from the saved model log: {checkpoint}")
    log("infrastructure_recovery", attempt=attempt, broker_offset=checkpoint["next_offset"],
        paused_after_answer=previous_commits[-1]["at"], next_process_at=now())
    sink = start("sink", sink_log)
    decision = start("decision", model_log, "--mode", benchmark["chosen_mode"])
    try:
        log("recovery_processes", sink_pid=sink.pid, decision_pid=decision.pid)
        next_sample = time.monotonic() + 5
        deadline = time.monotonic() + 1200
        while time.monotonic() < deadline:
            ensure_running(sink, sink_log)
            ensure_running(decision, model_log)
            committed = events(sink_log, "iceberg_commit")
            if committed and committed[-1]["total"] >= len(batch):
                break
            if time.monotonic() >= next_sample:
                capture_lag(samples, "running_after", sink_log=sink_log)
                next_sample = time.monotonic() + 5
            time.sleep(0.1)
        else:
            raise TimeoutError("The recovered stream did not finish")
        final = capture_lag(samples, "finished", with_cli=True, sink_log=sink_log)
        first_recovery = events(model_log, "inference_start")[0]
        if first_recovery["offset"] != checkpoint["next_offset"] or final["lag"] != 0:
            raise ValueError("Recovered process did not finish at the expected offsets")

        all_models = earlier_models + [model_log]
        answers = results(all_models)
        if [row["offset"] for row in answers] != list(range(len(batch))):
            raise ValueError("Decision offsets across restarts do not exactly cover the source batch")
        integrity = export()
        committed_count = check_kafka_answers(len(batch))

        first_start = events(first, "inference_start")[0]
        active = elapsed(first_start, forced)
        gaps = []
        last_commit = events(first, "answer_committed")[-1]
        for path in all_models[1:]:
            starts, commits = events(path, "inference_start"), events(path, "answer_committed")
            if starts and commits:
                gaps.append({"previous_commit": last_commit["at"], "first_inference": starts[0]["at"],
                             "resumed_offset": starts[0]["offset"], "seconds": round(elapsed(last_commit, starts[0]), 3)})
                active += elapsed(starts[0], commits[-1])
                last_commit = commits[-1]
        wall = elapsed(first_start, committed[-1])
        stats = {"actual_model": MODEL, "mode": benchmark["chosen_mode"], "records": len(answers),
                 "first_pid": forced["pid"], "new_pid": restart["pid"], "kill_signal": forced["signal"],
                 "exit_code": forced["exit_code"], "killed_at": forced["at"], "restarted_at": restart["at"],
                 "pause_seconds": restart["paused_seconds"], "inflight_at_kill": events(first, "inference_start")[-1],
                 "first_after_restart": resumed, "checkpoint_after_kill": before,
                 "checkpoint_before_restart": end_pause, "final": final,
                 "infrastructure_recoveries": gaps[1:],
                 "active_seconds": round(active, 3), "elapsed_seconds_to_iceberg": round(wall, 3),
                 "active_vacancies_per_min": round(60 * len(answers) / active, 2),
                 "end_to_end_per_min_including_pause": round(60 * len(answers) / wall, 2),
                 "average_model_seconds": round(statistics.mean(row["inference_seconds"] for row in answers), 4),
                 "kafka_committed_answers": committed_count, "iceberg_rows": integrity["stored"],
                 "sink_batches": sum(len(events(path, "iceberg_commit")) for path in old_sinks + [sink_log])}
        save(RESULTS / "stream-summary.json", stats)
        log("experiment_passed", model=MODEL, **{key: stats[key] for key in (
            "records", "pause_seconds", "active_vacancies_per_min", "kafka_committed_answers", "iceberg_rows")})
    finally:
        stop(decision)
        stop(sink)


if __name__ == "__main__":
    main()
