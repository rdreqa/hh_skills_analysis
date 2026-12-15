import argparse
import csv
import json
import statistics
import time
from pathlib import Path

from .common import RESULTS, RUNTIME, log, save
from .model import CHUNK_CHARS, FORMATS, MODEL, OVERLAP_CHARS, choose_format, chunks, request
from .source import plain_text


def main(resume_log=None):
    dataset = json.loads((RUNTIME / "batch.json").read_text())
    texts = [(row, plain_text(row["description"])) for row in dataset]
    longest = sorted(texts, key=lambda pair: (len(pair[1]), pair[0]["vacancy_id"]), reverse=True)[:20]
    request("Проверка модели", "Полностью удалённая работа.", format_only=True)
    records = []
    if resume_log:
        for line in resume_log.read_text().splitlines():
            saved = json.loads(line)
            if saved["event"] == "long_description":
                del saved["at"], saved["event"]
                records.append(saved)
        if len(records) > len(longest) or any(
            record["vacancy_id"] != row["vacancy_id"] or record["characters"] != len(text)
            or record["chunks"] != len(chunks(text)) or record["first_strategy"] != ("whole" if i % 2 == 0 else "chunks")
            for i, (record, (row, text)) in enumerate(zip(records, longest))
        ):
            raise ValueError("The recovered experiment does not match the fixed benchmark sample")
        log("long_benchmark_resumed", completed=len(records), remaining=len(longest) - len(records))
    for index, (row, text) in enumerate(longest):
        if index < len(records):
            continue
        parts = chunks(text)
        measured = {}
        order = ["whole", "chunks"] if index % 2 == 0 else ["chunks", "whole"]
        for strategy in order:
            started = time.monotonic()
            segments = parts if strategy == "chunks" else [text]
            outputs = [request(row["name"], segment, format_only=True)["work_format"] for segment in segments]
            measured[strategy] = (FORMATS[choose_format(outputs)], time.monotonic() - started)
        record = {"vacancy_id": row["vacancy_id"], "characters": len(text), "chunks": len(parts),
                  "first_strategy": order[0], "whole_format": measured["whole"][0], "chunk_format": measured["chunks"][0],
                  "whole_seconds": round(measured["whole"][1], 4), "chunk_seconds": round(measured["chunks"][1], 4)}
        record["changed"] = record["whole_format"] != record["chunk_format"]
        records.append(record)
        log("long_description", **record)
    with (RESULTS / "long-descriptions.csv").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(records[0]))
        writer.writeheader()
        writer.writerows(records)
    whole = statistics.mean(row["whole_seconds"] for row in records)
    chunked = statistics.mean(row["chunk_seconds"] for row in records)
    summary = {"model": MODEL, "sample_size": len(records), "chunk_chars": CHUNK_CHARS,
               "overlap_chars": OVERLAP_CHARS, "changed": sum(row["changed"] for row in records),
               "whole_mean_seconds": whole, "chunk_mean_seconds": chunked, "latency_ratio": chunked / whole}
    save(RESULTS / "long-summary.json", summary)
    log("long_benchmark_complete", **summary)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Measure full-text and chunked work-format classification on the 20 longest inputs.")
    parser.add_argument("--resume-log", type=Path)
    main(parser.parse_args().resume_log)
