"""Verify the stored Gold editions against each other and the HW3 exports."""

import csv
import io
from collections import Counter
from decimal import Decimal
from itertools import chain

from pyspark.sql import functions as F

from .storage import OUT, HW3_BUCKET, write_json


def order(frame):
    return frame.orderBy("stack_size", F.desc("vacancy_count"), F.array_join("stack", " + "))


def label(stack):
    return " + ".join(stack)


def export(name, rows):
    iterator = iter(rows)
    first = next(iterator, None)
    if first is None:
        raise ValueError(f"No data for {name}")
    with (OUT / name).open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(first))
        writer.writeheader()
        writer.writerows(chain([first], iterator))


def baseline(storage, stats, edition30):
    published = {}
    files = ("skills.csv", "pairs.csv", "triples.csv")
    for size, name in enumerate(files, 1):
        duckdb = storage.download(HW3_BUCKET, f"results/duckdb/{name}")
        duckdb_rows = {
            row["skills"]: int(row["count"])
            for row in csv.DictReader(io.StringIO(duckdb.read_text(encoding="utf-8")))
        }
        mr = storage.download(HW3_BUCKET, f"results/mapreduce/{name}")
        with mr.open(encoding="utf-8", newline="") as stream:
            published[size] = {row["skills"]: int(row["count"]) for row in csv.DictReader(stream)}
        if duckdb_rows != published[size]:
            raise ValueError(f"Different HW3 frequency exports: {name}")

    old_file = storage.download(HW3_BUCKET, "results/salary_analysis.csv")
    (OUT / "hw3-salary-original.csv").write_bytes(old_file.read_bytes())
    all_rows = order(stats).collect()
    groups = {size: [row for row in all_rows if row.stack_size == size] for size in published}
    old_by_stack = {tuple(row.stack): row for row in all_rows}
    edition = {tuple(row.stack): row for row in edition30}
    deltas = []
    with old_file.open(encoding="utf-8", newline="") as stream:
        original = {(int(row["size"]), row["skills"]): row for row in csv.DictReader(stream)}
    for row in all_rows:
        if row.stack_size == 1 or row.hw3_salary_count < 3:
            continue
        base = max(row.stack, key=lambda skill: (old_by_stack[(skill,)].hw3_salary_count, skill))
        base_row = old_by_stack[(base,)]
        deltas.append({
            "skills": label(row.stack), "size": row.stack_size, "count": row.hw3_salary_count,
            "base_skill": base, "base_count": base_row.hw3_salary_count,
            "base_median": round(base_row.hw3_median, 2), "combo_median": round(row.hw3_median, 2),
            "difference": round(row.hw3_median - base_row.hw3_median, 2),
        })
    reproduced = {(row["size"], row["skills"]): row for row in deltas}
    if set(original) != set(reproduced):
        raise ValueError("Reconstructed HW3 salary analysis has different stacks")
    for key, row in reproduced.items():
        for field, value in row.items():
            previous = original[key][field]
            if isinstance(value, str):
                matches = value == previous
            else:
                matches = Decimal(value) == Decimal(previous)
            if not matches:
                raise ValueError(f"HW3 salary analysis differs for {key}, field {field}")

    top = {}
    for size, rows in groups.items():
        frequencies = {label(row.stack): row.vacancy_count for row in rows}
        if frequencies != published[size] or any(
            edition[tuple(row.stack)].vacancy_count != row.vacancy_count for row in rows
        ):
            raise ValueError(f"Frequency mismatch for size {size}")
        old_ranks = {name: index for index, (name, _) in enumerate(
            sorted(published[size].items(), key=lambda item: (-item[1], item[0])), 1
        )}
        top[size] = [
            {"rank_hw3": old_ranks[label(row.stack)], "rank_hw6": rank, "stack": label(row.stack),
             "vacancies_hw3": published[size][label(row.stack)], "vacancies_hw6": row.vacancy_count,
             "salary_hw3": row.hw3_salary_count, "salary_hw6": edition[tuple(row.stack)].salary_count,
             "median_hw3_raw": row.hw3_median, "median_hw6_net_30": edition[tuple(row.stack)].median_net}
            for rank, row in enumerate(rows[:10], 1)
        ]
        export(f"top10-hw3-size-{size}.csv", top[size])

    export("salary-rule-impact.csv", (
        {"stack_size": row.stack_size, "stack": label(row.stack), "vacancies": row.vacancy_count,
         "salary_count_hw3": row.hw3_salary_count, "salary_count_net": row.salary_count,
         "median_hw3_raw": row.hw3_median, "median_net_without_threshold": row.net_exact}
        for row in all_rows
    ))
    summary = {
        "full_frequencies_match": {size: len(rows) for size, rows in groups.items()},
        "salary_analysis_matched": dict(Counter(size for size, _ in original)),
        "changed_unmasked_medians": dict(Counter(row.stack_size for row in all_rows if row.net_exact != row.hw3_median)),
        "top": top,
    }
    write_json("hw3-comparison.json", summary)
    return summary


def read_editions(spark, table):
    tag = table.snapshot_by_name("hw3")
    current = table.current_snapshot()
    if tag is None or current is None or tag.snapshot_id == current.snapshot_id:
        raise ValueError("Gold must contain distinct current and hw3 snapshots")
    if tag.summary.get("hw6.min-salary-count") != "30" or current.summary.get("hw6.min-salary-count") != "10":
        raise ValueError("Gold snapshot thresholds are incorrect")
    previous = order(spark.createDataFrame(table.scan(snapshot_id=tag.snapshot_id).to_arrow())).collect()
    latest = order(spark.createDataFrame(table.scan().to_arrow())).collect()
    return tag, current, previous, latest


def editions(spark, table):
    tag, current, previous, latest = read_editions(spark, table)
    if len(previous) != len(latest):
        raise ValueError("Edition row counts differ")
    totals = {}
    new = []
    for old, new_row in zip(previous, latest, strict=True):
        if old[:-1] != new_row[:-1]:
            raise ValueError(f"Stack composition, vacancy count or salary count changed: {new_row.stack}")
        if not 0 <= old.salary_count <= old.vacancy_count:
            raise ValueError(f"Invalid counts for {old.stack}")
        if (old.median_net is not None) != (old.salary_count >= 30):
            raise ValueError(f"Threshold 30 not respected for {old.stack}")
        if (new_row.median_net is not None) != (new_row.salary_count >= 10):
            raise ValueError(f"Threshold 10 not respected for {new_row.stack}")
        if old.median_net is not None and old.median_net != new_row.median_net:
            raise ValueError(f"Previously published median changed: {new_row.stack}")
        if old.median_net is None and new_row.median_net is not None:
            new.append(new_row)
        stats = totals.setdefault(old.stack_size, {"stacks": 0, "median_30": 0, "median_10": 0, "new": 0, "max_salary_count": 0})
        stats["stacks"] += 1
        stats["max_salary_count"] = max(stats["max_salary_count"], old.salary_count)
        stats["median_30"] += int(old.median_net is not None)
        stats["median_10"] += int(new_row.median_net is not None)
        stats["new"] += int(old.median_net is None and new_row.median_net is not None)

    for threshold, rows in [(30, previous), (10, latest)]:
        export(f"gold-{threshold}.csv", (row_dict(row) for row in rows))
    if new:
        export("new-medians.csv", (row_dict(row) for row in new))
    def ranking(row):
        return -row.median_net, -row.salary_count, label(row.stack)

    top_salary = {
        threshold: {size: [row_dict(row) for row in sorted(
            (row for row in rows if row.stack_size == size and row.median_net is not None),
            key=ranking,
        )[:10]] for size in totals}
        for threshold, rows in [(30, previous), (10, latest)]
    }
    outcome = {"tag": tag.snapshot_id, "current": current.snapshot_id, "rows": len(latest),
               "by_size": totals, "top_salary": top_salary, "frequency_ranking_unchanged": True,
               "examples": {size: [row_dict(row) for row in new if row.stack_size == size][:3] for size in totals}}
    write_json("snapshot-comparison.json", outcome)
    return outcome


def row_dict(row):
    return {**row.asDict(), "stack": label(row.stack)}
