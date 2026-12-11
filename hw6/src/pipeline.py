"""Reproduce the RustFS Iceberg medallion and collect verification evidence."""

import argparse
import ast
import fcntl
import json
import os
import platform
import sqlite3
import sys
import zipfile
from collections import Counter
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyiceberg
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from . import comparison
from .storage import (
    CATALOG, COURSE_BUCKET, COURSE_KEY, HOME_DIR, HW3_BUCKET, HW3_KEY,
    OUT, RUNTIME, Storage, digest, jsonl_to_csv, source_arrow, write_json,
)
from .transforms import CHECK_DATE, SOURCE_FIELDS, devops, gold as comparison_gold, quality, statistics, typed

MOSCOW = ZoneInfo("Europe/Moscow")
TRANSFORM_VERSION = "2026-12-10-v1"
TABLES = ("bronze", "bronze_hw3", "silver", "gold")


def spark_session():
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    return (
        SparkSession.builder.appName("HW6 DevOps Iceberg")
        .master("local[4]")
        .config("spark.driver.memory", "2g")
        .config("spark.local.dir", str(RUNTIME / "spark"))
        .config("spark.sql.warehouse.dir", str(RUNTIME / "spark-warehouse"))
        .config("spark.sql.session.timeZone", "Europe/Moscow")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def checksum(path):
    with path.open("rb") as stream:
        return digest(stream)


def source_inputs(storage):
    course = storage.download(COURSE_BUCKET, COURSE_KEY)
    hw3 = storage.download(HW3_BUCKET, HW3_KEY)
    course_sha, hw3_sha = checksum(course), checksum(hw3)
    recorded = HOME_DIR.parent / "hw5" / "results" / "source-verification.json"
    if recorded.exists() and json.loads(recorded.read_text())["sha256"] != hw3_sha:
        raise ValueError("The HW3 object differs from the previously verified input")
    course_local = Path.home() / "Downloads" / COURSE_KEY
    local_match = checksum(course_local) == course_sha if course_local.exists() else None
    hw3_csv = jsonl_to_csv(hw3, RUNTIME / "vacancies-hw3.csv")
    course_arrow = source_arrow(course)
    hw3_arrow = source_arrow(hw3_csv)
    course_ids = set(course_arrow["Ids"].to_pylist())
    hw3_ids = {json.loads(value) for value in hw3_arrow["vacancy_id"].to_pylist()}
    role_labels = Counter(
        role for raw in course_arrow["Professional roles"].to_pylist() if raw for role in ast.literal_eval(raw)
    )
    course_dates = [value for value in course_arrow["Published at"].to_pylist() if value]
    with (storage.s3.get_object(Bucket=HW3_BUCKET, Key="hh.zip")["Body"]) as archive:
        archive_sha = digest(archive)
    archive_local = Path.home() / "Downloads" / "hh.zip"
    archive_evidence = None
    if archive_local.exists() and checksum(archive_local) == archive_sha:
        with zipfile.ZipFile(archive_local) as archive:
            members = [item for item in archive.namelist() if item.endswith(".json")]
            archive_ids = {Path(item).stem for item in members}
            archive_evidence = {"json_files": len(members), "id_overlap_hw3": len(archive_ids & hw3_ids)}

    data = {
        "course": {"uri": f"s3://{COURSE_BUCKET}/{COURSE_KEY}", "bytes": course.stat().st_size,
                   "sha256": course_sha, "local_download_matches": local_match, "rows": course_arrow.num_rows,
                   "columns": course_arrow.column_names, "unique_ids": len(course_ids),
                   "date_min": min(course_dates), "date_max": max(course_dates),
                   "devops_role_label": role_labels.get("DevOps-инженер", 0),
                   "title_mentions_devops": sum("devops" in title.lower() for title in course_arrow["Name"].to_pylist())},
        "hw3": {"uri": f"s3://{HW3_BUCKET}/{HW3_KEY}", "bytes": hw3.stat().st_size,
                "sha256": hw3_sha, "csv_sha256": checksum(hw3_csv), "csv_round_trip": True,
                "matches_hw5_verification": recorded.exists(), "rows": hw3_arrow.num_rows,
                "columns": hw3_arrow.column_names, "unique_ids": len(hw3_ids)},
        "archive": {"uri": f"s3://{HW3_BUCKET}/hh.zip", "sha256": archive_sha, "local_match": archive_evidence},
        "common_vacancy_ids": len(course_ids & hw3_ids),
        "previous_objects": {bucket: list(storage.objects(bucket)) for bucket in [COURSE_BUCKET, HW3_BUCKET]},
    }
    write_json("source.json", data)
    return data, course_arrow, hw3_arrow


def bronze(storage, name, arrow, provenance):
    if any(field.type != pa.string() for field in arrow.schema):
        raise ValueError("Bronze expects only string columns")
    table = storage.table_for(name, arrow.schema, provenance)
    if table.current_snapshot() is None:
        table.append(arrow)
    table = storage.open_table(name)
    stored = table.scan().to_arrow()
    expected = arrow.cast(stored.schema)
    if not expected.equals(stored, check_metadata=False):
        raise ValueError(f"{name}: stored records differ from the input CSV")
    sample_fields = ["Ids", "Name", "Salary", "From", "To", "Published at"] if name == "bronze" else [
        "vacancy_id", "name", "published_at", "key_skills", "professional_roles", "salary"
    ]
    write_json(f"{name}-source-check.json", {"csv_rows": arrow.num_rows, "iceberg_rows": stored.num_rows,
               "columns": arrow.column_names, "all_string": True, "all_cells_equal": True,
               "sample": stored.select(sample_fields).slice(0, 3).to_pylist()})
    print(f"{name}: {stored.num_rows:,} rows, {stored.num_columns} string columns; all CSV cells verified")
    return table


def silver(storage, spark, source_table, source_sha):
    string_frame = spark.createDataFrame(source_table.scan(selected_fields=SOURCE_FIELDS).to_arrow())
    before = string_frame.count()
    filtered = typed(devops(string_frame)).cache()
    after = filtered.count()
    cleaned, evidence = quality(filtered)
    comparison.export("data-quality.csv", evidence)
    final = cleaned.orderBy("vacancy_id").toArrow()
    table = storage.table_for("silver", final.schema, f"{source_sha}:{TRANSFORM_VERSION}", "published_at")
    if table.current_snapshot() is None:
        table.append(final)
    table = storage.open_table("silver")
    from_store = spark.createDataFrame(table.scan().to_arrow()).cache()
    if from_store.exceptAll(cleaned).limit(1).count() or cleaned.exceptAll(from_store).limit(1).count():
        raise ValueError("Silver Iceberg round trip differs from the Spark result")
    samples = from_store.select(
        "vacancy_id", "published_at", "skills", "salary_from", "salary_to",
        "salary_currency", "salary_gross", "salary_hw3", "salary_net"
    )
    counts = from_store.groupBy("salary_status").count().orderBy("salary_status")
    summary = {
        "source_count": before, "selected_count": after, "silver_count": from_store.count(),
        "check_date": CHECK_DATE, "counts_by_salary_status": {row[0]: row[1] for row in counts.collect()},
        "salary_before_after": from_store.agg(
            F.count("salary_hw3").alias("hw3"), F.count("salary_net").alias("net"),
            F.count_if(F.col("salary_hw3") != F.col("salary_net")).alias("repriced"),
            F.count_if(F.col("salary_hw3").isNotNull() & F.col("salary_net").isNull()).alias("newly_excluded"),
        ).first().asDict(),
        "publication_range": from_store.agg(F.min("published_at"), F.max("published_at")).first().asDict(),
        "spark_before": string_frame.schema.simpleString(), "spark_after": from_store.schema.simpleString(),
        "sample": [row.asDict() for row in samples.where("salary_net IS NOT NULL").orderBy("vacancy_id").take(5)],
    }
    write_json("silver-processing.json", summary)
    print(f"silver: {before:,} input → {after} role 160 → {summary['silver_count']} stored")
    print(f"silver: {summary['counts_by_salary_status']}; changed salary amounts: {summary['salary_before_after']['repriced']}")
    filtered.unpersist()
    return from_store


def gold(storage, spark, frame, source_sha):
    stats = statistics(frame).cache()
    edition30 = comparison.order(comparison_gold(stats, 30))
    gold_table = storage.table_for("gold", edition30.limit(0).toArrow().schema, f"{source_sha}:{TRANSFORM_VERSION}")
    snapshot30 = gold_table.snapshot_by_name("hw3")
    if snapshot30 is None:
        snapshot30 = gold_table.current_snapshot()
        if snapshot30 is None:
            gold_table.append(edition30.toArrow(), snapshot_properties={"hw6.min-salary-count": "30"})
            snapshot30 = gold_table.current_snapshot()
        if snapshot30.summary.get("hw6.min-salary-count") != "30":
            raise ValueError("Cannot tag Gold: its only available edition is not the threshold-30 calculation")
    stored30 = comparison.order(
        spark.createDataFrame(gold_table.scan(snapshot_id=snapshot30.snapshot_id).to_arrow())
    ).collect()
    if stored30 != edition30.collect():
        raise ValueError("The saved first snapshot differs from the current threshold-30 calculation")

    legacy = comparison.baseline(storage, stats, stored30)
    print(f"HW3 verified: {legacy['full_frequencies_match']}; published salary rows: {legacy['salary_analysis_matched']}")
    if gold_table.snapshot_by_name("hw3") is None:
        gold_table.manage_snapshots().create_tag(snapshot30.snapshot_id, "hw3").commit()
    gold_table.refresh()
    if gold_table.current_snapshot().snapshot_id == snapshot30.snapshot_id:
        # PyIceberg 0.10 stages a file deletion and an append in one catalog transaction.
        gold_table.overwrite(
            comparison.order(comparison_gold(stats, 10)).toArrow(),
            snapshot_properties={"hw6.min-salary-count": "10"},
        )
    gold_table = storage.open_table("gold")
    current = comparison.order(spark.createDataFrame(gold_table.scan().to_arrow())).collect()
    if current != comparison.order(comparison_gold(stats, 10)).collect():
        raise ValueError("The saved latest snapshot differs from the current threshold-10 calculation")
    stats.unpersist()
    return gold_table


def table_evidence(storage):
    evidence = {}
    snapshots_gold = []
    for name in TABLES:
        table = storage.open_table(name)
        schema = table.schema()
        columns = [{"name": field.name, "type": str(field.field_type)} for field in schema.fields]
        write_json(f"{name}-schema.json", schema.model_dump(by_alias=True))
        snapshots = []
        for snap in table.snapshots():
            manifests = [manifest.manifest_path for manifest in snap.manifests(table.io)]
            data_files = [task.file.file_path for task in table.scan(snapshot_id=snap.snapshot_id).plan_files()]
            snapshots.append({
                "id": snap.snapshot_id, "parent": snap.parent_snapshot_id,
                "committed_at": datetime.fromtimestamp(snap.timestamp_ms / 1000, MOSCOW).isoformat(),
                "operation": snap.summary.operation.value, "properties": snap.summary.additional_properties,
                "manifest_list": snap.manifest_list, "manifests": manifests, "parquet": data_files,
            })
        recent_scan = table.scan()
        evidence[name] = {
            "location": table.location(), "metadata": table.metadata_location,
            "table_uuid": str(table.metadata.table_uuid), "row_count": recent_scan.count(),
            "format_version": table.metadata.format_version,
            "data_formats": sorted({task.file.file_format.value for task in recent_scan.plan_files()}),
            "columns": columns, "partition_spec": table.spec().model_dump(by_alias=True),
            "snapshots": snapshots, "refs": table.inspect.refs().to_pylist(),
        }
        if name == "silver":
            parts = []
            for part in table.inspect.partitions().to_pylist():
                value = part["partition"]["published_month"]
                month = None if value is None else f"{1970 + value // 12:04d}-{value % 12 + 1:02d}"
                parts.append({"month": month, "raw_month": value, "files": part["file_count"],
                              "rows": part["record_count"], "spec_id": part["spec_id"]})
            parts.sort(key=lambda part: part["month"] or "")
            if sum(part["rows"] for part in parts) != evidence[name]["row_count"]:
                raise ValueError("Silver partition metadata row counts do not match Silver")
            write_json("silver-partitions.json", parts)
        if name == "gold":
            snapshots_gold = snapshots

    objects = list(storage.objects(storage.bucket, storage.prefix + "/"))
    object_keys = {item["key"] for item in objects}
    verified = {}
    for name, info in evidence.items():
        paths = {info["metadata"]}
        for snapshot in info["snapshots"]:
            paths.update([snapshot["manifest_list"], *snapshot["manifests"], *snapshot["parquet"]])
        for uri in paths:
            bucket, key = uri.removeprefix("s3://").split("/", 1)
            if bucket != storage.bucket or key not in object_keys:
                raise ValueError(f"Object missing from the RustFS warehouse: {uri}")
            storage.s3.head_object(Bucket=bucket, Key=key)
            if uri.endswith(".parquet"):
                with storage.s3.get_object(Bucket=bucket, Key=key, Range="bytes=0-3")["Body"] as body:
                    if body.read() != b"PAR1":
                        raise ValueError(f"Invalid Parquet header: {uri}")
        verified[name] = len(paths)

    write_json("tables.json", evidence)
    write_json("snapshot-history.json", {"history": snapshots_gold, "refs": evidence["gold"]["refs"]})
    write_json("rustfs-objects.json", {"endpoint": storage.endpoint, "bucket": storage.bucket,
               "warehouse": storage.warehouse, "verified_by_table": verified, "objects": objects})
    print(f"RustFS warehouse {storage.warehouse}; {len(objects)} listed objects, HEAD verified {verified}")
    return evidence


def environment(spark):
    jvm = spark.sparkContext._jvm
    write_json("environment.json", {"host": platform.platform(), "arch": platform.machine(),
               "python": platform.python_version(), "java": jvm.java.lang.System.getProperty("java.version"),
               "java_vendor": jvm.java.lang.System.getProperty("java.vendor"), "spark": spark.version,
               "spark_master": spark.sparkContext.master, "pyiceberg": pyiceberg.__version__,
               "pyarrow": pa.__version__, "sqlite": sqlite3.sqlite_version,
               "timezone": spark.conf.get("spark.sql.session.timeZone"), "spark_query": spark.range(5).count(),
               "experiment_at": datetime.now(MOSCOW).isoformat()})


def run(verify_only):
    for directory in (CATALOG.parent, OUT, RUNTIME):
        directory.mkdir(parents=True, exist_ok=True)
    storage = Storage()
    with (RUNTIME / "pipeline.lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with spark_session() as spark:
            environment(spark)
            if verify_only:
                table = storage.open_table("gold")
            else:
                storage.initialize()
                source, course, hw3 = source_inputs(storage)
                source_sha = source["hw3"]["sha256"]
                bronze(storage, "bronze", course, source["course"]["sha256"])
                del course
                previous = bronze(storage, "bronze_hw3", hw3, source_sha)
                del hw3
                silver_frame = silver(storage, spark, previous, source_sha)
                table = gold(storage, spark, silver_frame, source_sha)

            editions = comparison.editions(spark, table)
            evidence = table_evidence(storage)
            print(f"Gold read from RustFS: tag hw3={editions['tag']}; current={editions['current']}")
            print(f"Gold counts: {editions['by_size']}")
            with sqlite3.connect(CATALOG) as database:
                counts = database.execute("SELECT COUNT(*) FROM iceberg_tables WHERE catalog_name = 'hw6'").fetchone()[0]
                integrity = database.execute("PRAGMA integrity_check").fetchone()[0]
            if integrity != "ok" or counts != len(evidence):
                raise ValueError("SQLite catalog integrity/table count check failed")
            write_json("catalog-check.json", {"file": CATALOG.name, "registered_tables": counts, "integrity": integrity})
            print("SQLite integrity check: ok")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify-only", action="store_true", help="Read the existing snapshots and verify storage")
    args = parser.parse_args()
    run(args.verify_only)
