"""SQLite catalog and the two read-only source buckets."""

import csv
import hashlib
import itertools
import json
import os
from pathlib import Path
from urllib.parse import urlparse

import boto3
import pyarrow as pa
from botocore.config import Config
from botocore.exceptions import ClientError
from dotenv import load_dotenv
from pyiceberg.catalog.sql import SqlCatalog


HOME_DIR = Path(__file__).resolve().parents[1]
OUT = HOME_DIR / "results"
RUNTIME = HOME_DIR / ".runtime"
CATALOG = HOME_DIR / "catalog" / "hw6.sqlite"
NAMESPACE = "hh"
COURSE_BUCKET = "homework-data"
COURSE_KEY = "IT_vacancies_full.csv"
HW3_BUCKET = "hh-lake"
HW3_KEY = "vacancies.jsonl"


def write_json(name, data):
    temporary = OUT / (name + ".tmp")
    temporary.write_text(json.dumps(data, ensure_ascii=False, indent=2, default=str) + "\n")
    temporary.replace(OUT / name)


def digest(stream):
    checksum = hashlib.sha256()
    for block in iter(lambda: stream.read(1024 * 1024), b""):
        checksum.update(block)
    return checksum.hexdigest()


class Storage:
    def __init__(self):
        load_dotenv(HOME_DIR / ".env")
        load_dotenv(HOME_DIR.parent / ".env")
        self.endpoint = os.environ.get("S3_ENDPOINT", "http://127.0.0.1:9000")
        self.warehouse = os.environ.get("HW6_WAREHOUSE", "s3://hh-hw6-iceberg/warehouse").rstrip("/")
        parsed = urlparse(self.warehouse)
        self.bucket = parsed.netloc
        self.prefix = parsed.path.strip("/")
        if parsed.scheme != "s3" or not self.bucket or not self.prefix:
            raise ValueError("HW6_WAREHOUSE must be s3://bucket/nonempty-prefix")
        if self.bucket in {COURSE_BUCKET, HW3_BUCKET}:
            raise ValueError("Use a separate HW6 warehouse bucket")
        access = os.environ["AWS_ACCESS_KEY_ID"]
        secret = os.environ["AWS_SECRET_ACCESS_KEY"]
        region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
        self.s3 = boto3.client(
            "s3", endpoint_url=self.endpoint, region_name=region,
            aws_access_key_id=access, aws_secret_access_key=secret,
            config=Config(s3={"addressing_style": "path"},
                          request_checksum_calculation="when_required",
                          response_checksum_validation="when_required"),
        )
        self.catalog = SqlCatalog(
            "hw6", uri=f"sqlite:///{CATALOG}", warehouse=self.warehouse,
            **{"s3.endpoint": self.endpoint, "s3.access-key-id": access,
               "s3.secret-access-key": secret, "s3.region": region,
               "s3.force-virtual-addressing": "false",
               "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO"},
        )

    def initialize(self):
        try:
            self.s3.head_bucket(Bucket=self.bucket)
        except ClientError as error:
            if error.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
                raise
            self.s3.create_bucket(Bucket=self.bucket)
        self.catalog.create_namespace_if_not_exists(NAMESPACE)

    def objects(self, bucket, prefix=""):
        for page in self.s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
            for item in page.get("Contents", []):
                yield {"key": item["Key"], "bytes": item["Size"]}

    def download(self, bucket, key):
        path = RUNTIME / key.rsplit("/", 1)[-1]
        temp = path.with_suffix(path.suffix + ".part")
        self.s3.download_file(bucket, key, str(temp))
        temp.replace(path)
        return path

    def open_table(self, name):
        return self.catalog.load_table((NAMESPACE, name))

    def table_for(self, name, arrow_schema, provenance, partition_column=None):
        identifier = (NAMESPACE, name)
        location = f"{self.warehouse}/{NAMESPACE}/{name}"
        if self.catalog.table_exists(identifier):
            table = self.catalog.load_table(identifier)
            if table.location() != location or table.properties.get("hw6.provenance") != provenance:
                raise ValueError(f"{name}: source, pipeline revision or warehouse changed. Use a new run namespace/catalog.")
            return table
        with self.catalog.create_table_transaction(
            identifier, schema=arrow_schema, location=location,
            properties={"hw6.provenance": provenance, "write.parquet.compression-codec": "zstd"},
        ) as transaction:
            if partition_column:
                from pyiceberg.transforms import MonthTransform

                transaction.update_spec().add_field(
                    partition_column, MonthTransform(), "published_month"
                ).commit()
        return self.catalog.load_table(identifier)


def source_arrow(path):
    """Preserve each CSV cell, including empty strings and embedded newlines."""
    csv.field_size_limit(2**30)
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream, strict=True)
        names = next(reader)
        schema = pa.schema([pa.field(name, pa.string()) for name in names])
        batches = []
        while rows := list(itertools.islice(reader, 1000)):
            if any(len(row) != len(names) for row in rows):
                raise ValueError(f"Inconsistent column count in {path.name}")
            columns = [pa.array(column, type=pa.string()) for column in zip(*rows, strict=True)]
            batches.append(pa.record_batch(columns, schema=schema))
    return pa.Table.from_batches(batches, schema=schema)


def jsonl_to_csv(source, destination):
    """Every present cell is a JSON literal. An empty CSV cell denotes an absent key."""
    with source.open(encoding="utf-8") as stream:
        names = list(dict.fromkeys(key for line in stream if line.strip() for key in json.loads(line)))
        stream.seek(0)
        with destination.open("w", encoding="utf-8", newline="") as csv_stream:
            writer = csv.DictWriter(csv_stream, fieldnames=names)
            writer.writeheader()
            for line in stream:
                if line.strip():
                    writer.writerow({key: json.dumps(value, ensure_ascii=False, separators=(",", ":"))
                                     for key, value in json.loads(line).items()})
    with source.open(encoding="utf-8") as original, destination.open(encoding="utf-8", newline="") as converted:
        csv.field_size_limit(2**30)
        for line, row in zip((line for line in original if line.strip()), csv.DictReader(converted), strict=True):
            decoded = {key: json.loads(value) for key, value in row.items() if value != ""}
            if decoded != json.loads(line):
                raise ValueError("The HW3 CSV round trip changed the original record")
    return destination
