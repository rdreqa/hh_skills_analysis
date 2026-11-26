"""HW5 entry point. The original HW3 module is copied unchanged into the image."""
import argparse
import csv
import hashlib
import io
import json
import os
from pathlib import Path
import runpy
import time
from collections import Counter

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from botocore.response import StreamingBody
import mapreduce


def client():
    return boto3.client('s3', endpoint_url=os.environ['S3_ENDPOINT'],
                        region_name='us-east-1',
                        config=Config(s3={'addressing_style': 'path'}))


def put_json(s3, key, payload):
    s3.put_object(Bucket=os.environ['S3_BUCKET'], Key=key,
                  Body=json.dumps(payload, ensure_ascii=False).encode())


def get_json(s3, key):
    response = s3.get_object(Bucket=os.environ['S3_BUCKET'], Key=key)
    with response['Body'] as body:
        return json.load(body)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def encode(counters):
    return {str(n): [[list(k), v] for k, v in c.items()] for n, c in counters.items()}


def decode(payload):
    return {int(n): Counter({tuple(k): v for k, v in rows})
            for n, rows in payload.items()}


def csv_bytes(counter):
    output = io.StringIO(newline='')
    writer = csv.writer(output)
    writer.writerow(['skills', 'count'])
    writer.writerows((' + '.join(k), v) for k, v in counter.most_common())
    return output.getvalue().encode()


def calculate(stream):
    totals = {n: Counter() for n in (1, 2, 3)}
    devops = records = chunks = 0
    for chunk_id, chunk in enumerate(mapreduce.read_chunks(stream), 1):
        for attempt in range(1, mapreduce.MAX_RETRIES + 1):
            try:
                partial, count = mapreduce.mapper(chunk, chunk_id, attempt, False)
                break
            except Exception:
                if attempt == mapreduce.MAX_RETRIES:
                    raise
        chunks += 1
        records += len(chunk)
        devops += count
        for n in totals:
            totals[n].update(partial[n])
    return totals, devops, records, chunks


def worker():
    s3 = client()
    prefix = f"runs/{os.environ['RUN_ID']}"
    manifest = get_json(s3, f'{prefix}/manifest.json')
    index = int(os.environ['JOB_COMPLETION_INDEX'])
    part = manifest['parts'][index]
    # A start barrier proves overlap of real work without adding a processing delay.
    put_json(s3, f'{prefix}/ready/{index}.json', {'index': index, 'time': time.time()})
    deadline = time.monotonic() + 180
    while True:
        try:
            s3.head_object(Bucket=os.environ['S3_BUCKET'], Key=f'{prefix}/start')
            break
        except ClientError as exc:
            if exc.response['Error']['Code'] not in ('404', 'NoSuchKey'):
                raise
            if time.monotonic() > deadline:
                raise TimeoutError('Start barrier not released')
            time.sleep(.1)
    started = time.time()
    response = s3.get_object(Bucket=os.environ['S3_BUCKET'], Key=part['key'])
    with response['Body'] as body:
        data = body.read()
    if digest(data) != part['sha256']:
        raise ValueError('Shard digest mismatch')
    stream = StreamingBody(io.BytesIO(data), len(data))
    try:
        totals, devops, records, chunks = calculate(stream)
    finally:
        stream.close()
    if records != part['records']:
        raise ValueError('Shard row count mismatch')
    result = {'index': index, 'run_id': os.environ['RUN_ID'],
              'source_sha256': manifest['source_sha256'],
              'part_sha256': part['sha256'], 'records': records,
              'devops': devops, 'chunks': chunks, 'counters': encode(totals),
              'started': started, 'finished_compute': time.time()}
    # A retry replaces the same index; reduce reads each expected key exactly once.
    put_json(s3, f'{prefix}/partials/{index}.json', result)
    print(json.dumps({k: v for k, v in result.items() if k != 'counters'}), flush=True)


def aggregate():
    s3 = client()
    prefix = f"runs/{os.environ['RUN_ID']}"
    manifest = get_json(s3, f'{prefix}/manifest.json')
    totals = {n: Counter() for n in (1, 2, 3)}
    devops = records = 0
    intervals = []
    for index, part in enumerate(manifest['parts']):
        result = get_json(s3, f'{prefix}/partials/{index}.json')
        assert result['index'] == index
        assert result['run_id'] == os.environ['RUN_ID']
        assert result['source_sha256'] == manifest['source_sha256']
        assert result['part_sha256'] == part['sha256']
        assert result['records'] == part['records']
        records += result['records']
        devops += result['devops']
        intervals.append({k: result[k] for k in ('index', 'started', 'finished_compute', 'records')})
        for n, counter in decode(result['counters']).items():
            totals[n].update(counter)
    assert records == manifest['records']
    csv_hashes = {}
    for n, name in ((1, 'skills'), (2, 'pairs'), (3, 'triples')):
        data = csv_bytes(totals[n])
        csv_hashes[name] = digest(data)
        s3.put_object(Bucket=os.environ['S3_BUCKET'], Key=f'{prefix}/final/{name}.csv', Body=data)
    summary = {'records': records, 'devops': devops,
               'unique': {str(n): len(c) for n, c in totals.items()},
               'csv_sha256': csv_hashes, 'intervals': intervals,
               'source_sha256': manifest['source_sha256'],
               'overlap_seconds': min(p['finished_compute'] for p in intervals) - max(p['started'] for p in intervals),
               'map_wall_seconds': max(p['finished_compute'] for p in intervals) - min(p['started'] for p in intervals),
               'top10': [[' + '.join(k), v] for k, v in totals[2].most_common(10)]}
    put_json(s3, f'{prefix}/final/summary.json', summary)
    print(json.dumps(summary, ensure_ascii=False), flush=True)


def memory_stats():
    root = Path('/sys/fs/cgroup')
    result = {'method': 'cgroup v2, container including descendants', 'time': time.time()}
    for name in ('memory.peak', 'memory.current', 'memory.max', 'memory.events', 'memory.swap.max'):
        path = root / name
        if path.exists():
            result[name] = path.read_text().strip()
    print('CGROUP_METRICS ' + json.dumps(result), flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('mode', choices=['baseline', 'worker', 'aggregate', 'probe'])
    args = parser.parse_args()
    started = time.time()
    print(json.dumps({'event': 'start', 'mode': args.mode, 'time': started}), flush=True)
    if args.mode == 'baseline':
        runpy.run_path('/app/mapreduce.py', run_name='__main__')
    elif args.mode == 'worker':
        worker()
    elif args.mode == 'aggregate':
        aggregate()
    else:
        response = client().head_object(Bucket=os.environ['S3_BUCKET'], Key=os.environ['S3_OBJECT'])
        print(json.dumps({'endpoint': os.environ['S3_ENDPOINT'], 'bytes': response['ContentLength']}))
    print(json.dumps({'event': 'finished', 'mode': args.mode, 'elapsed_seconds': time.time() - started}), flush=True)
    memory_stats()


if __name__ == '__main__':
    main()
