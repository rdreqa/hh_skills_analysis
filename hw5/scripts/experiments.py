#!/usr/bin/env python3
"""Real experiments; only the hh-hw5 cluster and hw5-* namespaces are modified."""
import argparse
import base64
import csv
import hashlib
import io
import json
import math
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'hw5/src'))
import boto3
from botocore.config import Config
from dotenv import dotenv_values
from runner import calculate, csv_bytes, digest
from botocore.response import StreamingBody

KUBE = ['kubectl', '--kubeconfig', str(ROOT / '.state/hw5/kubeconfig'), '--context', 'kind-hh-hw5']
IMAGE = 'hh-skills-hw5:v2'
OUT = None


def redact(text):
    values = list(dotenv_values(ROOT / '.env').items())
    credential_file = ROOT / '.state/hw5/credentials.json'
    if credential_file.exists():
        values.extend(json.loads(credential_file.read_text()).items())
    for key, value in values:
        if value and len(value) >= 8 and ('ACCESS_KEY' in key or 'SECRET' in key):
            text = text.replace(value, '[REDACTED]')
            text = text.replace(base64.b64encode(value.encode()).decode(), '[REDACTED]')
    return text


def write(name, value):
    path = OUT / name
    path.parent.mkdir(parents=True, exist_ok=True)
    if isinstance(value, bytes):
        path.write_bytes(value)
    else:
        path.write_text(redact(value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, indent=2)))


def cmd(args, check=True, stdin=None):
    result = subprocess.run(args, input=stdin, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, cwd=ROOT)
    with (OUT / 'commands.log').open('a') as log:
        # Secret values are passed only via stdin; stdin is never logged.
        log.write(redact(f'\n$ {" ".join(args)}\n{result.stdout}\n[exit {result.returncode}]\n'))
    if check and result.returncode:
        raise RuntimeError(f'Command failed: {args}: {result.stdout}')
    return result


def k(*args, check=True, stdin=None):
    return cmd(KUBE + list(args), check=check, stdin=stdin).stdout


def obj(*args):
    return json.loads(k(*args, '-o', 'json'))


def apply(value, filename=None):
    if filename:
        write('manifests/' + filename + '.json', value)
    return k('apply', '-f', '-', stdin=json.dumps(value))


def wait_for(fn, timeout=180, description='condition'):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = fn()
        if result:
            return result
        time.sleep(.5)
    raise TimeoutError(description)


def snapshot(name, ns='hw5'):
    write(name + '/pods.json', obj('get', 'pods', '-n', ns))
    write(name + '/pods.txt', k('get', 'pods', '-n', ns, '-o', 'wide'))
    write(name + '/describe.txt', k('describe', 'pods', '-n', ns))
    write(name + '/events.json', obj('get', 'events', '-n', ns))
    write(name + '/events.txt', k('get', 'events', '-n', ns, '--sort-by=.metadata.creationTimestamp'))
    write(name + '/jobs.json', obj('get', 'jobs', '-n', ns))


def job(name, mode='baseline', memory='256Mi', request='64Mi', run_id=None):
    container = {'name': 'compute', 'image': IMAGE, 'imagePullPolicy': 'Never',
                 'args': [mode], 'resources': {'requests': {'cpu': '250m', 'memory': request},
                                             'limits': {'cpu': '1', 'memory': memory}},
                 'envFrom': [{'secretRef': {'name': 's3-credentials'}}, {'configMapRef': {'name': 's3-settings'}}]}
    if run_id:
        container['env'] = [{'name': 'RUN_ID', 'value': run_id}]
    return {'apiVersion': 'batch/v1', 'kind': 'Job', 'metadata': {'name': name, 'namespace': 'hw5'},
            'spec': {'backoffLimit': 0, 'template': {'spec': {'restartPolicy': 'Never', 'containers': [container]}}}}


def finished_job(name):
    value = obj('get', 'job', name, '-n', 'hw5')
    if any(c['type'] in ('Complete', 'Failed') and c['status'] == 'True' for c in value.get('status', {}).get('conditions', [])):
        return value


def run_job(spec, label):
    name = spec['metadata']['name']
    apply(spec, name)
    value = wait_for(lambda: finished_job(name), description=name)
    pods = obj('get', 'pods', '-n', 'hw5', '-l', f'job-name={name}')['items']
    logs = ''
    for p in pods:
        text = k('logs', '-n', 'hw5', p['metadata']['name'], check=False)
        write(f'{label}/{p["metadata"]["name"]}.log', text)
        logs += text
    write(label + '/job.json', value)
    snapshot(label)
    return pods, logs


def s3_local(credentials):
    return boto3.client('s3', endpoint_url='http://127.0.0.1:19000', region_name='us-east-1',
                        aws_access_key_id=credentials['AWS_ACCESS_KEY_ID'],
                        aws_secret_access_key=credentials['AWS_SECRET_ACCESS_KEY'],
                        config=Config(connect_timeout=3, read_timeout=30, retries={'max_attempts': 2}, s3={'addressing_style': 'path'}))


def setup():
    k('create', 'namespace', 'hw5', check=False)
    path = ROOT / '.state/hw5/credentials.json'
    if not path.exists():
        path.write_text(json.dumps({'AWS_ACCESS_KEY_ID': 'hw5-' + secrets.token_hex(8),
                                    'AWS_SECRET_ACCESS_KEY': secrets.token_urlsafe(32)}))
        path.chmod(0o600)
    credentials = json.loads(path.read_text())
    # Do not save or print this manifest.
    apply({'apiVersion': 'v1', 'kind': 'Secret', 'metadata': {'name': 's3-credentials', 'namespace': 'hw5'},
           'type': 'Opaque', 'stringData': credentials})
    k('apply', '-f', str(ROOT / 'hw5/manifests/storage.yaml'))
    k('rollout', 'status', 'deployment/rustfs', '-n', 'hw5', '--timeout=180s')
    return credentials


def transfer(s3):
    env = dotenv_values(ROOT / '.env')
    source = boto3.client('s3', endpoint_url=env['S3_ENDPOINT'], region_name='us-east-1',
                          aws_access_key_id=env['AWS_ACCESS_KEY_ID'], aws_secret_access_key=env['AWS_SECRET_ACCESS_KEY'])
    response = source.get_object(Bucket=env.get('S3_BUCKET', 'hh-lake'), Key=env.get('S3_OBJECT', 'vacancies.jsonl'))
    with response['Body'] as body:
        data = body.read()
    local = ROOT / '.state/hw5/vacancies.jsonl'
    local.write_bytes(data)
    if digest(data) != json.loads((ROOT / 'hw5/results/source-verification.json').read_text())['sha256']:
        raise ValueError('Source changed relative to historical HW3 dataset')
    totals, devops, records, chunks = calculate(StreamingBody(io.BytesIO(data), len(data)))
    baseline = {}
    for n, name in ((1, 'skills'), (2, 'pairs'), (3, 'triples')):
        response = source.get_object(Bucket=env.get('S3_BUCKET', 'hh-lake'), Key=f'results/mapreduce/{name}.csv')
        with response['Body'] as body:
            baseline[name] = body.read()
        assert baseline[name] == csv_bytes(totals[n])
        write(f'baseline/{name}.csv', baseline[name])
    try:
        s3.create_bucket(Bucket='hh-hw5')
    except s3.exceptions.BucketAlreadyOwnedByYou:
        pass
    s3.put_object(Bucket='hh-hw5', Key='vacancies.jsonl', Body=data)
    with s3.get_object(Bucket='hh-hw5', Key='vacancies.jsonl')['Body'] as body:
        assert digest(body.read()) == digest(data)
    write('source.json', {'bytes': len(data), 'records': records, 'chunks': chunks, 'devops': devops,
                         'unique': {n: len(c) for n, c in totals.items()}, 'sha256': digest(data),
                         'source': 'existing RustFS from HW2/HW3', 'copy_round_trip_equal': True})
    pods, _ = run_job(job('s3-probe', 'probe'), 's3-probe')
    assert pods[0]['status']['phase'] == 'Succeeded'
    return data, baseline


def memory(baseline, s3):
    rows = []
    tuned = None
    for name, limit, request in [('oom', '24Mi', '16Mi'), ('measure', '512Mi', '64Mi'),
                                 ('trial', None, '64Mi'), ('tuned', None, '64Mi')]:
        limit = limit or f'{tuned}Mi'
        pods, logs = run_job(job(name, memory=limit, request=request), 'memory/' + name)
        terminated = pods[0]['status']['containerStatuses'][0]['state']['terminated']
        peak = None
        matches = re.findall(r'^CGROUP_METRICS (.+)$', logs, re.MULTILINE)
        if matches:
            metrics = json.loads(matches[-1])
            peak = int(metrics['memory.peak'])
            write('memory/' + name + '/cgroup.json', metrics)
        # Kubelet timestamps include Python startup, unlike runner elapsed_seconds.
        from datetime import datetime
        duration = (datetime.fromisoformat(terminated['finishedAt'].replace('Z', '+00:00')) -
                    datetime.fromisoformat(terminated['startedAt'].replace('Z', '+00:00'))).total_seconds()
        rows.append({'job': name, 'cpu_request': '250m', 'cpu_limit': '1', 'memory_request': request,
                     'memory_limit': limit, 'peak_bytes': peak, 'container_seconds': duration,
                     'reason': terminated['reason'], 'exit_code': terminated['exitCode']})
        if name == 'oom':
            assert terminated['reason'] == 'OOMKilled' and terminated['exitCode'] == 137
        else:
            assert terminated['exitCode'] == 0 and peak is not None
            for key, expected in baseline.items():
                with s3.get_object(Bucket='hh-hw5', Key=f'results/mapreduce/{key}.csv')['Body'] as body:
                    assert body.read() == expected
        if name in ('measure', 'trial'):
            observed = max(row['peak_bytes'] or 0 for row in rows)
            tuned = math.ceil((observed / 1048576 * 1.3) / 16) * 16
            write('memory/selection.json', {'peak_bytes': observed, 'margin': 1.3, 'rounding_MiB': 16,
                                          'selected_limit_MiB': tuned, 'formula': 'ceil(peak_bytes / 2**20 * 1.30 / 16) * 16'})
        write('memory/runs.json', rows)
    output = io.StringIO()
    writer = csv.DictWriter(output, fieldnames=rows[0].keys())
    writer.writeheader()
    writer.writerows(rows)
    write('memory/runs.csv', output.getvalue())
    return tuned


def parallel(s3, data, baseline, run_id, limit):
    prefix = f'runs/{run_id}'
    # Boundaries are aligned to the original groups of 200 nonempty records.
    lines = data.splitlines(keepends=True)
    assert all(line.strip() for line in lines), 'This splitter expects no empty lines in the source'
    chunks = [b''.join(lines[i:i + 200]) for i in range(0, len(lines), 200)]
    parts = []
    offset = 0
    for index in range(4):
        count = len(chunks) // 4 + (index < len(chunks) % 4)
        part = b''.join(chunks[offset:offset + count])
        key = f'{prefix}/parts/{index}.jsonl'
        s3.put_object(Bucket='hh-hw5', Key=key, Body=part)
        parts.append({'index': index, 'key': key, 'bytes': len(part), 'sha256': digest(part),
                      'records': len(part.splitlines()), 'first_chunk': offset, 'chunks': count})
        offset += count
    assert b''.join(chunks) == data
    manifest = {'source_sha256': digest(data), 'records': len(lines), 'parts': parts}
    write('parallel/manifest.json', manifest)
    s3.put_object(Bucket='hh-hw5', Key=f'{prefix}/manifest.json', Body=json.dumps(manifest).encode())
    spec = job('parallel', 'worker', f'{limit}Mi', run_id=run_id)
    spec['spec'].update(completions=4, parallelism=4, completionMode='Indexed', backoffLimit=4)
    apply(spec, 'parallel')
    def ready():
        keys = s3.list_objects_v2(Bucket='hh-hw5', Prefix=f'{prefix}/ready/').get('Contents', [])
        return len(keys) == 4
    wait_for(ready, description='four workers at start barrier')
    snapshot('parallel/running')
    s3.put_object(Bucket='hh-hw5', Key=f'{prefix}/start', Body=b'go')
    wait_for(lambda: finished_job('parallel'), description='parallel completion')
    snapshot('parallel/completed')
    for p in obj('get', 'pods', '-n', 'hw5', '-l', 'job-name=parallel')['items']:
        assert p['status']['phase'] == 'Succeeded'
        write(f'parallel/{p["metadata"]["name"]}.log', k('logs', '-n', 'hw5', p['metadata']['name']))
    pods, _ = run_job(job('aggregate', 'aggregate', f'{limit}Mi', run_id=run_id), 'parallel/aggregate')
    assert pods[0]['status']['phase'] == 'Succeeded'
    # Retry one worker for the same index, then reduce again to prove idempotence.
    retry = job('retry-index-0', 'worker', f'{limit}Mi', run_id=run_id)
    retry['spec']['template']['spec']['containers'][0]['env'].append({'name': 'JOB_COMPLETION_INDEX', 'value': '0'})
    run_job(retry, 'parallel/retry')
    run_job(job('aggregate-retry', 'aggregate', f'{limit}Mi', run_id=run_id), 'parallel/aggregate-retry')
    comparison = {}
    for key, expected in baseline.items():
        with s3.get_object(Bucket='hh-hw5', Key=f'{prefix}/final/{key}.csv')['Body'] as body:
            actual = body.read()
        write(f'parallel/final/{key}.csv', actual)
        comparison[key] = {'equal_bytes': actual == expected, 'sha256': digest(actual)}
        assert actual == expected
    with s3.get_object(Bucket='hh-hw5', Key=f'{prefix}/final/summary.json')['Body'] as body:
        retry_summary = json.load(body)
    # Initial concurrent intervals are preserved in the first aggregation log.
    initial_log = next((OUT / 'parallel/aggregate').glob('*.log')).read_text()
    summary = next(json.loads(line) for line in initial_log.splitlines() if line.startswith('{"records":'))
    assert summary['overlap_seconds'] > 0
    write('parallel/summary.json', summary)
    write('parallel/retry-summary.json', retry_summary)
    write('parallel/comparison.json', comparison)
    base_top = list(csv.DictReader(io.StringIO(baseline['pairs'].decode())))[:10]
    actual_top = list(csv.DictReader(io.StringIO((OUT / 'parallel/final/pairs.csv').read_text())))[:10]
    write('parallel/top10-comparison.json', [{'rank': i + 1, 'pair': a['skills'], 'hw3': int(a['count']),
                                            'hw5': int(b['count']), 'equal': a == b}
                                           for i, (a, b) in enumerate(zip(base_top, actual_top))])
    for index in range(4):
        with s3.get_object(Bucket='hh-hw5', Key=f'{prefix}/partials/{index}.json')['Body'] as body:
            write(f'parallel/partials/{index}.json', body.read())


def millicpu(value):
    return int(value[:-1]) if value.endswith('m') else round(float(value) * 1000)


def available_cpu():
    nodes = obj('get', 'nodes')['items']
    assert len(nodes) == 1
    node = nodes[0]
    name = node['metadata']['name']
    allocatable = millicpu(node['status']['allocatable']['cpu'])
    pods = obj('get', 'pods', '-A')['items']
    assigned = []
    total = 0
    for p in pods:
        if p['spec'].get('nodeName') != name or p['status']['phase'] in ('Succeeded', 'Failed'):
            continue
        # All running pods in this cluster have ordinary, non-restartable init containers.
        assert not any(c.get('restartPolicy') == 'Always' for c in p['spec'].get('initContainers', []))
        regular = sum(millicpu(c.get('resources', {}).get('requests', {}).get('cpu', '0')) for c in p['spec']['containers'])
        init = max([millicpu(c.get('resources', {}).get('requests', {}).get('cpu', '0')) for c in p['spec'].get('initContainers', [])] or [0])
        request = max(regular, init) + millicpu(p['spec'].get('overhead', {}).get('cpu', '0'))
        total += request
        assigned.append({'namespace': p['metadata']['namespace'], 'pod': p['metadata']['name'], 'request_m': request})
    return {'node': name, 'allocatable_m': allocatable, 'assigned_m': total,
            'available_m': allocatable - total, 'pods': assigned}


def sleeping_job(name, cpu, ns, priority=None):
    spec = {'restartPolicy': 'Never', 'terminationGracePeriodSeconds': 0,
            'containers': [{'name': 'sleeper', 'image': IMAGE, 'imagePullPolicy': 'Never',
                            'command': ['python', '-u', '-c', 'import time; print("running", flush=True); time.sleep(86400)'],
                            'resources': {'requests': {'cpu': f'{cpu}m', 'memory': '16Mi'},
                                          'limits': {'cpu': f'{cpu}m', 'memory': '32Mi'}}}]}
    if priority:
        spec['priorityClassName'] = priority
    return {'apiVersion': 'batch/v1', 'kind': 'Job', 'metadata': {'name': name, 'namespace': ns},
            'spec': {'backoffLimit': 0, 'template': {'metadata': {'labels': {'hw5-experiment': name}}, 'spec': spec}}}


def running(name, ns):
    return any(p['status']['phase'] == 'Running' for p in obj('get', 'pods', '-n', ns, '-l', f'job-name={name}')['items'])


def event_exists(ns, text):
    return text in k('get', 'events', '-n', ns, '-o', 'json')


def scheduling():
    ns = 'hw5-scheduling'
    k('create', 'namespace', ns, check=False)
    k('apply', '-f', str(ROOT / 'hw5/manifests/priorities.yaml'))
    resources = available_cpu()
    write('cpu/resources.json', resources)
    write('cpu/nodes-before.txt', k('describe', 'nodes'))
    free = resources['available_m']
    assert free > 500
    apply(sleeping_job('cpu-holder', free, ns), 'cpu-holder')
    wait_for(lambda: running('cpu-holder', ns))
    apply(sleeping_job('cpu-waiter', 250, ns), 'cpu-waiter')
    wait_for(lambda: event_exists(ns, 'Insufficient cpu'), description='Insufficient cpu')
    snapshot('cpu/pending', ns)
    assert not running('cpu-waiter', ns)
    k('delete', 'job', 'cpu-holder', '-n', ns, '--wait=true')
    wait_for(lambda: running('cpu-waiter', ns))
    snapshot('cpu/released', ns)
    k('delete', 'job', 'cpu-waiter', '-n', ns, '--wait=true')
    wait_for(lambda: not obj('get', 'pods', '-n', ns)['items'])
    resources = available_cpu()
    write('priority/resources.json', resources)
    apply(sleeping_job('priority-low', resources['available_m'], ns, 'hw5-low'), 'priority-low')
    wait_for(lambda: running('priority-low', ns))
    snapshot('priority/before', ns)
    # API watch started before preemption: retains the victim even if it is deleted quickly.
    watch_file = (OUT / 'priority/watch.jsonl').open('w')
    watch = subprocess.Popen(KUBE + ['get', 'pods', '-n', ns, '--watch', '--output-watch-events', '-o', 'json'], stdout=watch_file, stderr=subprocess.STDOUT)
    try:
        apply(sleeping_job('priority-high', 250, ns, 'hw5-high'), 'priority-high')
        wait_for(lambda: running('priority-high', ns), description='high priority running')
        wait_for(lambda: event_exists(ns, 'Preempted'), description='preemption event')
        snapshot('priority/after', ns)
        write('priority/node-after.txt', k('describe', 'nodes'))
    finally:
        watch.terminate()
        watch.wait(timeout=10)
        watch_file.close()
    k('delete', 'job', 'priority-low', 'priority-high', '-n', ns, '--wait=true')
    # Only experimental jobs are removed; storage and system pods retain default/higher priority.


def quota():
    ns = 'hw5-quota'
    k('apply', '-f', str(ROOT / 'hw5/manifests/quota.yaml'))
    apply(sleeping_job('quota-first', 100, ns), 'quota-first')
    wait_for(lambda: running('quota-first', ns))
    apply(sleeping_job('quota-second', 100, ns), 'quota-second')
    wait_for(lambda: event_exists(ns, 'exceeded quota'), description='quota exceeded')
    snapshot('quota/rejected', ns)
    write('quota/used-hard.json', obj('get', 'resourcequota', '-n', ns))
    write('quota/used-hard.txt', k('describe', 'resourcequota', '-n', ns))
    assert not obj('get', 'pods', '-n', ns, '-l', 'job-name=quota-second')['items']
    k('delete', 'job', 'quota-first', '-n', ns, '--wait=true')
    wait_for(lambda: running('quota-second', ns), timeout=240, description='quota job admitted after release')
    snapshot('quota/accepted', ns)
    write('quota/final-quota.txt', k('describe', 'resourcequota', '-n', ns))
    # Keep the accepted sleeper and quota for screenshots; they request only 100m.


def environment():
    write('environment/docker.txt', cmd(['docker', 'version']).stdout)
    write('environment/docker-resources.txt', cmd(['docker', 'info', '--format', '{{.NCPU}} CPUs; {{.MemTotal}} bytes; cgroup {{.CgroupVersion}}']).stdout)
    write('environment/kind.txt', cmd([str(ROOT / '.state/hw5/bin/kind'), 'version']).stdout)
    write('environment/kubernetes.json', obj('version'))
    write('environment/nodes.json', obj('get', 'nodes'))
    write('environment/nodes.txt', k('describe', 'nodes'))
    write('environment/containers-before.txt', cmd(['docker', 'ps', '--format', '{{.Names}}\t{{.Status}}\t{{.Image}}']).stdout)
    write('environment/image.json', json.loads(cmd(['docker', 'image', 'inspect', IMAGE]).stdout))


def main():
    global OUT
    parser = argparse.ArgumentParser()
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--only', choices=['all', 'scheduling', 'quota'], default='all')
    args = parser.parse_args()
    if not re.fullmatch(r'[a-z0-9][a-z0-9-]{0,50}', args.run_id):
        parser.error('run-id: lowercase letters, digits, hyphens, <=51 chars')
    OUT = ROOT / 'hw5/results' / args.run_id
    OUT.mkdir(exist_ok=False)
    forward = None
    forward_log = None
    try:
        environment()
        if args.only == 'all':
            print('Deploying RustFS', flush=True)
            credentials = setup()
            forward_log = (OUT / 'port-forward.log').open('w')
            forward = subprocess.Popen(KUBE + ['port-forward', '-n', 'hw5', 'svc/rustfs', '19000:9000'], stdout=forward_log, stderr=subprocess.STDOUT)
            s3 = s3_local(credentials)
            def reachable():
                try:
                    s3.list_buckets()
                    return True
                except Exception:
                    return False
            wait_for(reachable, description='S3 readiness')
            print('Copying original dataset and verifying HW3', flush=True)
            data, baseline = transfer(s3)
            print('OOM, cgroup measurement, selected limit', flush=True)
            limit = memory(baseline, s3)
            print(f'Parallel map/reduce, limit {limit}Mi', flush=True)
            parallel(s3, data, baseline, args.run_id, limit)
        if args.only in ('all', 'scheduling'):
            print('CPU shortage and real preemption', flush=True)
            scheduling()
        if args.only in ('all', 'quota'):
            print('ResourceQuota', flush=True)
            quota()
        snapshot('final')
        write('final/all-pods.txt', k('get', 'pods', '-A', '-o', 'wide'))
        write('final/storage.txt', k('get', 'deployment,svc,pvc', '-n', 'hw5', '-o', 'wide'))
        write('SUCCESS.json', {'run_id': args.run_id, 'experiments': args.only, 'completed_unix': time.time()})
        print(f'Success: {OUT}', flush=True)
    except Exception as exc:
        write('FAILURE.json', {'error': str(exc), 'time': time.time()})
        raise
    finally:
        if forward:
            forward.terminate()
            forward.wait(timeout=10)
        if forward_log:
            forward_log.close()


if __name__ == '__main__':
    main()
