#!/usr/bin/env python3
"""Azure single-node bounded generality runner: fixed/forced/adaptive modes. Never manages Azure VM lifecycle."""
import argparse
import copy
import hashlib
import shutil
import json
from pathlib import Path
import re
import signal
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
import yaml

HERE = Path(__file__).resolve().parent
# StreamGraphHasherV2: murmur3_128(seed=0), UTF-8 stable UIDs; verify against live graph.
IDS = {
    'locality': ('ca9bbf7c5e33e7ab6d5ace63bb8dd662', '5da4628f5509469467cabcc7d1e6dd83', '39214397a2c0a515363c91f0588ef374'),
    'q5': ('64342c3bbf75e4653a831b9cc5139354', '808b3ca6865192fe8adee6da09b7e6cc', '9d83f2c37a04e443257f3de83b1bfb8e'),
}



def manifest(a, release):
    root = '/a4s-run-state'
    config = {
        'taskmanager.numberOfTaskSlots': str(a.slots), 'taskmanager.cpu.cores': '3',
        'taskmanager.memory.managed.size': a.managed_memory,
        'state.backend': 'rocksdb', 'state.backend.rocksdb.memory.managed': 'true',
        'state.backend.rocksdb.a4s.mrc-estimator': a.estimator,
        'state.backend.rocksdb.metrics.stack-distance-histogram': 'true',
        'jobmanager.scheduler': 'adaptive', 'pipeline.max-parallelism': '128',
        'job.autoscaler.enabled': 'false', 'job.autoscaler.scaling.enabled': 'false',
        'kubernetes.operator.job.upgrade.inplace-scaling.enabled': 'true',
        'execution.checkpointing.interval': a.checkpoint_interval,
        'state.backend.incremental': 'true' if a.incremental else 'false',
        'state.backend.rocksdb.use-direct-reads': 'true' if a.direct_reads else 'false',
        'high-availability': 'org.apache.flink.kubernetes.highavailability.KubernetesHaServicesFactory',
        'high-availability.storageDir': f'file://{root}/ha',
        'state.checkpoints.dir': f'file://{root}/checkpoints',
        'state.savepoints.dir': f'file://{root}/savepoints',
    }
    for metric_name in ('block-cache-capacity', 'block-cache-usage', 'cur-size-all-mem-tables',
            'cur-size-active-mem-table', 'live-sst-files-size', 'bytes-read', 'bytes-written',
            'num-running-flushes', 'mem-table-flush-pending', 'block-cache-hit', 'block-cache-miss'):
        config['state.backend.rocksdb.metrics.' + metric_name] = 'true'
    mount = {'name': 'state', 'mountPath': root}
    volume = {'name': 'state', 'hostPath': {'path': a.host_root + '/' + a.run_id, 'type': 'DirectoryOrCreate'}}
    pod = {'nodeSelector': {'kubernetes.io/hostname': a.node}, 'containers': [{
        'name': 'flink-main-container', 'volumeMounts': [mount], 'env': [
            {'name': 'FLINK_GENERALITY_RELEASE_GATE_PATH', 'value': root + '/release'},
            {'name': 'FLINK_GENERALITY_FINISH_GRACE_SECONDS', 'value': '45'}]}], 'volumes': [volume]}
    args = ['--parallelism', str(a.parallelism),
            '--release-epoch-ms', str(release), '--output-path', f'file://{root}/output']
    if a.workload == 'q5':
        args += ['--rate', str(a.rate), '--seconds', str(a.seconds),
                 '--high-rate', str(a.high_rate), '--step-seconds', str(a.phase_seconds),
                 '--auctions', str(a.expanded_keys), '--window-seconds', str(a.window_seconds),
                 '--slide-seconds', str(a.slide_seconds)]
    elif a.access == 'cache':
        args += ['--access', 'cache', '--rate', str(a.rate), '--load-rate', str(a.load_rate),
                 '--hot-seconds', str(a.hot_seconds), '--expanded-seconds', str(a.expanded_seconds),
                 '--hot-keys', str(a.hot_keys), '--expanded-keys', str(a.expanded_keys),
                 '--value-bytes', str(a.value_bytes)]
    else:
        args += ['--rate', str(a.rate), '--seconds', str(a.seconds),
                 '--phase-seconds', str(a.phase_seconds), '--hot-keys', str(a.hot_keys),
                 '--expanded-keys', str(a.expanded_keys), '--value-bytes', str(a.value_bytes)]
    if a.mode == 'adaptive':
        config.update({'job.autoscaler.enabled': 'true', 'job.autoscaler.scaling.enabled': 'true',
            'job.autoscaler.vertex.exclude.ids': ';'.join((IDS[a.workload][0], IDS[a.workload][2])),
            'job.autoscaler.a4s.cache-metrics.exempt-vertices': ';'.join((IDS[a.workload][0], IDS[a.workload][2])),
            'job.autoscaler.justin.enabled': 'true', 'job.autoscaler.a4s.enabled': 'true',
            'job.autoscaler.vertex.max-parallelism': '2', 'job.autoscaler.quota.cpu': '3',
            'job.autoscaler.a4s.memory-base.mb': str(a.memory_base_mb),
            'job.autoscaler.metrics.window': a.metrics_window,
            'job.autoscaler.stabilization.interval': a.stabilization,
            'job.autoscaler.scale-down.interval': '1h',
            'job.autoscaler.target.utilization': '0.7',
            'job.autoscaler.target.utilization.boundary': '0.1'})
    deployment = {'apiVersion': 'flink.apache.org/v1beta1', 'kind': 'FlinkDeployment',
        'metadata': {'name': a.run_id, 'namespace': a.namespace, 'labels': {'a4s-run-id': a.run_id}},
        'spec': {'image': a.image, 'imagePullPolicy': 'IfNotPresent', 'flinkVersion': 'v1_18',
            'serviceAccount': a.service_account, 'flinkConfiguration': config,
            'jobManager': {'resource': {'cpu': 0.5, 'memory': '1600m'}},
            'taskManager': {'resource': {'cpu': 3, 'memory': a.tm_memory}},
            'podTemplate': {'spec': pod},
            'job': {'jarURI': a.jar_uri, 'entryClass': 'a4s.generality.Query5Variant' if a.workload == 'q5' else 'a4s.generality.LocalityWorkload',
                    'parallelism': a.parallelism, 'upgradeMode': 'last-state', 'args': args}}}
    helper = {'apiVersion': 'v1', 'kind': 'Pod',
        'metadata': {'name': a.run_id + '-evidence', 'namespace': a.namespace, 'labels': {'a4s-run-id': a.run_id}},
        'spec': {'nodeSelector': pod['nodeSelector'], 'restartPolicy': 'Never',
            'containers': [{'name': 'evidence', 'image': a.helper_image, 'securityContext': {'runAsUser': 0},
                'command': ['sh', '-c', 'sleep 86400'], 'volumeMounts': [mount]}], 'volumes': [volume]}}
    return deployment, helper


def force_body(requirements, join, current_parallelism=None):
    body = {}
    for vid, requirement in requirements.items():
        profile = requirement.get('appliedResourceProfile')
        if not profile or not isinstance(profile, dict):
            raise RuntimeError('Missing applied resource profile for ' + vid)
        parallelism = copy.deepcopy(requirement['parallelism'])
        if current_parallelism is not None:
            parallelism = {'lowerBound': current_parallelism[vid], 'upperBound': current_parallelism[vid]}
        body[vid] = {'parallelism': parallelism, 'resourceProfile': copy.deepcopy(profile)}
    body[join]['parallelism'] = {'lowerBound': 2, 'upperBound': 2}
    return body


def classify(sample):
    vertices = sample.get('vertices', {})
    sources = [vid for vid, v in vertices.items() if 'Deterministic' in v['name']]
    joins = [vid for vid, v in vertices.items() if ('Keyed locality state' in v['name'] or 'Q5 sliding per-auction' in v['name'])]
    return sources, joins


def running(sample, p):
    sources, joins = classify(sample)
    if len(sources) != 1 or len(joins) != 1 or len(sample['vertices']) != 3:
        return False
    for vid in sample['vertices']:
        subs = sample['vertices'][vid]['details'].get('subtasks', [])
        expected = p if vid in joins else 1
        if len(subs) != expected or {s['subtask'] for s in subs} != set(range(expected)) or any(s['status'] != 'RUNNING' for s in subs):
            return False
    return True


def zero_sources(sample):
    sources, _ = classify(sample)
    values = []
    for vid in sources:
        for sub in sample['vertices'][vid]['subtasks']:
            metrics = {m['id']: m['value'] for m in sub['metrics']} if isinstance(sub['metrics'], list) else {}
            if 'numRecordsOut' not in metrics:
                return False
            values.append(float(metrics['numRecordsOut']))
    return bool(values) and all(v == 0 for v in values)


def source_restore_evidence(directory, checkpoint_evidence):
    restored = checkpoint_evidence.get('latest', {}).get('restored')
    checkpoint_id = restored.get('id') if restored else None
    if checkpoint_id is None:
        return {'source_restore_verified': True, 'restored_checkpoint_id': None,
                'source_restore_scope': 'no restoration observed'}
    text = '\n'.join(path.read_text(errors='replace') for path in directory.glob('taskmanager-stream-*.log'))
    if (directory / 'taskmanager.txt').exists():
        text += (directory / 'taskmanager.txt').read_text(errors='replace')
    records = re.findall(r'LOCALITY_OFFSET (snapshot|restore) checkpoint=(\d+) next=(\d+)', text)
    snapshots = {int(offset) for action, cp, offset in records if action == 'snapshot' and int(cp) == checkpoint_id}
    restores = {int(offset) for action, cp, offset in records if action == 'restore' and int(cp) == checkpoint_id}
    valid = len(snapshots) == 1 and snapshots == restores
    return {'source_restore_verified': valid, 'restored_checkpoint_id': checkpoint_id,
            'source_restore_offsets': sorted(restores), 'source_snapshot_offsets': sorted(snapshots)}


def orphan_terminal_evidence(job, receipt):
    vertices = job.get('vertices', [])
    finished = bool(vertices) and all(vertex.get('status') == 'FINISHED'
        and vertex.get('tasks', {}).get('FINISHED') == vertex.get('parallelism') for vertex in vertices)
    return {'job_state': job.get('state'), 'all_vertices_finished': finished,
            'no_active_writers': job.get('state') == 'FINISHED' and finished, **receipt}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for key in ('kubeconfig', 'context', 'namespace', 'run-id', 'image', 'node'):
        p.add_argument('--' + key, required=True)
    p.add_argument('--mode', choices=['fixed', 'transition', 'adaptive'], required=True)
    p.add_argument('--estimator', choices=['shards', 'quickmrc'], default='shards')
    p.add_argument('--workload', choices=['locality', 'q5'], required=True)
    p.add_argument('--rate', type=int, default=1000)
    p.add_argument('--high-rate', type=int)
    p.add_argument('--seconds', type=int, default=120)
    p.add_argument('--phase-seconds', type=int, default=60)
    p.add_argument('--hot-keys', type=int, default=64)
    p.add_argument('--expanded-keys', type=int, default=4096)
    p.add_argument('--value-bytes', type=int, default=4096)
    p.add_argument('--slide-seconds', type=int, default=5)
    p.add_argument('--memory-base-mb', type=int, default=128)
    p.add_argument('--metrics-window', default='3m')
    p.add_argument('--stabilization', default='2m')
    p.add_argument('--parallelism', type=int, choices=[1, 2], default=1)
    p.add_argument('--window-seconds', type=int, default=20)
    p.add_argument('--force-after', type=int, default=45)
    p.add_argument('--startup-seconds', type=int, default=180)
    p.add_argument('--timeout-seconds', type=int, default=480)
    p.add_argument('--port', type=int, default=18087)
    p.add_argument('--managed-memory', default='1024m')
    p.add_argument('--slots', type=int, default=7)
    p.add_argument('--tm-memory', default='3200m')
    p.add_argument('--checkpoint-interval', default='10s')
    p.add_argument('--incremental', action='store_true',
        help='Enable RocksDB incremental checkpoints (the locality job does not hard-code a backend)')
    p.add_argument('--direct-reads', action='store_true',
        help='RocksDB O_DIRECT user reads so block-cache misses bypass the guest page cache')
    p.add_argument('--access', choices=['cyclic', 'cache'], default='cyclic',
        help='Locality access pattern: legacy cyclic rewrite, or read-mostly loaded cache test')
    p.add_argument('--load-rate', type=int, default=5000)
    p.add_argument('--hot-seconds', type=int, default=90)
    p.add_argument('--expanded-seconds', type=int, default=180)
    p.add_argument('--host-root', default='/var/lib/a4s-runs')
    p.add_argument('--service-account', default='flink')
    p.add_argument('--helper-image', default='busybox:1.36')
    p.add_argument('--jar-uri', default='local:///a4s-run-state/LocalityWorkload.jar')
    p.add_argument('--workload-jar', type=Path, default=HERE / 'target/LocalityWorkload.jar')
    p.add_argument('--output-dir', type=Path, required=True)
    p.add_argument('--dry-run', action='store_true')
    p.add_argument('--allow-terminal-orphans', action='store_true',
        help='Opt in to terminal covered canceled-writer temp qualification; never delete/commit temp files')
    a = p.parse_args()
    if not re.fullmatch(r'[a-z][a-z0-9-]{0,44}', a.run_id):
        p.error('run-id must be a fresh DNS label up to 45 characters')
    if not a.host_root.startswith('/') or '..' in a.host_root.split('/'):
        p.error('host-root must be an absolute normalized directory')
    a.high_rate = a.rate if a.high_rate is None else a.high_rate
    if min(a.rate, a.high_rate, a.seconds, a.phase_seconds, a.hot_keys, a.expanded_keys,
           a.value_bytes, a.window_seconds, a.slide_seconds) <= 0 or a.phase_seconds >= a.seconds:
        p.error('positive workload parameters and phase < duration required')
    if a.workload == 'locality' and (a.high_rate != a.rate or a.expanded_keys < a.hot_keys):
        p.error('locality uses constant rate and expanded >= hot keys')
    if a.window_seconds % a.slide_seconds:
        p.error('window must be divisible by slide')
    if a.access == 'cache':
        if a.workload != 'locality' or min(a.load_rate, a.hot_seconds, a.expanded_seconds) <= 0:
            p.error('cache access needs the locality workload and positive load/hot/expanded settings')
        # Input duration: load phase plus the two constant-rate phases.
        a.seconds = -(-a.expanded_keys // a.load_rate) + a.hot_seconds + a.expanded_seconds
        a.phase_seconds = -(-a.expanded_keys // a.load_rate) + a.hot_seconds
    duration = a.seconds
    if a.mode == 'transition' and (a.parallelism != 1 or a.force_after >= duration):
        p.error('transition needs initial P=1 and force-after before input end')
    if a.startup_seconds < 60 or a.timeout_seconds <= a.startup_seconds + duration + 90:
        p.error('allow >=60s startup and >90s drain beyond sealed input (45s checkpoint grace)')
    a.output_dir.mkdir(parents=True, exist_ok=False)
    release = int((time.time() + a.startup_seconds) * 1000)
    deployment, helper = manifest(a, release)
    out = a.output_dir.resolve()
    snapshot = out / 'source-snapshot'
    snapshot.mkdir()
    source_files = [Path(__file__).resolve(), HERE / 'oracle.py', HERE / 'q5_oracle.py', HERE / 'output_verify.py', HERE / 'pom.xml'] + list((HERE / 'src').rglob('*.java'))
    hashes = {}
    for source in source_files:
        target = snapshot / source.relative_to(HERE)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
        hashes[str(source.relative_to(HERE))] = hashlib.sha256(source.read_bytes()).hexdigest()
    hashes['workload_jar'] = hashlib.sha256(a.workload_jar.read_bytes()).hexdigest()
    (out / 'artifact-sha256.json').write_text(json.dumps(hashes, indent=2))
    (out / 'deployment.yaml').write_text(yaml.safe_dump(deployment, sort_keys=False))
    (out / 'helper.yaml').write_text(yaml.safe_dump(helper, sort_keys=False))
    (out / 'protocol.json').write_text(json.dumps({**vars(a), 'workload_jar': str(a.workload_jar),
        'output_dir': str(out), 'release_epoch_ms': release,
        'storage_scope': 'single-node hostPath; survives task recreation, not VM loss',
        'expected_vertex_ids': IDS[a.workload],
        'qualification': 'bounded generality; report gates/results, never infer performance from RUNNING'}, indent=2))
    if a.dry_run:
        print(out / 'deployment.yaml')
        return
    k = ['kubectl', '--kubeconfig', a.kubeconfig, '--context', a.context, '-n', a.namespace]
    forward = None
    owned = []
    log_followers = {}
    report = {'passed': False}
    deadline = time.monotonic() + a.timeout_seconds

    def command(args, timeout=20, check=True):
        r = subprocess.run(k + args, capture_output=True, text=True, timeout=timeout)
        with (out / 'commands.jsonl').open('a') as f:
            f.write(json.dumps({'time': time.time(), 'args': args, 'returncode': r.returncode,
                                'stdout': r.stdout, 'stderr': r.stderr}) + '\n')
        if check and r.returncode:
            raise RuntimeError('kubectl failed: ' + ' '.join(args) + ': ' + r.stderr)
        return r.stdout

    def follow_taskmanager_logs():
        # Persist each pod's full history plus live stream before terminal pod deletion.
        listing = command(['get', 'pods', '-l', 'app=' + a.run_id + ',component=taskmanager',
                           '-o', 'json'], timeout=8, check=False)
        try:
            pods = json.loads(listing).get('items', [])
        except json.JSONDecodeError:
            return
        for pod in pods:
            metadata = pod['metadata']
            uid = metadata['uid']
            if uid in log_followers:
                previous, previous_handle = log_followers[uid]
                if previous.poll() is None or pod.get('status', {}).get('phase') != 'Running':
                    continue
                previous_handle.close()
            filename = out / ('taskmanager-stream-' + uid + '.log')
            handle = filename.open('a')
            process = subprocess.Popen(k + ['logs', '-f', 'pod/' + metadata['name'],
                '--all-containers=true', '--tail=-1', '--prefix', '--timestamps',
                '--pod-running-timeout=30s'], stdout=handle, stderr=subprocess.STDOUT)
            log_followers[uid] = (process, handle)

    def stop_log_followers():
        for process, handle in log_followers.values():
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=3)
            if not handle.closed:
                handle.flush()
                handle.close()

    def api(path, body=None):
        req = urllib.request.Request('http://127.0.0.1:' + str(a.port) + path,
            data=None if body is None else json.dumps(body).encode(),
            headers={'Content-Type': 'application/json'}, method='GET' if body is None else 'PUT')
        with urllib.request.urlopen(req, timeout=3) as response:
            data = response.read()
            return json.loads(data) if data else {}

    latest_checkpoints = {}

    def sample():
        nonlocal latest_checkpoints
        result = {'timestamp_epoch': time.time(), 'vertices': {}}
        overview = api('/jobs/overview')
        jobs = [j for j in overview.get('jobs', []) if j['name'] == ('A4S Q5 short-window count variant' if a.workload == 'q5' else 'A4S locality comparison')]
        if len(jobs) > 1:
            raise RuntimeError('Ambiguous generality job roster')
        if not jobs:
            raise urllib.error.URLError('Waiting for one generality job')
        jid = jobs[0]['jid']
        result['jid'] = jid
        result['job'] = api('/jobs/' + jid)
        # Justin can fail once the execution graph is terminal. Observe finish first.
        if result['job']['state'] in ('FINISHED', 'FAILED', 'CANCELED', 'SUSPENDED'):
            try:
                latest_checkpoints = api('/jobs/' + jid + '/checkpoints')
            except (urllib.error.URLError, TimeoutError, ConnectionError):
                pass
            result['checkpoints'] = latest_checkpoints
            result['requirements'] = {}
            return result
        result['requirements'] = api('/jobs/' + jid + '/justin?include-applied-profile=true')
        result['checkpoints'] = api('/jobs/' + jid + '/checkpoints')
        latest_checkpoints = result['checkpoints']
        result['taskmanagers'] = api('/taskmanagers')
        for vertex in result['job'].get('vertices', []):
            prefix = '/jobs/' + jid + '/vertices/' + vertex['id']
            detail = api(prefix)
            entry = {'name': vertex['name'], 'details': detail, 'subtasks': []}
            for sub in detail.get('subtasks', []):
                endpoint = prefix + '/subtasks/' + str(sub['subtask']) + '/metrics'
                listing = api(endpoint)
                keys = [m['id'] for m in listing if any(t in m['id'].lower() for t in
                    ('q8', 'numrecordsin', 'numrecordsout', 'rocksdb', 'busytime'))]
                metrics = api(endpoint + '?' + urllib.parse.urlencode({'get': ','.join(keys)})) if keys else []
                entry['subtasks'].append({'subtask': sub['subtask'], 'attempt': sub.get('attempt'),
                    'status': sub.get('status'), 'metrics': metrics})
            if 'Keyed locality state' in vertex['name'] or 'Q5 sliding per-auction' in vertex['name']:
                entry['a4s'] = api(prefix + '/a4s-metrics')
            result['vertices'][vertex['id']] = entry
        return result

    def abort(signum, frame):
        raise RuntimeError('Interrupted by signal ' + str(signum))
    signal.signal(signal.SIGTERM, abort)
    signal.signal(signal.SIGINT, abort)
    try:
        command(['get', 'nodes', '-o', 'json'])
        for kind, name in [('flinkdeployment', a.run_id), ('pod', a.run_id + '-evidence')]:
            if command(['get', kind, name, '--ignore-not-found', '-o', 'name']).strip():
                raise RuntimeError('Resource already exists: ' + name)
        for filename, kind, name in [('helper.yaml', 'pod', a.run_id + '-evidence')]:
            command(['create', '-f', str(out / filename)])
            owned.append((kind, name))
        command(['wait', '--for=condition=Ready', 'pod/' + a.run_id + '-evidence', '--timeout=60s'], timeout=65)
        command(['exec', a.run_id + '-evidence', '--', 'sh', '-c',
            'test -z "$(ls -A /a4s-run-state)" && chmod 0777 /a4s-run-state && touch /a4s-run-state/owned'])
        command(['cp', str(a.workload_jar.resolve()), a.run_id + '-evidence:/a4s-run-state/LocalityWorkload.jar'], timeout=120)
        command(['create', '--dry-run=server', '-f', str(out / 'deployment.yaml')])
        command(['create', '-f', str(out / 'deployment.yaml')])
        owned.append(('flinkdeployment', a.run_id))
        ready = False
        forced = False
        new_roster_time = None
        pre_checkpoint = None
        last_roster = None
        changes = []
        with (out / 'samples.jsonl').open('w') as samples:
            while time.monotonic() < deadline:
                follow_taskmanager_logs()
                if forward is None or forward.poll() is not None:
                    if command(['get', 'service', a.run_id + '-rest', '--ignore-not-found', '-o', 'name']).strip():
                        log = (out / 'port-forward.log').open('a')
                        forward = subprocess.Popen(k + ['port-forward', 'svc/' + a.run_id + '-rest', str(a.port) + ':8081'], stdout=log, stderr=subprocess.STDOUT)
                        log.close()
                try:
                    s = sample()
                    completed = s['checkpoints'].get('latest', {}).get('completed')
                    if s['job']['state'] == 'FINISHED':
                        if not ready:
                            raise RuntimeError('Job finished before startup qualification')
                        report['finished_epoch'] = time.time()
                        report['checkpoint_evidence'] = s['checkpoints']
                        samples.write(json.dumps(s) + '\n'); samples.flush()
                        break
                    if s['job']['state'] in ('FAILED', 'CANCELED', 'SUSPENDED'):
                        raise RuntimeError('Job terminal failure: ' + s['job']['state'])
                    if not ready:
                        if time.time() * 1000 >= release - 15000:
                            raise RuntimeError('Startup gate missed; release file remains absent')
                        if running(s, a.parallelism) and zero_sources(s) and completed and all(
                                v.get('appliedResourceProfile') for v in s['requirements'].values()) and set(s['requirements']) == set(s['vertices']):
                            if set(s['vertices']) != set(IDS[a.workload]):
                                raise RuntimeError('Stable UID/live graph mismatch; input remains gated')
                            source_ids, targets = classify(s)
                            if source_ids != [IDS[a.workload][0]] or targets != [IDS[a.workload][1]]:
                                raise RuntimeError('Unexpected source/state identities; input remains gated')
                            report['verified_vertex_ids'] = list(s['vertices'])
                            command(['exec', a.run_id + '-evidence', '--', 'touch', '/a4s-run-state/release'])
                            ready = True
                            report['startup_checkpoint'] = completed
                            report['startup_qualified_epoch'] = time.time()
                    if ready and a.mode == 'transition' and not forced and time.time() * 1000 >= release + a.force_after * 1000:
                        if not running(s, 1) or not completed or completed['trigger_timestamp'] < release:
                            raise RuntimeError('Cannot force without current running roster and post-release completed checkpoint')
                        _, joins = classify(s)
                        body = force_body(s['requirements'], joins[0], {vid: v['details']['parallelism'] for vid, v in s['vertices'].items()})
                        (out / 'justin-put.json').write_text(json.dumps(body, indent=2))
                        report['force_request_epoch'] = time.time()
                        report['force_response'] = api('/jobs/' + s['jid'] + '/justin', body)
                        report['force_ack_epoch'] = time.time()
                        pre_checkpoint = completed
                        report['pre_force_checkpoint'] = completed
                        forced = True
                    if forced and new_roster_time is None and running(s, 2):
                        new_roster_time = time.time()
                        report['new_roster_epoch'] = new_roster_time
                    if forced and new_roster_time and completed and completed.get('trigger_timestamp', 0) >= new_roster_time * 1000:
                        report['post_force_checkpoint'] = completed
                    if ready:
                        roster = {vid: {'parallelism': v['details']['parallelism'],
                            'profile': s['requirements'].get(vid, {}).get('appliedResourceProfile')}
                            for vid, v in s['vertices'].items()}
                        _, targets = classify(s)
                        current_p = s['vertices'][targets[0]]['details']['parallelism'] if len(targets) == 1 else -1
                        if all(v['profile'] for v in roster.values()) and running(s, current_p):
                            if last_roster is not None and roster != last_roster:
                                changes.append({'epoch': time.time(), 'before': last_roster, 'after': roster})
                                report['resource_changes'] = changes
                                new_roster_time = time.time()
                            last_roster = roster
                        if changes and new_roster_time and completed and completed.get('trigger_timestamp', 0) >= new_roster_time * 1000:
                            report['post_scale_checkpoint'] = completed
                except (urllib.error.URLError, TimeoutError, ConnectionError) as error:
                    s = {'timestamp_epoch': time.time(), 'error': str(error)}
                samples.write(json.dumps(s) + '\n'); samples.flush()
                if not ready and time.time() * 1000 >= release - 15000:
                    raise RuntimeError('Startup timeout; release file absent')
                time.sleep(3)
        if 'finished_epoch' not in report:
            raise RuntimeError('Run cutoff reached before sealed input drained and job finished')
        if a.mode == 'transition' and not (forced and report.get('post_force_checkpoint')):
            raise RuntimeError('Missing forced action/new roster/post-scale checkpoint')
        if changes and not report.get('post_scale_checkpoint'):
            raise RuntimeError('Missing checkpoint triggered after last applied resource change')
        command(['exec', a.run_id + '-evidence', '--', 'test', '-d', '/a4s-run-state/output'])
        command(['cp', a.run_id + '-evidence:/a4s-run-state/output', str(out / 'committed-output')], timeout=90)
        from oracle import verify, expected, expected_cache
        if a.workload == 'q5':
            from q5_oracle import expected
            rows = expected(a.rate, a.seconds, a.expanded_keys, a.window_seconds,
                            a.slide_seconds, a.high_rate, a.phase_seconds)
        elif a.access == 'cache':
            rows = expected_cache(a.rate, a.hot_seconds, a.expanded_seconds, a.hot_keys, a.expanded_keys)
        else:
            rows = expected(a.rate, a.seconds, a.phase_seconds, a.hot_keys, a.expanded_keys)
        stop_log_followers()
        receipt = source_restore_evidence(out, report.get('checkpoint_evidence', {}))
        report.update(receipt)
        terminal = orphan_terminal_evidence(s['job'], receipt) if a.allow_terminal_orphans else None
        report['output'] = verify(out / 'committed-output', rows, terminal, columns=4 if a.workload == 'q5' else 3)
        report['passed'] = report['output']['passed']
        if not report['passed']:
            raise RuntimeError('Committed output differs from independent oracle')
    except Exception as error:
        report['error'] = repr(error)
    finally:
        for label, arguments in [('pods', ['get', 'pods', '-l', 'a4s-run-id=' + a.run_id, '-o', 'json']),
                ('deployment', ['get', 'flinkdeployment', a.run_id, '-o', 'yaml']),
                ('events', ['get', 'events', '--field-selector', 'involvedObject.name=' + a.run_id, '-o', 'json']),
                ('jobmanager', ['logs', '-l', 'app=' + a.run_id + ',component=jobmanager', '--all-containers=true', '--tail=-1', '--prefix']),
                ('taskmanager', ['logs', '-l', 'app=' + a.run_id + ',component=taskmanager', '--all-containers=true', '--tail=-1', '--prefix'])]:
            try:
                (out / (label + '.txt')).write_text(command(arguments, timeout=30, check=False))
            except Exception as error:
                report['collection_error_' + label] = repr(error)
        stop_log_followers()
        if (a.mode == 'transition' or report.get('resource_changes')) and report.get('passed'):
            receipt = source_restore_evidence(out, report.get('checkpoint_evidence', {}))
            report.update(receipt)
            if not receipt['source_restore_verified'] or receipt['restored_checkpoint_id'] is None:
                report['passed'] = False
                report['error'] = 'Missing/mismatched source offset receipts for restored checkpoint'
        # Preserve partial committed output even when a gate fails.
        if ('pod', a.run_id + '-evidence') in owned and not (out / 'committed-output').exists():
            try:
                command(['cp', a.run_id + '-evidence:/a4s-run-state/output', str(out / 'partial-output')], timeout=60, check=False)
            except Exception as error:
                report['partial_output_error'] = repr(error)
        for kind, name in reversed(owned):
            try:
                command(['delete', kind, name, '--timeout=45s'], timeout=50)
            except Exception as error:
                report['cleanup_error_' + kind] = repr(error)
        if forward:
            forward.terminate()
        (out / 'result.json').write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))
    raise SystemExit(0 if report['passed'] else 1)


if __name__ == '__main__':
    main()
