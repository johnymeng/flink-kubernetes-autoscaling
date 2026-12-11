#!/usr/bin/env python3
"""Azure single-node Q8 calibration/adaptive estimator trial. Never manages Azure VM lifecycle."""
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
from qualify_adaptive_actions import ActionTracker

HERE = Path(__file__).resolve().parent
# StreamGraphHasherV2: Guava murmur3_128(seed=0) of UTF-8 transformation UIDs.
SOURCE_VERTEX_IDS = {'e5dc3261a4de71d5506237dae352fa0c', 'd5c42c53fc79853c32063f2a0f754f1e'}


def copy_committed_output(command, run_id, out, attempts=3):
    """Retry failed streams without mixing partial output with the successful copy."""
    destination = out / 'committed-output'
    errors = []
    for index in range(1, attempts + 1):
        candidate = out / f'committed-output-attempt-{index}'
        if candidate.exists() or destination.exists():
            raise FileExistsError('Output copy destination already exists')
        try:
            command(['cp', run_id + '-evidence:/a4s-run-state/output', str(candidate)], timeout=180)
            candidate.rename(destination)
            return
        except (RuntimeError, subprocess.TimeoutExpired) as error:
            errors.append(str(error))
    raise RuntimeError('All output copy attempts failed: ' + '; '.join(errors))


def manifest(a, release):
    root = '/a4s-run-state'
    config = {
        'taskmanager.numberOfTaskSlots': '7', 'taskmanager.cpu.cores': '3',
        'taskmanager.memory.managed.size': a.managed_memory,
        'state.backend': 'rocksdb', 'state.backend.rocksdb.memory.managed': 'true',
        'state.backend.rocksdb.a4s.mrc-estimator': a.estimator,
        'state.backend.rocksdb.metrics.stack-distance-histogram': 'true',
        'jobmanager.scheduler': 'adaptive', 'pipeline.max-parallelism': '24',
        'job.autoscaler.enabled': 'false', 'job.autoscaler.scaling.enabled': 'false',
        'kubernetes.operator.job.upgrade.inplace-scaling.enabled': 'true',
        'execution.checkpointing.interval': f'{a.checkpoint_seconds}s',
        'high-availability': 'org.apache.flink.kubernetes.highavailability.KubernetesHaServicesFactory',
        'high-availability.storageDir': f'file://{root}/ha',
        'state.checkpoints.dir': f'file://{root}/checkpoints',
        'state.savepoints.dir': f'file://{root}/savepoints',
    }
    for metric_name in ('block-cache-capacity', 'block-cache-usage', 'cur-size-all-mem-tables',
            'cur-size-active-mem-table', 'live-sst-files-size', 'bytes-read', 'bytes-written',
            'num-running-flushes', 'mem-table-flush-pending', 'block-cache-hit', 'block-cache-miss'):
        config['state.backend.rocksdb.metrics.' + metric_name] = 'true'
    adaptive = a.mode == 'adaptive'
    config.update({
        'job.autoscaler.enabled': 'true' if adaptive else 'false',
        'job.autoscaler.scaling.enabled': 'true' if adaptive else 'false',
        'job.autoscaler.justin.enabled': 'true', 'job.autoscaler.a4s.enabled': 'true',
        'job.autoscaler.metrics.window': '3m', 'job.autoscaler.stabilization.interval': '2m',
        'job.autoscaler.scale-down.interval': '1h', 'job.autoscaler.target.utilization': '0.7',
        'job.autoscaler.target.utilization.boundary': '0.1',
        'job.autoscaler.a4s.memory-base.mb': str(a.memory_base_mb),
        'job.autoscaler.vertex.max-parallelism': '2', 'job.autoscaler.quota.cpu': '3',
        'job.autoscaler.vertex.exclude.ids': ';'.join(sorted(SOURCE_VERTEX_IDS)),
        'job.autoscaler.a4s.cache-metrics.exempt-vertices': ';'.join(sorted(SOURCE_VERTEX_IDS)),
    })
    mount = {'name': 'state', 'mountPath': root}
    volume = {'name': 'state', 'hostPath': {'path': a.host_root + '/' + a.run_id, 'type': 'DirectoryOrCreate'}}
    pod = {'nodeSelector': {'kubernetes.io/hostname': a.node}, 'containers': [{
        'name': 'flink-main-container', 'volumeMounts': [mount], 'env': [
            {'name': 'FLINK_Q8_RELEASE_GATE_PATH', 'value': root + '/release'},
            {'name': 'FLINK_Q8_REPORT_PENDING_RECORDS', 'value': '1'}]}], 'volumes': [volume]}
    args = ['--p-person-source', '2', '--p-auction-source', '2', '--p-window', str(a.parallelism),
            '--q8-input-plan', a.plan, '--q8-release-epoch-ms', str(release),
            '--window-size', str(a.window_seconds), '--output-path', f'file://{root}/output']
    deployment = {'apiVersion': 'flink.apache.org/v1beta1', 'kind': 'FlinkDeployment',
        'metadata': {'name': a.run_id, 'namespace': a.namespace, 'labels': {'a4s-run-id': a.run_id}},
        'spec': {'image': a.image, 'imagePullPolicy': 'IfNotPresent', 'flinkVersion': 'v1_18',
            'serviceAccount': a.service_account, 'flinkConfiguration': config,
            'jobManager': {'resource': {'cpu': 0.5, 'memory': '1600m'}},
            'taskManager': {'resource': {'cpu': 3, 'memory': '3200m'}},
            'podTemplate': {'spec': pod},
            'job': {'jarURI': a.jar_uri, 'entryClass': 'be.uclouvain.gepiciad.nexmark.Query8',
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
    sources = [vid for vid, v in vertices.items() if 'Custom Source:' in v['name']]
    joins = [vid for vid, v in vertices.items() if 'TumblingEventTimeWindows' in v['name']]
    return sources, joins


def running(sample, p):
    sources, joins = classify(sample)
    if len(sources) != 2 or len(joins) != 1 or len(sample['vertices']) != 3:
        return False
    for vid in sources + joins:
        subs = sample['vertices'][vid]['details'].get('subtasks', [])
        expected = 2 if vid in sources else p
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
    return len(values) == 4 and all(v == 0 for v in values)


def terminal_result(fetch, result, last_checkpoints):
    """Archived terminal jobs have no JobMaster; never query Justin for them."""
    if result['job'].get('state') not in ('FINISHED', 'FAILED', 'CANCELED', 'SUSPENDED'):
        return False
    result['requirements'] = {}
    try:
        result['checkpoints'] = fetch('/jobs/' + result['jid'] + '/checkpoints')
    except urllib.error.URLError as error:
        result['checkpoints'] = last_checkpoints
        result['terminal_checkpoint_fetch_error'] = str(error)
    return True


def source_restore_evidence(directory, checkpoint_evidence, checkpoint_id_override=None):
    restored = checkpoint_evidence.get('latest', {}).get('restored')
    checkpoint_id = checkpoint_id_override if checkpoint_id_override is not None else (restored.get('id') if restored else None)
    if checkpoint_id is None:
        return {'source_restore_verified': True, 'restored_checkpoint_id': None, 'source_restore_scope': 'no restoration observed'}
    text = ''.join(path.read_text(errors='replace') for path in (directory / 'live-logs').glob('taskmanager-*.log'))
    if not text and (directory / 'taskmanager.txt').exists():
        text = (directory / 'taskmanager.txt').read_text()
    records = re.findall(r'Q8_INPUT_OFFSET action=(\w+) source=(\w+) partition=(\d+) parallelism=(\d+) checkpoint=(-?\d+) next=(\d+)', text)
    snapshots = {(src, int(part), int(cp)): int(offset) for action, src, part, parallel, cp, offset in records if action == 'snapshot' and parallel == '2'}
    restores = {(src, int(part)): int(offset) for action, src, part, parallel, cp, offset in records if action == 'restore' and parallel == '2' and int(cp) == checkpoint_id}
    expected = {(src, part) for src in ('Persons', 'Auctions') for part in (0, 1)}
    valid = set(restores) == expected and all(snapshots.get((src, part, checkpoint_id)) == offset for (src, part), offset in restores.items())
    return {'source_restore_verified': valid, 'restored_checkpoint_id': checkpoint_id,
        'source_restore_offsets': {src + '/' + str(part): value for (src, part), value in restores.items()}}


def qualify_restorations(directory, checkpoint_evidence, action_report):
    log_text = ''.join(path.read_text(errors='replace') for path in (directory / 'live-logs').glob('taskmanager-*.log'))
    checkpoint_ids = set(action_report['observed_restored_checkpoint_ids'])
    checkpoint_ids.update(int(cp) for cp in re.findall(r'Q8_INPUT_OFFSET action=restore source=\w+ partition=\d+ parallelism=2 checkpoint=(\d+)', log_text))
    receipts = [source_restore_evidence(directory, checkpoint_evidence, cp) for cp in sorted(checkpoint_ids)]
    restoration_required = action_report['restoration_required'] or bool(checkpoint_ids)
    verified = all(item['source_restore_verified'] for item in receipts) and (bool(receipts) or not restoration_required)
    return {'source_restore_verified': verified, 'restored_checkpoint_id': max(checkpoint_ids) if checkpoint_ids else None,
        'source_restoration_required': restoration_required, 'all_source_restore_receipts': receipts}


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
    p.add_argument('--mode', choices=['calibration', 'adaptive'], required=True)
    p.add_argument('--estimator', choices=['shards', 'quickmrc'], default='shards')
    p.add_argument('--plan', required=True)
    p.add_argument('--parallelism', type=int, choices=[1, 2], default=1)
    p.add_argument('--window-seconds', type=int, default=10)
    p.add_argument('--checkpoint-seconds', type=int, default=10)
    p.add_argument('--operator-namespace', default=None)
    p.add_argument('--operator-selector', default='app.kubernetes.io/name=flink-kubernetes-operator')
    p.add_argument('--startup-seconds', type=int, default=180)
    p.add_argument('--timeout-seconds', type=int, default=900)
    p.add_argument('--port', type=int, default=18087)
    p.add_argument('--memory-base-mb', type=int, default=128, help='Common managed-memory reservation added by executor; not a calibrated cache conversion')
    p.add_argument('--managed-memory', default='1024m')
    p.add_argument('--host-root', default='/var/lib/a4s-runs')
    p.add_argument('--service-account', default='flink')
    p.add_argument('--helper-image', default='busybox:1.36')
    p.add_argument('--jar-uri', default='local:///a4s-run-state/Query8.jar')
    p.add_argument('--workload-jar', type=Path, default=HERE / 'workload/target/Query8.jar')
    p.add_argument('--oracle-tools-jar', type=Path, default=HERE / 'tools/target/q8-oracle-tools.jar', help='Bounded oracle tools JAR; does not replace workload artifact')
    p.add_argument('--oracle-jar', type=Path, default=HERE / 'workload/target/Query8.jar')
    p.add_argument('--output-dir', type=Path, required=True)
    p.add_argument('--allow-terminal-orphans', action='store_true', help='Qualify covered canceled-writer temporary files only after sealed FINISHED and verified restore; never commit/delete them')
    p.add_argument('--dry-run', action='store_true')
    a = p.parse_args()
    if a.checkpoint_seconds < 1:
        p.error('checkpoint-seconds must be positive')
    if not a.oracle_tools_jar.is_file():
        p.error('bounded oracle tools JAR missing; build experiments/shards-comparison/tools first')
    if not re.fullmatch(r'[a-z][a-z0-9-]{0,44}', a.run_id):
        p.error('run-id must be a fresh DNS label up to 45 characters')
    if not a.host_root.startswith('/') or '..' in a.host_root.split('/'):
        p.error('host-root must be an absolute normalized directory')
    stages = [list(map(int, stage.split(':'))) for stage in a.plan.split(',')]
    if any(len(s) != 3 or s[0] <= 0 or min(s[1:]) < 0 for s in stages):
        p.error('invalid sealed input plan')
    duration = sum(s[0] for s in stages)
    if a.startup_seconds < 60 or a.timeout_seconds <= a.startup_seconds + duration + 30:
        p.error('allow >=60s startup and >30s drain beyond sealed input')
    if a.memory_base_mb < 128:
        p.error('Comparison reserve must be >=128 MiB until separately validated')
    a.output_dir.mkdir(parents=True, exist_ok=False)
    release = int((time.time() + a.startup_seconds) * 1000)
    deployment, helper = manifest(a, release)
    out = a.output_dir.resolve()
    snapshot = out / 'source-snapshot'
    snapshot.mkdir()
    source_files = [Path(__file__).resolve(), HERE / 'qualify_adaptive_actions.py', HERE / 'verify_output.py', HERE / 'verify_output_external.py', HERE / 'workload/pom.xml'] + list((HERE / 'workload/src').rglob('*.java'))
    if a.oracle_tools_jar:
        source_files += list((HERE / 'tools/src').rglob('*.java')) + [HERE / 'tools/build.sh']
    hashes = {}
    for source in source_files:
        target = snapshot / source.relative_to(HERE)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
        hashes[str(source.relative_to(HERE))] = hashlib.sha256(source.read_bytes()).hexdigest()
    for label, artifact in [('workload_jar', a.workload_jar), ('oracle_jar', a.oracle_jar)]:
        hashes[label] = hashlib.sha256(artifact.read_bytes()).hexdigest()
    if a.oracle_tools_jar:
        hashes['oracle_tools_jar'] = hashlib.sha256(a.oracle_tools_jar.read_bytes()).hexdigest()
    if hashes['workload_jar'] != hashes['oracle_jar']:
        raise RuntimeError('Oracle and deployed workload must use identical artifact bytes')
    (out / 'artifact-sha256.json').write_text(json.dumps(hashes, indent=2))
    (out / 'deployment.yaml').write_text(yaml.safe_dump(deployment, sort_keys=False))
    (out / 'helper.yaml').write_text(yaml.safe_dump(helper, sort_keys=False))
    (out / 'protocol.json').write_text(json.dumps({**vars(a), 'oracle_jar': str(a.oracle_jar), 'workload_jar': str(a.workload_jar), 'oracle_tools_jar': str(a.oracle_tools_jar) if a.oracle_tools_jar else None,
        'output_dir': str(out), 'release_epoch_ms': release,
        'storage_scope': 'single-node hostPath; survives task recreation, not VM loss',
        'qualification': 'calibration or adaptive Q8 trial; retain failures and deferred actions'}, indent=2))
    if a.dry_run:
        print(out / 'deployment.yaml')
        return
    k = ['kubectl', '--kubeconfig', a.kubeconfig, '--context', a.context, '-n', a.namespace]
    forward = None
    log_streams = {}
    log_handles = []
    last_checkpoints = {}
    tracker = ActionTracker()
    owned = []
    report = {'passed': False, 'memory_base_mb': a.memory_base_mb,
        'memory_reservation_semantics': 'Common executor reservation added to selected curve memory and subtracted from heuristic search budget; not a calibrated cache conversion',
        'reserve_activation': 'applies to each eligible A4S decision; requested/applied profiles and operator logs retained'}
    deadline = time.monotonic() + a.timeout_seconds

    def command(args, timeout=20, check=True):
        r = subprocess.run(k + args, capture_output=True, text=True, timeout=timeout)
        with (out / 'commands.jsonl').open('a') as f:
            f.write(json.dumps({'time': time.time(), 'args': args, 'returncode': r.returncode,
                                'stdout': r.stdout, 'stderr': r.stderr}) + '\n')
        if check and r.returncode:
            raise RuntimeError('kubectl failed: ' + ' '.join(args) + ': ' + r.stderr)
        return r.stdout

    def api(path, body=None):
        req = urllib.request.Request('http://127.0.0.1:' + str(a.port) + path,
            data=None if body is None else json.dumps(body).encode(),
            headers={'Content-Type': 'application/json'}, method='GET' if body is None else 'PUT')
        with urllib.request.urlopen(req, timeout=3) as response:
            data = response.read()
            return json.loads(data) if data else {}

    def stop_log_streams():
        for process in log_streams.values():
            if process.poll() is None:
                process.terminate()
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()
        for handle in log_handles:
            handle.close()

    def collect_live_logs():
        pods = json.loads(command(['get', 'pods', '-l', 'app=' + a.run_id, '-o', 'json']))
        folder = out / 'live-logs'
        folder.mkdir(exist_ok=True)
        for pod in pods.get('items', []):
            name = pod['metadata']['name']
            component = pod['metadata'].get('labels', {}).get('component')
            if component not in ('taskmanager', 'jobmanager'):
                continue
            previous = log_streams.get(name)
            if previous is None or previous.poll() is not None:
                handle = (folder / (component + '-' + name + '.log')).open('a')
                log_handles.append(handle)
                log_streams[name] = subprocess.Popen(k + ['logs', '-f', name, '--all-containers=true', '--prefix'], stdout=handle, stderr=subprocess.STDOUT)

    def sample():
        nonlocal last_checkpoints
        result = {'timestamp_epoch': time.time(), 'vertices': {}}
        overview = api('/jobs/overview')
        jobs = [j for j in overview.get('jobs', []) if j['name'] == 'Nexmark Query8']
        if len(jobs) > 1:
            raise RuntimeError('Ambiguous Q8 job roster')
        if not jobs:
            raise urllib.error.URLError('Waiting for one Q8 job')
        jid = jobs[0]['jid']
        result['jid'] = jid
        result['job'] = api('/jobs/' + jid)
        if terminal_result(api, result, last_checkpoints):
            return result
        result['requirements'] = api('/jobs/' + jid + '/justin?include-applied-profile=true')
        result['checkpoints'] = api('/jobs/' + jid + '/checkpoints')
        last_checkpoints = result['checkpoints']
        result['taskmanagers'] = api('/taskmanagers')
        result['deployment'] = json.loads(command(['get', 'flinkdeployment', a.run_id, '-o', 'json']))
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
            if 'TumblingEventTimeWindows' in vertex['name']:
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
        command(['cp', str(a.workload_jar.resolve()), a.run_id + '-evidence:/a4s-run-state/Query8.jar'], timeout=120)
        command(['create', '--dry-run=server', '-f', str(out / 'deployment.yaml')])
        command(['create', '-f', str(out / 'deployment.yaml')])
        owned.append(('flinkdeployment', a.run_id))
        ready = False
        last_applied = None
        report['applied_resource_changes'] = []
        report['attempt_roster_changes'] = []
        last_roster = None
        with (out / 'samples.jsonl').open('w') as samples:
            while time.monotonic() < deadline:
                if forward is None or forward.poll() is not None:
                    if command(['get', 'service', a.run_id + '-rest', '--ignore-not-found', '-o', 'name']).strip():
                        log = (out / 'port-forward.log').open('a')
                        forward = subprocess.Popen(k + ['port-forward', 'svc/' + a.run_id + '-rest', str(a.port) + ':8081'], stdout=log, stderr=subprocess.STDOUT)
                        log.close()
                try:
                    collect_live_logs()
                    s = sample()
                    if ready:
                        tracker.observe(s)
                    if s['job']['state'] == 'FINISHED':
                        report['finished_epoch'] = time.time()
                        report['checkpoint_evidence'] = s['checkpoints']
                        samples.write(json.dumps(s) + '\n'); samples.flush()
                        break
                    if s['job']['state'] in ('FAILED', 'CANCELED', 'SUSPENDED'):
                        raise RuntimeError('Job terminal failure: ' + s['job']['state'])
                    applied = {vid: requirement.get('appliedResourceProfile') for vid, requirement in s['requirements'].items()}
                    roster = {vid: [(sub['subtask'], sub['attempt']) for sub in v['subtasks']] for vid, v in s['vertices'].items()}
                    if applied != last_applied:
                        if last_applied is not None:
                            report['applied_resource_changes'].append({'timestamp_epoch': s['timestamp_epoch'], 'profiles': applied})
                        last_applied = applied
                    if roster != last_roster:
                        if last_roster is not None:
                            report['attempt_roster_changes'].append({'timestamp_epoch': s['timestamp_epoch'], 'roster': roster})
                        last_roster = roster
                    completed = s['checkpoints'].get('latest', {}).get('completed')
                    if not ready:
                        if time.time() * 1000 >= release - 15000:
                            raise RuntimeError('Startup gate missed; release file remains absent')
                        if set(classify(s)[0]) != SOURCE_VERTEX_IDS and classify(s)[0]:
                            raise RuntimeError('Runtime source IDs differ from excluded stable UIDs')
                        if running(s, a.parallelism) and zero_sources(s) and completed and all(
                                v.get('appliedResourceProfile') for v in s['requirements'].values()) and set(s['requirements']) == set(s['vertices']):
                            command(['exec', a.run_id + '-evidence', '--', 'touch', '/a4s-run-state/release'])
                            ready = True
                            tracker.start(s)
                            report['startup_checkpoint'] = completed
                            report['startup_qualified_epoch'] = time.time()
                except (urllib.error.URLError, TimeoutError, ConnectionError) as error:
                    s = {'timestamp_epoch': time.time(), 'error': str(error)}
                samples.write(json.dumps(s) + '\n'); samples.flush()
                if not ready and time.time() * 1000 >= release - 15000:
                    raise RuntimeError('Startup timeout; release file absent')
                time.sleep(3)
        if 'finished_epoch' not in report:
            raise RuntimeError('Run cutoff reached before sealed input drained and job finished')
        final_completed = report.get('checkpoint_evidence', {}).get('latest', {}).get('completed', {})
        if final_completed.get('trigger_timestamp', 0) <= release:
            raise RuntimeError('No completed post-release checkpoint')
        command(['exec', a.run_id + '-evidence', '--', 'test', '-d', '/a4s-run-state/output'])
        copy_committed_output(command, a.run_id, out)
        oracle_classpath = str(a.oracle_jar.resolve())
        oracle_class = 'be.uclouvain.gepiciad.sources.Q8Oracle'
        if a.oracle_tools_jar:
            oracle_classpath = str(a.oracle_tools_jar.resolve()) + ':' + oracle_classpath
            oracle_class = 'be.uclouvain.gepiciad.sources.Q8BoundedOracle'
        subprocess.run(['java', '-Xmx512m', '-cp', oracle_classpath, oracle_class,
            a.plan, '2', '2', str(a.window_seconds), str(out / 'expected.tsv')], check=True, timeout=90)
        from verify_output_external import verify
        stop_log_streams()
        action_report = tracker.report()
        report['actuation_qualification'] = action_report
        receipt = qualify_restorations(out, report.get('checkpoint_evidence', {}), action_report)
        verified = receipt['source_restore_verified']
        report.update(receipt)
        terminal_evidence = orphan_terminal_evidence(s['job'], receipt) if a.allow_terminal_orphans else None
        report['output'] = verify(out / 'expected.tsv', out / 'committed-output', terminal_evidence)
        report['passed'] = report['output']['passed'] and verified and action_report['all_observed_actions_qualified'] and not action_report['unsupported_job_id_changes']
        if not report['passed']:
            raise RuntimeError('Output/action/restoration qualification failed; inspect output and actuation_qualification receipts')
    except Exception as error:
        report['error'] = repr(error)
    finally:
        for label, arguments in [('pods', ['get', 'pods', '-l', 'a4s-run-id=' + a.run_id, '-o', 'json']),
                ('deployment', ['get', 'flinkdeployment', a.run_id, '-o', 'yaml']),
                ('events', ['get', 'events', '--field-selector', 'involvedObject.name=' + a.run_id, '-o', 'json']),
                ('jobmanager', ['logs', '-l', 'app=' + a.run_id + ',component=jobmanager', '--all-containers=true', '--tail=-1', '--prefix']),
                ('operator', ['logs', '-n', a.operator_namespace or a.namespace, '-l', a.operator_selector, '--all-containers=true', '--tail=-1', '--prefix']),
                ('taskmanager', ['logs', '-l', 'app=' + a.run_id + ',component=taskmanager', '--all-containers=true', '--tail=-1', '--prefix'])]:
            try:
                (out / (label + '.txt')).write_text(command(arguments, timeout=30, check=False))
            except Exception as error:
                report['collection_error_' + label] = repr(error)
        stop_log_streams()
        report['actuation_qualification'] = tracker.report()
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
