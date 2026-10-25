#!/usr/bin/env python3
"""Exercise the actual local control commands and HTTP lifecycle, no mocks."""
import argparse
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import urllib.request


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--valled', type=Path, required=True)
    parser.add_argument('--vworker', type=Path, required=True)
    parser.add_argument('--hello', type=Path, required=True)
    parser.add_argument('--report', type=Path)
    args = parser.parse_args()
    valled, worker, hello = (str(p.resolve(strict=True)) for p in (args.valled, args.vworker, args.hello))
    source = Path(__file__).resolve().parents[1] / 'examples/local-hello.val'
    events = []
    http = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def run(command, *, expect=True):
        result = subprocess.run(command, text=True, capture_output=True, timeout=50)
        events.append({'command': command, 'exit_code': result.returncode,
                       'stdout': result.stdout, 'stderr': result.stderr})
        if expect and result.returncode:
            raise AssertionError(f'{command} failed: {result.stderr}')
        if not expect:
            assert result.returncode != 0, f'expected rejection: {command}'
            return result
        return json.loads(result.stdout)

    def get(port, path):
        with http.open(f'http://127.0.0.1:{port}{path}', timeout=2) as response:
            return json.load(response)

    with tempfile.TemporaryDirectory(prefix='valle-local-') as directory:
        root = Path(directory)
        state = root / 'state'
        with socket.socket() as listener:
            listener.bind(('127.0.0.1', 0))
            port = listener.getsockname()[1]
        artifact = run([hello, 'artifact', '--port', str(port)])
        artifact_file = root / 'artifact.json'
        artifact_file.write_text(json.dumps(artifact))
        deploy = [valled, 'local', 'deploy', '--file', str(source), '--artifact', str(artifact_file),
                  '--worker', worker, '--state-dir', str(state)]
        stop = [valled, 'local', 'stop', '--state-dir', str(state)]
        status = [valled, 'local', 'status', '--state-dir', str(state)]
        try:
            # Integrity validation must fail before a revision or process exists.
            bad = dict(artifact)
            bad['digest'] = dict(artifact['digest'], hex='0' * 64)
            artifact_file.write_text(json.dumps(bad))
            run(deploy, expect=False)
            assert not (state / 'current.json').exists()
            artifact_file.write_text(json.dumps(artifact))
            first = run(deploy)
            assert first['ready'] and first['state'] == 'running'
            assert get(port, '/') == {'message': 'Hello from Sact', 'deployment_id': first['deployment_id']}
            assert get(port, '/health/ready')['deployment_id'] == first['deployment_id']
            assert run(status)['child_pid'] == first['child_pid']
            run(deploy, expect=False)  # duplicate control must not replace a live child
            stopped = run(stop)
            assert stopped['state'] == 'stopped' and not stopped['ready']
            assert run(stop)['state'] == 'stopped'  # idempotent stop
            try:
                get(port, '/health/live')
            except (OSError, urllib.error.URLError):
                pass
            else:
                raise AssertionError('service still answering after stop')
            second = run(deploy)
            assert second['deployment_id'] != first['deployment_id']
            assert get(port, '/')['deployment_id'] == second['deployment_id']
            assert second['child_pid'] != first['child_pid']
            # A real child crash must become failed, not a stale healthy record.
            os.kill(second['child_pid'], 9)
            deadline = time.monotonic() + 8
            while True:
                observed = run(status)
                if observed['state'] == 'failed':
                    break
                assert time.monotonic() < deadline, observed
                time.sleep(0.2)
            assert not observed['ready'] and observed['child_pid'] is None
            third = run(deploy)
            assert third['ready'] and third['deployment_id'] != second['deployment_id']
            assert run(stop)['state'] == 'stopped'
            # An occupied port cannot satisfy readiness or be killed by cleanup.
            with socket.socket() as occupied:
                occupied.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                occupied.bind(('127.0.0.1', port))
                occupied.listen()
                run(deploy, expect=False)
                assert occupied.getsockname()[1] == port
            # Startup failures remain inspectable and do not prevent a fresh revision.
            assert run(status)['state'] == 'failed'
            assert run(deploy)['ready']
            assert run(stop)['state'] == 'stopped'
            report = {'passed': True, 'checks': ['digest rejection', 'deploy and real HTTP greeting',
                'identity-aware readiness', 'live status', 'duplicate deploy rejection',
                'graceful stop and closed listener', 'idempotent stop', 'new revision on redeploy',
                'child crash becomes failed', 'redeploy after failure', 'occupied port rejection', 'redeploy after startup failure'],
                'events': events}
        finally:
            subprocess.run(stop, text=True, capture_output=True, timeout=45)
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps({key: value for key, value in report.items() if key != 'events'}, indent=2))


if __name__ == '__main__':
    main()
