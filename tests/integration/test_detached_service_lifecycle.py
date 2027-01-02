"""Actual concurrent CLI starts, disposable state, no Server or provider work."""
from __future__ import annotations

import json
import os
import subprocess
import sys

import pytest

REFUSED = 'refused an independent daemon'


def test_concurrent_cli_start_reuse_restart_and_drain_keep_one_owner(tmp_path):
    root = tmp_path / 'isolated connector'
    env = {key: value for key, value in os.environ.items() if key.upper() in {
        'SYSTEMROOT', 'WINDIR', 'COMSPEC', 'TEMP', 'TMP', 'USERPROFILE',
        'LOCALAPPDATA', 'APPDATA', 'PATH', 'LANG', 'LC_ALL', 'HOME'}}
    env['API_KEY_SENTINEL'] = 'must-not-be-copied'
    base = [sys.executable, '-I', '-m', 'okto_nexus_connector.cli.main', '--state-dir', str(root), 'daemon']
    def invoke(action, *extra):
        result = subprocess.run([*base, action, '--json', *extra], cwd=tmp_path, env=env,
            capture_output=True, text=True, timeout=70)
        if os.name == 'nt' and REFUSED in result.stdout:
            pytest.skip('The Windows runner prohibits independent Job Object breakaway')
        assert result.returncode == 0, (result.stdout, result.stderr)
        return json.loads(result.stdout)
    assert invoke('status')['state'] == 'stopped'
    assert not root.exists()
    from okto_nexus_connector.platform.service_context import LAUNCH, digest, write_document
    from okto_nexus_connector.platform.service_identity import service_instance_id
    (root / 'run').mkdir(parents=True)
    interrupted = {'revision': 1, 'instance_id': service_instance_id(root),
        'token': 'interrupted-token', 'state': 'pending', 'pid': None}
    write_document(root / 'run' / LAUNCH, interrupted)
    recovered = invoke('recover-start', '--expected-revision', digest(interrupted))
    assert recovered['recovered'] and not (root / 'state.json').exists()
    launchers, stopped = [], False
    try:
        for _ in range(3):
            launchers.append(subprocess.Popen([*base, 'start', '--json'], cwd=tmp_path, env=env,
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True))
        outputs = [launcher.communicate(timeout=60) for launcher in launchers]
        # One launcher receives the refusal. The others see its failed launch.
        if os.name == 'nt' and any(REFUSED in out for out, _ in outputs):
            pytest.skip('The Windows runner prohibits independent Job Object breakaway')
        results = []
        for launcher, (out, err) in zip(launchers, outputs):
            assert launcher.returncode == 0, (out, err)
            results.append(json.loads(out))
        assert len({value['generation'] for value in results}) == 1
        assert len({value['pid'] for value in results}) == 1
        assert sum(value['started'] for value in results) == 1
        assert all(value['supervisor'] == 'detached' and value['state'] == 'ready' for value in results)
        initial = results[0]
        assert invoke('status')['generation'] == initial['generation']
        assert invoke('start')['generation'] == initial['generation']
        late = subprocess.run([sys.executable, '-I', '-m', 'okto_nexus_connector.daemon.service_process',
            '--state-dir', str(root), '--token', interrupted['token']], cwd=tmp_path, env=env,
            capture_output=True, text=True, timeout=20)
        assert late.returncode == 2, (late.stdout, late.stderr)
        assert invoke('status')['generation'] == initial['generation']
        assert 'must-not-be-copied' not in (root / 'service-context.json').read_text(encoding='utf-8')
        restarted = invoke('restart')
        assert restarted['generation'] != initial['generation']
        shutdown = invoke('stop')
        assert shutdown['shutdown_outcome'] == 'drained'
        receipt = json.loads((root / 'run' / 'shutdown.json').read_text(encoding='utf-8'))
        assert receipt['generation'] == restarted['generation']
        run_marker = json.loads((root / 'service-run.json').read_text(encoding='utf-8'))
        assert run_marker['state'] == 'drained' and run_marker['generation'] == restarted['generation']
        assert run_marker['instance_id'] == restarted['instance_id']
        stopped = True
        assert invoke('status')['state'] == 'stopped'
        assert (root / 'state.json').exists()
        assert (root / 'logs' / 'daemon.log').exists()
    finally:
        for launcher in launchers:
            if launcher.poll() is None:
                launcher.communicate(timeout=60)
        if not stopped:
            subprocess.run([*base, 'stop', '--json'], cwd=tmp_path, env=env,
                capture_output=True, text=True, timeout=70)


def _environment_of(pid):
    """Ask the system. Return only the names of this test, so that a failure shows nothing else."""
    try:
        with open(f'/proc/{pid}/environ', encoding='utf-8') as stream:
            items = stream.read().split('\0')
    except FileNotFoundError:  # macOS
        items = subprocess.run(['ps', '-E', '-ww', '-o', 'command=', '-p', str(pid)],
            capture_output=True, text=True, timeout=10, check=False).stdout.split()
    found = dict(item.split('=', 1) for item in items if '=' in item)
    return {key: found.get(key) for key in ('USER', 'LOGNAME', 'SHELL', 'TMPDIR', 'SSH_AUTH_SOCK', 'ANTHROPIC_API_KEY', 'BASH_ENV')}


@pytest.mark.skipif(os.name == 'nt', reason='Windows has no account name or login session in these variables')
def test_a_started_daemon_has_the_user_and_the_session_of_its_start(tmp_path):
    import pwd
    user = pwd.getpwuid(os.geteuid()).pw_name
    root = tmp_path / 'state'
    caller = {**{key: os.environ[key] for key in ('PATH', 'HOME', 'LANG') if key in os.environ}, 'USER': 'somebody-else',
        'SHELL': '/bin/sh', 'OKTO_NEXUS_CONNECTOR_VAULT': 'file', 'ANTHROPIC_API_KEY': 'test-only', 'BASH_ENV': '/hook'}

    def daemon(action, session):
        folder = tmp_path / session
        folder.mkdir(exist_ok=True)
        result = subprocess.run([sys.executable, '-I', '-m', 'okto_nexus_connector.cli.main', '--state-dir', str(root),
            'daemon', action, '--json'], cwd=tmp_path, capture_output=True, text=True, timeout=70,
            env={**caller, 'TMPDIR': str(folder), 'SSH_AUTH_SOCK': str(folder / 'agent')})
        assert result.returncode == 0, (result.stdout, result.stderr)
        return json.loads(result.stdout)

    def expected(session):
        return {'USER': user, 'LOGNAME': user, 'SHELL': '/bin/sh', 'TMPDIR': str(tmp_path / session),
            'SSH_AUTH_SOCK': str(tmp_path / session / 'agent'), 'ANTHROPIC_API_KEY': None, 'BASH_ENV': None}

    try:
        started = daemon('start', 'first')
        assert _environment_of(started['pid']) == expected('first')
        saved = (root / 'service-context.json').read_bytes()
        assert not {*expected('first')} & json.loads(saved)['environment'].keys()
        restarted = daemon('restart', 'second')
        assert restarted['pid'] != started['pid']
        assert _environment_of(restarted['pid']) == expected('second')
        assert (root / 'service-context.json').read_bytes() == saved
    finally:
        if root.exists():
            daemon('stop', 'second')
