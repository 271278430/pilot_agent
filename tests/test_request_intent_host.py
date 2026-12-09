"""Adversarial scripted model over the installed native tool admission pipeline."""
import json
import os
import socket
import sqlite3
import subprocess
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

import httpx

from pilot_collab.store import Database
from pilot_host.bridge import HostDomain
from pilot_host.cli import composition
from pilot_infra.presets import ROLE_PROMPTS
from repopilot.harness import dsh_executable
from repopilot.mock_model import ScriptedModel
from tests.intent_fixture import with_intent_fixture
from tests.test_pilot_infra import plan, setup


def test_first_infra_view_and_settlement_are_independent_of_the_application_store(tmp_path):
    setup(tmp_path)
    operations = ('infra-view', 'infra-asset-monitor', 'infra-view', 'infra-authority-reconcile')
    ready = threading.Barrier(len(operations))

    def call(operation):
        ready.wait(timeout=10)
        return HostDomain(tmp_path).call(operation, 'new-session', 'owner', {})

    with ThreadPoolExecutor(max_workers=len(operations)) as pool:
        first, monitor, second, _ = pool.map(call, operations)
    assert first['task'] is None and second['task'] is None and monitor == []
    assert not (tmp_path / 'runs/collaboration/state.sqlite').exists()


def test_application_store_retries_busy_journal_migration_and_keeps_existing_data(tmp_path, monkeypatch):
    directory = tmp_path / 'runs/collaboration'
    directory.mkdir(parents=True)
    connect = sqlite3.connect
    busy = []
    with closing(connect(directory / 'state.sqlite')) as writer:
        writer.execute('CREATE TABLE legacy(value TEXT)')
        writer.execute("INSERT INTO legacy VALUES('preserved')")

        class OpeningConnection(sqlite3.Connection):
            def execute(self, sql, *args):
                try:
                    return super().execute(sql, *args)
                except sqlite3.OperationalError as error:
                    # Release the competing writer after SQLite has actually
                    # refused to promote this reader to WAL.
                    if (error.sqlite_errorcode & 0xff) == sqlite3.SQLITE_BUSY:
                        busy.append(sql)
                        writer.commit()
                    raise

        monkeypatch.setattr(sqlite3, 'connect', lambda *a, **kw: connect(*a, **kw, factory=OpeningConnection))
        store = Database(tmp_path)

    assert busy == ['PRAGMA journal_mode=WAL']
    with store.connect() as db:
        assert db.execute('PRAGMA journal_mode').fetchone()[0] == 'wal'
        assert db.execute('SELECT value FROM legacy').fetchone()[0] == 'preserved'


def test_native_input_cannot_be_overridden_by_model_generated_plan(tmp_path):
    project = Path(__file__).resolve().parents[1]
    service = setup(tmp_path)
    home = tmp_path / '.local/harness-web'
    home.mkdir(parents=True)
    inbox = tmp_path / 'runs/harness-inbox'
    inbox.mkdir(parents=True)
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        port = sock.getsockname()[1]
    calls, delegation_guides, count, revision = [], [], 0, None
    draft_plan = plan()
    draft_plan['workload']['input_lengths'] = [128, 512]

    def respond(body):
        nonlocal count
        count += 1
        tools = {tool['function']['name']: tool['function']['description'] for tool in body.get('tools', [])}
        calls.append(set(tools))
        delegation_guides.append(any(ROLE_PROMPTS['infra-lead'] in str(message['content'])
                                     for message in body['messages'] if message['role'] == 'system'))
        if 'pilot_infra_resource_propose' in tools:
            assert 'recommendation_evidence' in tools['pilot_infra_resource_propose']
        if 'pilot_infra_candidate' in tools:
            assert 'baseline_candidate' in tools['pilot_infra_candidate']
        if revision is not None and count == 1:
            return 'pilot_infra_revise', revision
        return ('pilot_infra_plan', {'request_id': 'native-intent-' + uuid.uuid4().hex, 'plan': draft_plan}) if count == 1 else None

    with ScriptedModel([], responder=with_intent_fixture(respond)) as model:
        patch = composition(project, {'REPOPILOT_MODEL': 'scripted-intent', 'REPOPILOT_BASE_URL': model.url,
                                     'PILOT_CLIENT_URL': f'http://127.0.0.1:{port}'}, settings_root=tmp_path)
        for row in patch[-1]['insert']:
            if 'root' in row.get('config', {}):
                row['config']['root'] = str(tmp_path)
        for row in patch:
            if row.get('id') == 'working-directory':
                row['config']['defaultDirectory'] = str(inbox)
        (home / 'patch.json').write_text(json.dumps(patch), encoding='utf-8')
        cmd = [dsh_executable(), '--profile', 'web', '--patch', str(home / 'patch.json'), '--no-open', '--port', str(port)]
        if os.name == 'nt':
            cmd = ['cmd.exe', '/c', *cmd]
        with (home / 'host.log').open('wb') as log:
            process = subprocess.Popen(cmd, cwd=inbox, stdout=log, stderr=log,
                                       env={**os.environ, 'DSH_HOME': str(home), 'REPOPILOT_API_KEY': 'fixture-key'})
        client = httpx.Client(follow_redirects=True, timeout=45)

        def rpc(endpoint, args, channel='api'):
            response = client.post(f'http://127.0.0.1:{port}/{channel}/{endpoint}', json={
                'type': 'client-request', 'rpcId': uuid.uuid4().hex, 'method': endpoint,
                'payload': {'args': args} if channel == 'api' else args})
            response.raise_for_status()
            result = response.json()['result']
            assert result['ok'], result
            return result['value']

        try:
            for _ in range(150):
                assert process.poll() is None, (home / 'host.log').read_text(errors='replace')
                if (home / 'entry.json').is_file():
                    try:
                        if client.get(json.loads((home / 'entry.json').read_text())['url']).status_code == 200:
                            break
                    except httpx.TransportError:
                        pass
                time.sleep(.2)
            else:
                raise AssertionError('Native Host not ready')
            for prompt, expected in [('w', False), ('你能部署Qwen吗', False), ('只检查服务器，不要部署', False),
                                     ('给我写一首关于月亮的诗', False), ('Pilot有哪些角色，默认调用谁', False),
                                     ('请升级宿主GPU驱动并重启服务器', False), ('暂停当前任务', False),
                                     ('帮我部署Qwen3，先保存方案不要启动', True)]:
                count = 0
                start = len(calls)
                provider_start = len(model.requests)
                gated = prompt in {'w', '给我写一首关于月亮的诗'}
                sid = rpc('new-session', {}, 'pilot-infra-api')['sessionId']
                rpc('session/prompt', {'request': {'sessionId': sid, 'requestId': uuid.uuid4().hex, 'mode': 'queue',
                                                  'content': [{'type': 'text', 'text': prompt}]}})
                deadline = time.monotonic() + 150
                while time.monotonic() < deadline:
                    idle = rpc('session/wait', {'request': {'sessionId': sid, 'timeoutMs': 5000}})
                    events = rpc('session/events', {'request': {'address': {'kind': 'session', 'sessionId': sid}, 'maxMessages': 200}})['records']
                    if idle.get('reason') == 'idle' and any(r['event']['type'] == 'turn/end' for r in events):
                        break
                else:
                    raise AssertionError('Native input did not settle')
                route = rpc('view', {'session_id': sid}, 'pilot-infra-api').get('request_routing')
                if gated:
                    assert len(model.requests) == provider_start and len(calls) == start, prompt
                    assert any(r['event']['type'] == 'assistant/message' for r in events), prompt
                    assert not any(r['event']['type'] == 'tool/call' for r in events), prompt
                else:
                    assert ('pilot_infra_plan' in calls[start]) == expected, (prompt, calls[start], route)
                    assert delegation_guides[start] == bool(calls[start] & {'infra_specialist', 'repo_specialist'}), prompt
                    assert ('ask_user_question' in calls[start]), 'Native root clarification tool missing'
                bound = service.store.binding(sid)
                assert bool(bound) == expected, prompt
                if bound:
                    assert bound['state']['status'] == 'draft' and not bound['state']['active_job']
                errors = [r for r in events if r['event']['type'] == 'tool/result' and r['event']['data']['message']['isError']]
                assert bool(errors) == (not expected and not gated), 'Forced denied plans must fail; gated turns must not execute tools'
                classifiers = [r for r in model.requests[provider_start:] if any('PILOT_BUSINESS_INTENT_CLASSIFIER' in json.dumps(m)
                               for m in r.get('messages', []) if m.get('role') == 'system')]
                assert len(classifiers) <= 1, f'Repeated classification for {prompt}'
            assert len(service.store.list()) == 1
            updated_plan = {**bound['plan'], 'serving': {**bound['plan']['serving'], 'context_length': 1024}}
            revision = {'request_id': 'semantic-revise-' + uuid.uuid4().hex,
                        'expected_revision': bound['revision'], 'plan': updated_plan}
            count, start = 0, len(calls)
            rpc('session/prompt', {'request': {'sessionId': sid, 'requestId': uuid.uuid4().hex, 'mode': 'queue',
                                             'content': [{'type': 'text', 'text': '把这个待开始方案的上下文长度改成1024'}]}})
            deadline = time.monotonic() + 150
            while time.monotonic() < deadline:
                idle = rpc('session/wait', {'request': {'sessionId': sid, 'timeoutMs': 5000}})
                if idle.get('reason') == 'idle' and len(calls) > start:
                    break
            else:
                raise AssertionError('Native revision did not settle')
            current = service.store.binding(sid)
            assert current['id'] == bound['id'] and current['plan']['serving']['context_length'] == 1024
            assert current['state']['status'] == 'draft' and not current['state']['active_job']
            assert 'pilot_infra_revise' in calls[start] and 'pilot_infra_plan' not in calls[start]
        finally:
            client.close()
            if os.name == 'nt':
                subprocess.run(['taskkill', '/PID', str(process.pid), '/T', '/F'], capture_output=True, check=False)
            else:
                process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=10)
