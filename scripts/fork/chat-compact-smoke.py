"""Verify hosted-tool replay and default compaction with an isolated built CLI."""
import base64
import contextlib
import shutil
import gzip
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import threading
import time
from urllib.request import Request, urlopen

binary = str(Path(sys.argv[1]).resolve())
report = Path(sys.argv[2]).resolve()
requests = []
phase = 'hosted'
server_process = None
result = {'status': 'running', 'network': 'loopback fixtures only; no real credentials'}


class Upstream(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        raw = self.rfile.read(int(self.headers['Content-Length']))
        if self.headers.get('Content-Encoding') == 'gzip':
            raw = gzip.decompress(raw)
        body = json.loads(raw)
        requests.append({'path': self.path, 'phase': phase, 'model': body.get('model')})
        if self.path.endswith('/responses'):
            search = {'type': 'web_search_call', 'id': 'ws_fixture', 'status': 'completed',
                      'action': {'type': 'search', 'query': 'offline fixture',
                                 'sources': [{'type': 'url', 'url': 'https://example.invalid/fixture'}]}}
            part = {'type': 'output_text', 'text': 'HOSTED_HISTORY_CREATED', 'annotations': []}
            item = {'type': 'message', 'id': 'msg_fixture', 'role': 'assistant',
                    'status': 'completed', 'content': [part]}
            response = {'id': 'resp_fixture', 'object': 'response', 'created_at': int(time.time()),
                        'status': 'completed', 'model': body['model'], 'output': [search, item],
                        'usage': {'input_tokens': 2000, 'output_tokens': 20, 'total_tokens': 2020}}
            events = [
                {'type': 'response.created', 'response': {**response, 'status': 'in_progress', 'output': []}},
                {'type': 'response.output_item.added', 'output_index': 0,
                 'item': {**search, 'status': 'in_progress'}},
                {'type': 'response.output_item.done', 'output_index': 0, 'item': search},
                {'type': 'response.output_item.added', 'output_index': 1,
                 'item': {**item, 'status': 'in_progress', 'content': []}},
                {'type': 'response.content_part.added', 'item_id': item['id'], 'output_index': 1,
                 'content_index': 0, 'part': {**part, 'text': ''}},
                {'type': 'response.output_text.delta', 'item_id': item['id'], 'output_index': 1,
                 'content_index': 0, 'delta': part['text']},
                {'type': 'response.output_text.done', 'item_id': item['id'], 'output_index': 1,
                 'content_index': 0, 'text': part['text']},
                {'type': 'response.output_item.done', 'output_index': 1, 'item': item},
                {'type': 'response.completed', 'response': response},
            ]
            data = ''.join('event: ' + event['type'] + '\ndata: ' + json.dumps({
                **event, 'sequence_number': i}) + '\n\n' for i, event in enumerate(events, 1)).encode()
        else:
            assert self.path.endswith('/chat/completions'), self.path
            if phase in ('chat', 'compact'):
                recorded = json.dumps(body.get('messages'))
                assert 'Historical provider tool data (recorded output):' in recorded, recorded
                assert 'offline fixture' in recorded, recorded
            text = ('## Objective\nCOMPACTION_FIXTURE_SUMMARY\n## Work State\n'
                    'Hosted web_search and Chat replay were verified.\n## Next Move\n'
                    'Continue the offline fixture only.') if phase == 'compact' else 'CHAT_RECOVERY_OK'
            chunk = {'id': 'chatcmpl_fixture', 'object': 'chat.completion.chunk',
                     'created': int(time.time()), 'model': body['model'],
                     'choices': [{'index': 0, 'delta': {'role': 'assistant', 'content': text},
                                  'finish_reason': None}]}
            end = {**chunk, 'choices': [{'index': 0, 'delta': {}, 'finish_reason': 'stop'}],
                   'usage': {'prompt_tokens': 2000, 'completion_tokens': 30, 'total_tokens': 2030}}
            data = ''.join('data: ' + json.dumps(c) + '\n\n' for c in [chunk, end]).encode()
            data += b'data: [DONE]\n\n'
        self.send_response(200)
        self.send_header('Content-Type', 'text/event-stream')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)


upstream = ThreadingHTTPServer(('127.0.0.1', 0), Upstream)
upstream.daemon_threads = True
threading.Thread(target=upstream.serve_forever, daemon=True).start()
password = secrets.token_urlsafe(24)
authorization = 'Basic ' + base64.b64encode(('opencode:' + password).encode()).decode()


def api(method, path, body=None, timeout=45):
    raw = None if body is None else json.dumps(body).encode()
    request = Request(base + path, data=raw, method=method,
                      headers={'Authorization': authorization, 'Content-Type': 'application/json'})
    with urlopen(request, timeout=timeout) as response:
        raw = response.read()
        if not raw:
            return None
        data = json.loads(raw)
        return data.get('data', data) if isinstance(data, dict) else data


def wait_idle(session):
    api('POST', f'/api/experimental/session/{session}/wait', timeout=90)
    messages = api('GET', f'/api/session/{session}/message?order=asc&limit=100')
    errors = [m.get('error') for m in messages if m.get('error')]
    assert not errors, errors
    return messages


temporary_root = tempfile.mkdtemp(prefix='opencode-hosted-smoke-')
try:
    with contextlib.nullcontext(temporary_root) as temporary:
        home = Path(temporary)
        config_dir = home / '.config/opencode'
        config_dir.mkdir(parents=True)
        (config_dir / 'opencode.json').write_text(json.dumps({
            'compaction': {'auto': False, 'background': False, 'keep': {'tokens': 0}},
            'provider': {'fixture': {
                'name': 'Offline fixture', 'npm': '@ai-sdk/openai-compatible',
                'options': {'baseURL': f'http://127.0.0.1:{upstream.server_port}/v1',
                            'apiKey': 'offline-fixture'},
                'models': {
                    'responses': {'name': 'Responses fixture',
                                  'provider': {'npm': '@opencode/ai/providers/openai'}},
                    'chat': {'name': 'Chat fixture'},
                },
            }},
        }))
        env = {k: v for k, v in os.environ.items()
               if not k.startswith(('OPENCODE_', 'XDG_')) and k != 'HOME'}
        env.update(HOME=str(home), XDG_CONFIG_HOME=str(home / '.config'),
                   XDG_DATA_HOME=str(home / '.local/share'), XDG_STATE_HOME=str(home / '.local/state'),
                   XDG_CACHE_HOME=str(home / '.cache'), OPENCODE_SERVER_PASSWORD=password)
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            port = sock.getsockname()[1]
        base = f'http://127.0.0.1:{port}'
        log_path = report.with_suffix('.server.log')
        with log_path.open('w') as server_log:
            server_process = subprocess.Popen([binary, 'serve', '--port', str(port),
                                                '--hostname', '127.0.0.1'], cwd=home, env=env,
                                               stdout=server_log, stderr=subprocess.STDOUT)
            deadline = time.monotonic() + 60
            while True:
                try:
                    info = api('GET', '/api/info', timeout=2)
                    if api('GET', '/api/model', timeout=2):
                        available = api('GET', '/api/model', timeout=2)
                        if {m['id'] for m in available if m.get('providerID') == 'fixture'} == {'responses', 'chat'}:
                            break
                except Exception:
                    if server_process.poll() is not None:
                        raise RuntimeError('Isolated server exited; inspect smoke server log')
                assert time.monotonic() < deadline, 'Isolated server/model activation timed out'
                time.sleep(0.2)
            result['version'] = info['version']
            session = api('POST', '/api/session', {
                'title': 'Offline hosted tool and compaction fixture',
                'location': {'directory': str(home)},
                'model': {'providerID': 'fixture', 'id': 'responses'},
            })['id']
            api('POST', f'/api/session/{session}/prompt', {'text': 'Create the hosted-tool fixture.'})
            messages = wait_idle(session)
            hosted = [part for m in messages for part in m.get('content', [])
                      if part.get('type') == 'tool' and part.get('name') == 'web_search'
                      and part.get('executed') is True]
            result['hosted_history_shapes'] = [
                {'type': part.get('type'), 'name': part.get('name'),
                 'executed': part.get('executed'), 'status': part.get('state', {}).get('status')}
                for message in messages for part in message.get('content', [])]
            assert hosted, 'The history did not preserve a real provider-executed tool result'
            phase = 'chat'
            api('POST', f'/api/session/{session}/model', {'model': {'providerID': 'fixture', 'id': 'chat'}})
            api('POST', f'/api/session/{session}/prompt', {'text': 'Reply CHAT_RECOVERY_OK.'})
            wait_idle(session)
            assert any(r['phase'] == 'chat' and r['path'].endswith('/chat/completions') for r in requests)
            phase = 'compact'
            api('POST', f'/api/session/{session}/compact', {})
            messages = wait_idle(session)
            compacted = [m for m in messages if m.get('type') == 'compaction'
                         and m.get('status') == 'completed']
            assert compacted, 'Default compaction did not complete'
            assert 'COMPACTION_FIXTURE_SUMMARY' in json.dumps(compacted), compacted
            assert any(r['phase'] == 'compact' and r['model'] == 'chat' for r in requests), requests
            phase = 'continue'
            api('POST', f'/api/session/{session}/prompt', {'text': 'Continue. Reply CHAT_RECOVERY_OK.'})
            messages = wait_idle(session)
            assistant = [m for m in messages if m.get('type') == 'assistant']
            assert assistant and 'CHAT_RECOVERY_OK' in json.dumps(assistant[-1]), assistant[-1:]
            assert api('GET', f'/api/session/{session}')['model']['id'] == 'chat'
            result.update(status='passed', hosted_tool='web_search persisted with executed=true',
                          chat_replay='completed on Chat Completions',
                          default_compaction='completed using the session Chat model; summary applied',
                          continuation='completed without switching model', requests=requests)
except Exception as error:
    result.update(status='failed', error=type(error).__name__ + ': ' + str(error), requests=requests)
    raise
finally:
    if server_process is not None:
        server_process.terminate()
        try:
            server_process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            server_process.kill()
            server_process.wait(timeout=5)
    shutil.rmtree(temporary_root)
    upstream.shutdown()
    upstream.server_close()
    report.write_text(json.dumps(result, indent=2) + '\n')
    print(json.dumps(result, indent=2))
