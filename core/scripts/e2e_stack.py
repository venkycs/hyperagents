#!/usr/bin/env python3
"""End-to-end test of a team stack with real containers: RelataDB, the board, Gitea, the identity service,
the routers and the workers' bridges, with no model behind them.

    core/scripts/e2e_stack.py [--keep] [--work DIR] [--skip-build]

It builds the images from this checkout, renders a two-worker stack with core/tools/gen_compose_prod.py,
starts it with Compose under its own project name (agensh-e2e-*) and checks what the board, the routers and
the identity service promise: a kickoff arrives as a session's first prompt, once; a peer's message and a
Gitea event reach the right session; the state survives a kill of the database and the board; a retired
worker's replacement gets a new account and one kickoff; the stack comes up again after `down` + `up`.
Only that project's containers, networks and volumes are touched, and it is removed at the end.

Stand-in: the Copilot CLI is replaced by a script that speaks ACP over stdio (STANDIN below). The rest is the
real worker image's `common` stage (core/agent/Dockerfile): entrypoint.sh, the root bridge (acp_bridge.py),
the identity handover, the board's MCP server (board.cjs) and the harness check all run unchanged. The
script answers every prompt with a short text and, for a line `E2E-SEND <agent> <word>` or `E2E-RETIRE` in
a prompt, calls the board's MCP tool send_message or retire as a model would. No model, credential or
network egress is used. Needs Docker (with Compose) and python:3.13-slim-bookworm and node:22-bookworm-slim,
which Docker pulls when they are missing; set RELATA_IMAGE for another RelataDB image.
"""

import argparse
import base64
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[2]
ORG = 'e2e'
WORKERS = [f'{ORG}-worker1', f'{ORG}-worker2']
PYTHON_IMAGE = 'python:3.13-slim-bookworm'
NODE_IMAGE = 'node:22-bookworm-slim'
IMAGES = {
    'BOARD_IMAGE': ('board', 'core/board-service/Dockerfile', 'core/board-service'),
    'MINI_ROUTER_IMAGE': ('router', 'core/mini-router/Dockerfile', 'core/mini-router'),
    'BOOTSTRAP_IMAGE': ('bootstrap', 'core/docker/bootstrap/Dockerfile', 'core/docker/bootstrap'),
    'SECRET_SERVICE_IMAGE': ('secret-service', 'core/secret-service/Dockerfile', 'core'),
}
KICKOFF = 'E2E-KICKOFF ${TASK_BRIEF}\n'
BRIEF = 'E2E-BRIEF build the thing'

STANDIN = r'''#!/usr/bin/env python3
"""Stand-in for the Copilot CLI in an e2e run: an ACP agent over stdio with no model."""
import json, os, re, subprocess, sys, threading, time, uuid
from pathlib import Path

if '--version' in sys.argv[1:]:
    print('GitHub Copilot CLI ' + os.environ.get('HARNESS_VERSION', '1.0.70') + ' (e2e stand-in)')
    sys.exit(0)

LOG = Path(os.environ.get('STANDIN_DIR', '/standin'))
SESSIONS = Path(os.environ['HOME']) / '.standin-sessions'
out_lock = threading.Lock()
done = set()


def send(message):
    with out_lock:
        sys.stdout.write(json.dumps(message) + '\n')
        sys.stdout.flush()


def call_tool(server, name, arguments):
    """One tool call to a server of /work/.mcp.json, as the harness would make it."""
    config = json.loads(Path('/work/.mcp.json').read_text())['mcpServers'][server]
    process = subprocess.Popen([config['command'], *config['args']], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                               env={**os.environ, **config.get('env', {})}, text=True)

    def request(identifier, method, params):
        process.stdin.write(json.dumps(dict(jsonrpc='2.0', id=identifier, method=method, params=params)) + '\n')
        process.stdin.flush()
        for line in process.stdout:
            try:
                reply = json.loads(line)
            except ValueError:
                continue
            if reply.get('id') == identifier:
                return reply
        raise RuntimeError('the MCP server closed')

    try:
        request(1, 'initialize', dict(protocolVersion='2024-11-05', capabilities={},
                                      clientInfo=dict(name='e2e', version='0')))
        process.stdin.write(json.dumps(dict(jsonrpc='2.0', method='notifications/initialized')) + '\n')
        process.stdin.flush()
        return request(2, 'tools/call', dict(name=name, arguments=arguments))
    finally:
        process.kill()


def prompt(params):
    text = '\n'.join(block.get('text', '') for block in params['prompt'])
    with (LOG / 'prompts.jsonl').open('a') as stream:
        stream.write(json.dumps(dict(at=time.time(), session=params['sessionId'], text=text)) + '\n')
    actions = [('send_message', dict(to=[m[0]], content=m[1])) for m in re.findall(r'E2E-SEND (\S+) (\S+)', text)]
    actions += [('retire', dict(reason='e2e')) for _ in re.findall(r'E2E-RETIRE', text)]
    for name, arguments in actions:
        key = (name, json.dumps(arguments, sort_keys=True))
        if key in done:
            continue
        done.add(key)
        reply = call_tool('board', name, arguments)
        with (LOG / 'tools.jsonl').open('a') as stream:
            stream.write(json.dumps(dict(at=time.time(), tool=name, arguments=arguments, reply=reply)) + '\n')
    send(dict(jsonrpc='2.0', method='session/update', params=dict(sessionId=params['sessionId'], update=dict(
        sessionUpdate='agent_message_chunk', content=dict(type='text', text='ok')))))
    return dict(stopReason='end_turn')


def handle(message):
    method, identifier, params = message.get('method'), message.get('id'), message.get('params') or {}
    try:
        if method == 'initialize':
            result = dict(protocolVersion=1, agentCapabilities=dict(loadSession=True), authMethods=[])
        elif method == 'session/new':
            session = str(uuid.uuid4())
            SESSIONS.mkdir(parents=True, exist_ok=True)
            (SESSIONS / session).write_text('1')
            result = dict(sessionId=session)
        elif method == 'session/load':
            if not (SESSIONS / params['sessionId']).exists():
                send(dict(jsonrpc='2.0', id=identifier, error=dict(code=-32002, message='session not found')))
                return
            result = {}
        elif method == 'session/prompt':
            result = prompt(params)
        elif identifier is None:
            return
        else:
            send(dict(jsonrpc='2.0', id=identifier, error=dict(code=-32601, message='unknown method ' + str(method))))
            return
    except Exception as error:
        send(dict(jsonrpc='2.0', id=identifier, error=dict(code=-32603, message=f'{type(error).__name__}: {error}')))
        return
    if identifier is not None:
        send(dict(jsonrpc='2.0', id=identifier, result=result))


for line in sys.stdin:
    if line.strip():
        message = json.loads(line)
        # A prompt runs beside the next request, as a real agent's turn does (a cancel arrives meanwhile).
        threading.Thread(target=handle, args=(message,), daemon=True).start()
'''

WORKER_DOCKERFILE = '''FROM {common}
COPY --from={node} /usr/local/bin/node /opt/agentrt/bin/node
COPY copilot/ /opt/agensh/copilot/
COPY copilot-wrapped /usr/local/bin/copilot-wrapped
RUN chmod 0755 /usr/local/bin/copilot-wrapped && /usr/local/bin/copilot-wrapped --version
ENV AGENT_HARNESS=copilot COPILOT_CLI_VERSION=1.0.70 COPILOT_BIN=/usr/local/bin/copilot-wrapped COPILOT_AUTO_UPDATE=false
'''

results = []


def check(name, ok, detail=''):
    results.append((name, bool(ok), detail))
    print(f'[e2e] {"PASS" if ok else "FAIL"}  {name}' + (f'  ({detail})' if detail and not ok else ''), flush=True)
    return bool(ok)


def run(*command, check_exit=True, stdin=None, env=None, timeout=900, cwd=None):
    done = subprocess.run([str(part) for part in command], input=stdin, capture_output=True, text=True,
                          timeout=timeout, env=env, cwd=cwd)
    if check_exit and done.returncode != 0:
        raise RuntimeError(f'{command[0]} {" ".join(map(str, command[1:4]))} failed ({done.returncode}): '
                           f'{(done.stderr or done.stdout).strip()[-1500:]}')
    return done


def wait_for(what, condition, timeout=240, interval=1.0):
    end = time.monotonic() + timeout
    while True:
        value = condition()
        if value:
            return value
        if time.monotonic() > end:
            raise TimeoutError(f'timed out waiting for {what}')
        time.sleep(interval)


def free_port():
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        return probe.getsockname()[1]


class Stack:
    def __init__(self, work, project, build=True):
        self.work, self.project = work, project
        self.profile = project.replace('agensh-', '')
        self.data = work / 'data'
        self.port = free_port()
        self.admin_user, self.admin_password = 'chairman', secrets.token_urlsafe(24)
        self.environment = {key: os.environ[key] for key in ('PATH', 'HOME', 'USER', 'LANG', 'TMPDIR', 'DOCKER_HOST',
                                                           'DOCKER_CONFIG', 'DOCKER_CONTEXT') if key in os.environ}
        self.images = {}
        self.build = build

    # ---- building and rendering
    def build_images(self):
        for variable, (name, dockerfile, context) in IMAGES.items():
            tag = f'agensh-e2e/{name}:local'
            if self.build:
                run('docker', 'build', '-q', '-t', tag, '-f', ROOT / dockerfile, ROOT / context)
            self.images[variable] = tag
        base, common, worker = (f'agensh-e2e/{name}:local' for name in ('agent-base', 'agent-common', 'agent'))
        if self.build:
            run('docker', 'build', '-q', '-t', base, '-f', ROOT / 'core/agent/Dockerfile.base', ROOT / 'core/agent')
            run('docker', 'build', '-q', '--target', 'common', '--build-arg', f'TASK_IMAGE={PYTHON_IMAGE}',
                '--build-arg', f'AGENT_BASE_IMAGE={base}', '-t', common, '-f', ROOT / 'core/agent/Dockerfile', ROOT)
            context = self.work / 'worker-image'
            context.mkdir()
            shutil.copytree(ROOT / 'core/agent/copilot', context / 'copilot')
            (context / 'copilot-wrapped').write_text(STANDIN)
            (context / 'Dockerfile').write_text(WORKER_DOCKERFILE.format(common=common, node=NODE_IMAGE))
            run('docker', 'build', '-q', '-t', worker, context)
        self.images['AGENT_IMAGE'] = worker

    def write_inputs(self):
        work = self.work
        self.secrets = {key: secrets.token_urlsafe(32) for key in ('RELATA_ADMIN_TOKEN', 'SECRET_SERVICE_INTERNAL_AUTH')}
        prompts = work / 'task-prompts'
        prompts.mkdir()
        (prompts / 'benchmark_brief.txt').write_text('The e2e brief.\n')
        (work / 'model.env').write_text('UPSTREAM=http://127.0.0.1:9/\n')
        shared = self.data / self.profile / 'skills/shared/prompts'
        shared.mkdir(parents=True)
        (shared / 'agents.md').write_text('You are ${AGENT_NAME} of ${TEAM_WORKERS}. ${SKILL_BRIEFS}\n${BENCHMARK_BRIEF}\n')
        (shared / 'kickoff.txt').write_text(KICKOFF)
        values = dict(
            ORG_NAME=ORG, PROFILE=self.profile, DATA_ROOT=self.data, EDGE_HTTP_PORT=self.port, EDGE_BIND='127.0.0.1',
            GITEA_ADMIN_USER=self.admin_user, GITEA_ADMIN_PASSWORD=self.admin_password, REPOS='main',
            AGENSH_WORKERS=2, AGENSH_TASK_PROMPTS=prompts, MODEL_ENV_FILE=work / 'model.env',
            AGENT_HARNESS='copilot', HARNESS_VERSION='1.0.70', COPILOT_CLI_VERSION='1.0.70',
            LLM_MODEL='standin', REASONING_EFFORT='low', ANTHROPIC_BASE_URL='http://egress-proxy:4180',
            ANTHROPIC_API_KEY='standin-no-model', WORKER_MEMORY='1g', RELATA_MEMORY_BUDGET_MB=512,
            AGENSH_RUN_NETWORK='offline', **self.secrets, **self.images)
        if os.environ.get('RELATA_IMAGE'):
            values['RELATA_IMAGE'] = os.environ['RELATA_IMAGE']
        env_file = work / 'stack.env'
        env_file.write_text(''.join(f'{key}={value}\n' for key, value in values.items()))
        env_file.chmod(0o600)
        self.env_file = env_file
        self.stack = work / 'stack.yml'
        run(sys.executable, ROOT / 'core/tools/gen_compose_prod.py', '--benchmark', 'software_project_example',
            '--env-file', env_file, '--output', self.stack)
        # Where the stand-in writes what it was prompted with: a directory of the host for each worker. The
        # sockets of the bridges are in volumes of Docker instead of the data directory: a Docker host that
        # shares directories of a Mac cannot chmod or chown a socket there, and a Linux host can.
        services = {}
        volumes = {}
        board_volumes = []
        for worker in WORKERS:
            number = worker.split('-')[1]
            (work / 'standin' / worker).mkdir(parents=True)
            (work / 'standin' / worker).chmod(0o777)
            socket_volume = dict(type='volume', source=f'acp-{worker}', target='/var/run/acp')
            services[f'agent-{number}'] = dict(volumes=[f'{work / "standin" / worker}:/standin', socket_volume],
                                               environment=dict(STANDIN_DIR='/standin'))
            services[f'mini-router-{number}'] = dict(volumes=[dict(socket_volume, read_only=True)])
            board_volumes.append(dict(type='volume', source=f'acp-{worker}', target=f'/data/acp/{worker}'))
            volumes[f'acp-{worker}'] = {}
        services['board-service'] = dict(volumes=board_volumes)
        self.override = work / 'override.json'
        self.override.write_text(json.dumps(dict(services=services, volumes=volumes)))

    # ---- Compose and Docker
    def compose(self, *arguments, **options):
        return run('docker', 'compose', '-p', self.project, '--project-directory', ROOT / 'core/docker',
                   '--env-file', self.env_file, '-f', self.stack, '-f', self.override, *arguments,
                   env=self.environment, **options)

    def container(self, service):
        found = self.compose('ps', '-a', '-q', service).stdout.split()
        return found[0] if found else None

    def state(self, service):
        container = self.container(service)
        if container is None:
            return None, None
        done = run('docker', 'inspect', '-f',
                   '{{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{end}} {{.State.ExitCode}}',
                   container, check_exit=False)
        parts = done.stdout.split()
        return (parts[0], parts[1] if len(parts) == 3 else '', int(parts[-1])) if parts else (None, None, None)

    def healthy(self, service):
        status = self.state(service)
        return status[0] == 'running' and status[1] in ('healthy', '')

    def completed(self, service):
        status = self.state(service)
        return status[0] == 'exited' and status[2] == 0

    def exec_python(self, service, code, payload=None):
        done = run('docker', 'exec', '-i', self.container(service), 'python3', '-c', code,
                   stdin=json.dumps(payload) if payload is not None else None)
        return json.loads(done.stdout) if done.stdout.strip() else None

    # ---- the services' APIs
    def board(self, method, path, body=None):
        """A call to the board from inside its container, where it is the host's operator."""
        code = ('import json,os,sys,urllib.request,urllib.error\n'
                'a=json.load(sys.stdin)\n'
                'r=urllib.request.Request("http://127.0.0.1:8660"+a["path"],method=a["method"],'
                'data=json.dumps(a["body"]).encode() if a["body"] is not None else None,'
                'headers={"Content-Type":"application/json","X-Internal-Auth":os.environ["SECRET_SERVICE_INTERNAL_AUTH"]})\n'
                'try:\n  print(json.dumps(dict(status=200,body=json.load(urllib.request.urlopen(r,timeout=20)))))\n'
                'except urllib.error.HTTPError as e:\n  print(json.dumps(dict(status=e.code,body=e.read().decode())))\n')
        return self.exec_python('board-service', code, dict(method=method, path=path, body=body))

    def identity(self, worker, action, body=None):
        code = ('import json,os,sys,urllib.request,urllib.error\n'
                'a=json.load(sys.stdin)\n'
                'r=urllib.request.Request("http://127.0.0.1:8650/identities/"+a["worker"]+"/"+a["action"],method="POST",'
                'data=json.dumps(a["body"] or {}).encode(),'
                'headers={"Content-Type":"application/json","X-Internal-Auth":os.environ["SECRET_SERVICE_INTERNAL_AUTH"]})\n'
                'try:\n  print(json.dumps(dict(status=200,body=json.load(urllib.request.urlopen(r,timeout=120)))))\n'
                'except urllib.error.HTTPError as e:\n  print(json.dumps(dict(status=e.code,body=e.read().decode())))\n')
        return self.exec_python('secret-service', code, dict(worker=worker, action=action, body=body))

    def gitea(self, method, path, body=None):
        token = base64.b64encode(f'{self.admin_user}:{self.admin_password}'.encode()).decode()
        request = urllib.request.Request(f'http://127.0.0.1:{self.port}/api/v1{path}', method=method,
                                         data=json.dumps(body).encode() if body is not None else None,
                                         headers={'Authorization': 'Basic ' + token, 'Content-Type': 'application/json'})
        try:
            with urllib.request.urlopen(request, timeout=30) as reply:
                return reply.status, json.loads(reply.read() or b'null')
        except urllib.error.HTTPError as error:
            return error.code, None

    def counts(self):
        return self.board('GET', '/system/events/counts')['body']['counts']

    def prompts(self, worker):
        path = self.work / 'standin' / worker / 'prompts.jsonl'
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    def username(self, worker):
        path = self.data / self.profile / 'identities' / worker / 'current.json'
        return json.loads(path.read_text())['username'] if path.exists() else None

    def users(self, worker):
        status, found = self.gitea('GET', f'/admin/users?q={worker}&limit=50')
        return sorted(user['login'] for user in found or [])

    def in_container(self, service, command):
        return run('docker', 'exec', self.container(service), 'sh', '-c', command, check_exit=False).returncode == 0

    def logs(self, service):
        done = run('docker', 'logs', self.container(service), check_exit=False)
        return done.stdout + done.stderr


def kickoffs(prompts):
    return [p for p in prompts if 'E2E-KICKOFF' in p['text']]


def scenario(stack):
    infra = ['relata', 'relata-token', 'board-service', 'gitea', 'gitea-admin-init', 'bootstrap', 'secret-service',
             'nginx-edge']
    stack.compose('up', '-d', *infra)
    wait_for('relata', lambda: stack.healthy('relata'))
    check('relata healthy', True)
    wait_for('relata-token', lambda: stack.completed('relata-token'))
    key = stack.data / stack.profile / 'relata-key/board.key'
    check('relata-token finished and recorded the board key', key.is_file() and key.stat().st_size > 10)
    first_key = key.read_text()
    wait_for('board-service', lambda: stack.healthy('board-service'))
    check('board-service healthy', True)
    for service in ('gitea-admin-init', 'bootstrap'):
        wait_for(service, lambda service=service: stack.completed(service), timeout=400)
    wait_for('gitea', lambda: stack.healthy('gitea'))
    wait_for('secret-service', lambda: stack.healthy('secret-service'))
    wait_for('nginx-edge', lambda: stack.healthy('nginx-edge'))
    check('gitea, gitea-admin-init, bootstrap, secret-service, nginx-edge up or completed', True)
    for service in infra:
        if service not in ('relata-token', 'gitea-admin-init', 'bootstrap'):
            assert stack.state(service)[0] == 'running', service
    status, issue = stack.gitea('POST', f'/repos/{ORG}/main/issues', dict(title='The task', body=BRIEF))
    check('task issue #1 opened', status == 201 and issue['number'] == 1, f'{status} {issue}')

    stack.compose('up', '-d', *(f'{kind}-{worker.split("-")[1]}' for worker in WORKERS for kind in ('agent', 'mini-router')))
    for worker in WORKERS:
        number = worker.split('-')[1]
        wait_for(f'agent {number}', lambda number=number: stack.healthy(f'agent-{number}') and
                 stack.in_container(f'agent-{number}', 'test -S /var/run/acp/agent.sock'), timeout=300)
        wait_for(f'router {number}', lambda number=number: stack.healthy(f'mini-router-{number}'), timeout=300)
    check('workers (real entrypoint and bridge) and routers up', True)

    router = stack.container('mini-router-worker1')
    done = run('docker', 'exec', router, 'sh', '-c',
               'id -u; touch /opt/data/delivery-receipts/.probe && rm /opt/data/delivery-receipts/.probe && echo writable')
    check('receipts volume writable by uid 10000', done.stdout.split() == ['10000', 'writable'], done.stdout + done.stderr)

    # ---- the kickoff
    done = run('docker', 'exec', stack.container('secret-service'), 'python', '/app/main.py', 'wake', *WORKERS)
    for worker in WORKERS:
        wait_for(f'{worker} kickoff', lambda worker=worker: stack.prompts(worker), timeout=180)
    for worker in WORKERS:
        first = stack.prompts(worker)[0]['text']
        check(f'{worker}: the kickoff is the first prompt of its session', 'E2E-KICKOFF ' + BRIEF in first, first[:200])
    # Wake again, as a runner that retries would: the board sends it once.
    run('docker', 'exec', stack.container('secret-service'), 'python', '/app/main.py', 'wake', *WORKERS)
    time.sleep(8)
    check('a repeated wake delivers no second kickoff', all(len(kickoffs(stack.prompts(w))) == 1 for w in WORKERS),
          str({w: len(kickoffs(stack.prompts(w))) for w in WORKERS}))
    # A receipt lives only between a turn's end and its acknowledgement, so the directory is empty here; a
    # failed write would show in the router's log.
    check('the router logs no failed receipt', 'receipt' not in stack.logs('mini-router-worker1').lower())

    # ---- a peer's message through the real board.cjs: a prompt of worker1 makes the stand-in call send_message
    word = 'msg' + secrets.token_hex(4)
    reply = stack.board('POST', '/board/team/message', dict(thread_id=WORKERS[1], to=[WORKERS[0]],
                                                            content=f'E2E-SEND {WORKERS[1]} {word}'))
    check('direct message accepted by the board', reply['status'] == 200, str(reply))
    arrived = lambda: [p for p in stack.prompts(WORKERS[1]) if word in p['text'] and 'E2E-SEND' not in p['text']]
    try:
        wait_for('the peer message', arrived, timeout=120)
        check('send_message (board.cjs) from worker1 reached worker2 as a prompt', True)
        check('the prompt names its sender', WORKERS[0] in arrived()[0]['text'], arrived()[0]['text'][:300])
    except TimeoutError:
        tools = stack.work / 'standin' / WORKERS[0] / 'tools.jsonl'
        check('send_message (board.cjs) from worker1 reached worker2 as a prompt', False,
              tools.read_text()[-600:] if tools.exists() else 'the stand-in made no tool call')

    # ---- a Gitea event
    title = 'event' + secrets.token_hex(4)
    status, issue = stack.gitea('POST', f'/repos/{ORG}/main/issues',
                                dict(title=title, body='please look', assignees=[stack.username(WORKERS[0])]))
    check('issue assigned to worker1 opened in Gitea', status == 201, str(status))
    try:
        wait_for('the Gitea event', lambda: [p for p in stack.prompts(WORKERS[0]) if title in p['text']], timeout=180)
        check('the Gitea event reached worker1 through its router as a prompt', True)
    except TimeoutError:
        check('the Gitea event reached worker1 through its router as a prompt', False,
              stack.logs('mini-router-worker1')[-1500:])
    others = [p for p in stack.prompts(WORKERS[1]) if title in p['text']]
    check('the event was not delivered to worker2', not others)

    # ---- the state survives a kill of RelataDB and the board
    marker = 'note' + secrets.token_hex(4)
    reply = stack.board('POST', '/board/team/note', dict(thread_id=WORKERS[0], type='FACT', content=marker))
    check('a note is admitted', reply['status'] == 200 and reply['body']['status'] == 'admitted', str(reply))
    before_counts = stack.counts()
    before_total = {agent: sum(states.values()) for agent, states in before_counts.items()}
    sessions_before = {w: [p['session'] for p in stack.prompts(w)][-1] for w in WORKERS}
    for service in ('board-service', 'relata'):
        run('docker', 'kill', stack.container(service))
    for service in ('relata', 'board-service'):
        run('docker', 'start', stack.container(service))
        wait_for(service, lambda service=service: stack.healthy(service), timeout=180)
    read = stack.board('GET', f'/board/team/read?viewer={WORKERS[0]}')
    check('the note survives `docker kill` of relata and the board', marker in read['body']['rendered'])
    after_total = {agent: sum(states.values()) for agent, states in stack.counts().items()}
    check('every event of the queues survives (counts per agent)', before_total == after_total,
          f'{before_total} -> {after_total}')
    check('the direct messages survive', after_total.get(WORKERS[0], 0) >= 3 and after_total.get(WORKERS[1], 0) >= 2,
          str(after_total))
    for worker in WORKERS:
        stack.compose('restart', f'mini-router-{worker.split("-")[1]}')
    for worker in WORKERS:
        service = f'mini-router-{worker.split("-")[1]}'
        wait_for(service, lambda service=service: stack.healthy(service), timeout=180)
    word = 'post' + secrets.token_hex(4)
    stack.board('POST', '/board/team/message', dict(thread_id=WORKERS[1], to=[WORKERS[0]], content=f'hello {word}'))
    try:
        wait_for('a message after the restart', lambda: [p for p in stack.prompts(WORKERS[0]) if word in p['text']], 120)
        check('a message sent after the restart reaches worker1', True)
        # A router connects to its worker when it has something to say, and then asks for the stored session.
        wait_for('the stored session', lambda: 'reloaded session' in stack.logs('mini-router-worker1'), timeout=60)
        check('the router reloaded its session from the stored state', True)
        session_after = [p['session'] for p in stack.prompts(WORKERS[0])][-1]
        check('and it goes into the session that was stored', session_after == sessions_before[WORKERS[0]],
              f'{sessions_before[WORKERS[0]]} {session_after}')
    except TimeoutError:
        check('a message sent after the restart reaches worker1', False, stack.logs('mini-router-worker1')[-1500:])

    # ---- the replacement of a retired worker, through the real chain: tool, board, bridge, router, identity service
    worker = WORKERS[1]
    old_user, old_users = stack.username(worker), stack.users(worker)
    turn = json.loads(run('docker', 'exec', stack.container('board-service'), 'cat',
                          f'/data/acp/{worker}/current-turn.json').stdout)['turn_id']
    kickoffs_before = len(kickoffs(stack.prompts(worker)))
    stack.board('POST', '/board/team/message', dict(thread_id=WORKERS[0], to=[worker], content='E2E-RETIRE now'))
    try:
        wait_for('the replacement account', lambda: stack.username(worker) != old_user, timeout=300)
        check('retiring worker2 made a new account through the identity service', True)
        wait_for('the replacement kickoff', lambda: len(kickoffs(stack.prompts(worker))) > kickoffs_before, timeout=300)
        time.sleep(10)
        check('the replacement was woken with its kickoff, once',
              len(kickoffs(stack.prompts(worker))) == kickoffs_before + 1, str(len(kickoffs(stack.prompts(worker)))))
        new_user = stack.username(worker)
        users = stack.users(worker)
        check('Gitea has the new account and the old one is disabled',
              new_user in users and len(users) == len(old_users) + 1, f'{old_users} -> {users}')
        # The same rotation again, as a retry of the router would make it.
        again = stack.identity(worker, 'rotate', dict(turn_id=turn))
        time.sleep(8)
        check('repeating the rotation answers with the same account', again['status'] == 200 and
              again['body'].get('username') == new_user, str(again))
        check('repeating the rotation makes no account and wakes nobody twice',
              stack.users(worker) == users and len(kickoffs(stack.prompts(worker))) == kickoffs_before + 1,
              f'{stack.users(worker)} {len(kickoffs(stack.prompts(worker)))}')
    except TimeoutError as error:
        check('replacement of a retired worker', False, f'{error}; tools: ' + (
            (stack.work / 'standin' / worker / 'tools.jsonl').read_text()[-500:]
            if (stack.work / 'standin' / worker / 'tools.jsonl').exists() else 'none') +
            ' router: ' + stack.logs('mini-router-worker2')[-1200:])

    # ---- the team status
    counts = stack.counts()
    check('team_status: event counts per agent', set(WORKERS) <= set(counts) and all(
        isinstance(v, int) for states in counts.values() for v in states.values()), str(counts))
    sys.path.insert(0, str(ROOT / 'tasks/programbench/scripts'))
    os.environ['DOCKER'] = 'docker'    # the report's own command is `sudo -n docker`
    import team_status
    services, error = team_status.containers(stack.project)
    shown, error = team_status.event_counts(services) if not error else (None, error)
    check('team_status.py reads the same counts through the board', error is None and shown == counts, f'{error} {shown}')

    # ---- down and up again, keeping the volumes
    stack.compose('down', '--remove-orphans')
    check('down keeps the data', (stack.data / stack.profile / 'relata').is_dir())
    prompts_before = {w: len(stack.prompts(w)) for w in WORKERS}
    stack.compose('up', '-d', *infra)
    wait_for('relata', lambda: stack.healthy('relata'), timeout=300)
    wait_for('relata-token', lambda: stack.completed('relata-token'))
    check('the token script keeps its key across down and up', key.read_text() == first_key)
    wait_for('board-service', lambda: stack.healthy('board-service'), timeout=300)
    wait_for('secret-service', lambda: stack.healthy('secret-service'), timeout=300)
    stack.compose('up', '-d', *(f'{kind}-{worker.split("-")[1]}' for worker in WORKERS for kind in ('agent', 'mini-router')))
    for worker in WORKERS:
        number = worker.split('-')[1]
        wait_for(f'router {number}', lambda number=number: stack.healthy(f'mini-router-{number}'), timeout=300)
    check('the stack comes up again after down and up', True)
    read = stack.board('GET', f'/board/team/read?viewer={WORKERS[0]}')
    check('the note is still on the board after down and up', marker in read['body']['rendered'])
    # `down` ends each worker's generation (shutdown), so the slot gets a new account and, once, its kickoff.
    wait_for('the new kickoffs', lambda: all(len(kickoffs(stack.prompts(w))) >= (3 if w == WORKERS[1] else 2)
                                              for w in WORKERS), timeout=300)
    time.sleep(10)
    ids = {w: re.findall(r'event_id=(kickoff:\S+)', ' '.join(p['text'] for p in kickoffs(stack.prompts(w))))
           for w in WORKERS}
    check('after down and up each slot got one new account with one kickoff, none repeated',
          all(len(ids[w]) == len(set(ids[w])) == (3 if w == WORKERS[1] else 2) for w in WORKERS), str(ids))
    word = 'again' + secrets.token_hex(4)
    stack.board('POST', '/board/team/message', dict(thread_id=WORKERS[1], to=[WORKERS[0]], content=f'hello {word}'))
    try:
        wait_for('a message after down and up', lambda: [p for p in stack.prompts(WORKERS[0]) if word in p['text']], 180)
        check('a message after down and up is delivered', True)
    except TimeoutError:
        check('a message after down and up is delivered', False, stack.logs('mini-router-worker1')[-1500:])
    del prompts_before


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--keep', action='store_true', help='leave the stack and its data in place')
    parser.add_argument('--work', type=Path, help='a new directory for the run (default: a temporary one)')
    parser.add_argument('--skip-build', action='store_true', help='use the images of an earlier run')
    args = parser.parse_args()
    work = args.work or Path(tempfile.mkdtemp(prefix='agensh-e2e-'))
    work.mkdir(parents=True, exist_ok=True)
    work = work.resolve()
    stack = Stack(work, 'agensh-e2e-' + secrets.token_hex(3), build=not args.skip_build)
    print(f'[e2e] project {stack.project}, data in {work}', flush=True)
    try:
        stack.build_images()
        stack.write_inputs()
        run('docker', 'compose', '--project-directory', ROOT / 'core/docker', '--env-file', stack.env_file,
            '-f', stack.stack, '-f', stack.override, 'config', '-q', env=stack.environment)
        check('docker compose config accepts the rendered stack', True)
        scenario(stack)
    except BaseException as error:
        check('the scenario ran to its end', False, f'{type(error).__name__}: {error}')
        for service in ('relata', 'board-service', 'secret-service', 'mini-router-worker1', 'agent-worker1'):
            try:
                print(f'[e2e] ---- log of {service}\n' + stack.logs(service)[-1500:], flush=True)
            except Exception:
                pass
    finally:
        if not args.keep:
            stack.compose('down', '--volumes', '--remove-orphans', check_exit=False)
            shutil.rmtree(work, ignore_errors=True) if not args.work else None
    failed = [name for name, ok, _ in results if not ok]
    print(f'[e2e] {len(results) - len(failed)} passed, {len(failed)} failed' + (': ' + '; '.join(failed) if failed else ''))
    sys.exit(1 if failed else 0)


if __name__ == '__main__':
    main()
