#!/usr/bin/env python3
"""Benchmark of the coordination layer: OLD (commit b1b4a11: board + mini-router on MySQL 8.4) against NEW (the
working tree: the board is the only writer of RelataDB, the router's state.ts is an HTTP client of the board).

Python standard library only. Needs docker, node (>= 20), npm and git on the PATH, and network access for the
first run (image pulls, npm ci). It never touches the repository: sources are copied to the work directory, and
only containers, networks and volumes it created itself (label agensh-bench=<run id>) are removed.

    python3 core/scripts/bench_board/bench_board.py                 # the full run
    python3 core/scripts/bench_board/bench_board.py --smoke         # a tiny run that checks the harness
    python3 core/scripts/bench_board/bench_board.py --cleanup-only  # remove what an interrupted run left

See README.md in this directory for what is measured and how.
"""
from __future__ import annotations

import argparse
import atexit
import concurrent.futures as cf
import datetime as dt
import hashlib
import json
import math
import os
import platform
import re
import secrets
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[2]
OLD_COMMIT = "b1b4a11"
BASE_COMMIT = "bc700f7"             # the migration as committed: NEW before the performance work, in the paired run
RELATA_IMAGE = "openworkbench/relata-db:v3.0.1-rc.4"
MYSQL_IMAGE = "mysql:8.4"
# Resource limits, the same for both versions (the containers run on a Docker Desktop VM of its own size).
LIMITS = {"db_cpus": "2", "db_mem": "4g", "board_cpus": "2", "board_mem": "4g"}
LARGE_DETAIL = 64 * 1024            # bytes of `detail`: above RelataDB's 40,000-character chunk size
MAX_AGENTS = 128
BOARDS = {                          # agents are members of exactly one board each, as in a real team
    "w": [f"ww{i}" for i in range(MAX_AGENTS)],
    "mix": [f"mx{i}" for i in range(MAX_AGENTS)],
    "rt": [f"rt{i}" for i in range(MAX_AGENTS)],
    "r": [f"sd{i}" for i in range(8)] + [f"rd{i}" for i in range(16)],
    **{f"r{n}": [f"sd{n}_{i}" for i in range(8)] + [f"rd{n}_{i}" for i in range(8)] for n in (100, 5000, 50000)},
}
# Per-worker rates of the mixed load. The first two come from the code; the rest are assumptions about how fast a
# model works (see README.md) and can be scaled with --mix-human-scale.
MIX = {
    "poll_ms": 1000,        # dispatcher.ts: runForever waits 1 s after a tick that dispatched nothing
    "sweep_ms": 30000,      # main.ts: RETRY_SWEEP_MS default
    "tool_call_ms": 4000,   # assumed: one MCP tool call per 4 s, each followed by GET /pending (notice_shim.cjs)
    "note_ms": 30000,       # assumed: a board note per 30 s per worker
    "turn_ms": 45000,       # assumed: a router turn (snapshot + event cycle) per 45 s
    "grep_ms": 120000,      # assumed
    "read_ms": 300000,      # assumed
    "detail_share": 0.1, "detail_bytes": 8192, "human_scale": 1.0,
}


# ------------------------------------------------------------------------------------------------ plumbing
def run(cmd, check=True, timeout=900, input=None, env=None, cwd=None):
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, input=input, env=env, cwd=cwd)
    if check and p.returncode:
        raise RuntimeError(f"{' '.join(map(str, cmd[:4]))} failed ({p.returncode}): {(p.stderr or p.stdout)[-800:]}")
    return p


def docker(*args, **kw):
    return run(["docker", *map(str, args)], **kw)


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def http(method, url, body=None, headers=None, timeout=30):
    data = None if body is None else json.dumps(body).encode()
    h = dict(headers or {})
    if data is not None:
        h["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, method=method, headers=h)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        raw = r.read()
    return json.loads(raw) if raw else {}


def write_private(path: Path, text: str):
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write(text)


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def f(x, d=1):
    return "-" if x is None else f"{x:.{d}f}"


def med(v):
    v = [x for x in v if x is not None]
    return statistics.median(v) if v else None


class Ctx:
    def __init__(self, args):
        self.args = args
        self.run_id = secrets.token_hex(3)
        self.db_pw = secrets.token_hex(12)
        self.work = Path(args.work)
        self.containers, self.networks, self.volumes = [], [], []
        self.label = f"agensh-bench={self.run_id}"
        atexit.register(self.cleanup)
        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, lambda *_: sys.exit(130))

    def cleanup(self):
        for c in self.containers:
            docker("rm", "-f", "-v", c, check=False)
        for n in self.networks:
            docker("network", "rm", n, check=False)
        for v in self.volumes:
            docker("volume", "rm", "-f", v, check=False)
        self.containers, self.networks, self.volumes = [], [], []


def cleanup_stale():
    """Remove what an interrupted run left: only things that carry the agensh-bench label AND an agensh-bench- name."""
    n = 0
    for kind, ls, rm in (("container", ["ps", "-a"], ["rm", "-f", "-v"]), ("network", ["network", "ls"], ["network", "rm"]),
                         ("volume", ["volume", "ls"], ["volume", "rm", "-f"])):
        names = docker(*ls, "--filter", "label=agensh-bench", "--format", "{{.Names}}" if kind == "container" else "{{.Name}}", check=False).stdout.split()
        for name in names:
            if name.startswith("agensh-bench-"):
                docker(*rm, name, check=False)
                n += 1
    log(f"removed {n} leftover agensh-bench resources")


# ------------------------------------------------------------------------------------------------ sources and builds
def sha_tree(paths):
    h = hashlib.sha256()
    for p in sorted(paths):
        h.update(str(p.name).encode())
        h.update(p.read_bytes())
    return h.hexdigest()[:12]


def prepare_sources(ctx: Ctx):
    """OLD: git archive of the commit. NEW: a copy of the working tree's board-service and mini-router."""
    w = ctx.work
    old = w / "old"
    if not (old / "core/board-service/main.py").exists():
        old.mkdir(parents=True, exist_ok=True)
        arch = subprocess.Popen(["git", "-C", str(REPO), "archive", OLD_COMMIT, "core/board-service", "core/mini-router",
                                 "core/docker/mysql-init"], stdout=subprocess.PIPE)
        subprocess.run(["tar", "-x", "-C", str(old)], stdin=arch.stdout, check=True)
        arch.wait()
    base_dir = w / "base"
    if not (base_dir / "core/board-service/main.py").exists():
        base_dir.mkdir(parents=True, exist_ok=True)
        arch = subprocess.Popen(["git", "-C", str(REPO), "archive", BASE_COMMIT, "core/board-service", "core/mini-router",
                                 "core/docker/relata"], stdout=subprocess.PIPE)
        subprocess.run(["tar", "-x", "-C", str(base_dir)], stdin=arch.stdout, check=True)
        arch.wait()
    new = w / "new"
    shutil.rmtree(new, ignore_errors=True)
    skip = shutil.ignore_patterns("node_modules", "dist", "__pycache__", "tests", "*.pyc", ".pytest_cache")
    for sub in ("core/board-service", "core/mini-router", "core/docker/relata"):
        shutil.copytree(REPO / sub, new / sub, ignore=skip)
    init = w / "old-init"
    shutil.rmtree(init, ignore_errors=True)
    init.mkdir(parents=True)
    for f in ("01_events_schema.sql", "03_board_schema.sql"):
        shutil.copy(old / "core/docker/mysql-init" / f, init / f)
    src = {}
    for v, base in (("old", old), ("base", base_dir), ("new", new)):
        files = sorted([*(base / "core/board-service").glob("*.py"), *(base / "core/mini-router/src").rglob("*.ts"),
                        base / "core/board-service/requirements.txt", base / "core/mini-router/package-lock.json"])
        src[v] = {"sha": sha_tree(files), "files": {str(f.relative_to(base)): hashlib.sha256(f.read_bytes()).hexdigest()[:12] for f in files}}
    return src


def build_all(ctx: Ctx, src, versions=("old", "new")):
    (ctx.work / "logs").mkdir(parents=True, exist_ok=True)
    out = {}
    for v in versions:
        base = ctx.work / v
        tag = f"agensh-bench-board-{v}:{src[v]['sha']}"
        if docker("image", "inspect", tag, check=False).returncode:
            log(f"building board image {tag}")
            p = docker("build", "-q", "-t", tag, str(base / "core/board-service"), check=False, timeout=1800)
            (ctx.work / "logs" / f"build-board-{v}.log").write_text(p.stdout + p.stderr)
            if p.returncode:
                raise RuntimeError(f"board image build failed for {v}; see logs/build-board-{v}.log")
        # The router: built outside the repo, with the lockfile's dependencies, as the Dockerfile does (npm ci; tsc).
        rdir = ctx.work / f"router-{v}"
        dist = rdir / "dist"
        built = (rdir / ".sha").read_text() if (rdir / ".sha").exists() else None
        if not (dist / "state.js").exists() or built != src[v]["sha"]:
            log(f"building router {v} (npm ci, tsc)")
            shutil.rmtree(rdir, ignore_errors=True)
            shutil.copytree(base / "core/mini-router", rdir, ignore=shutil.ignore_patterns("node_modules", "dist"))
            env = {**os.environ, **({"npm_config_cache": os.environ["NPM_CACHE"]} if os.environ.get("NPM_CACHE") else {})}
            for cmd in (["npm", "ci", "--no-audit", "--no-fund", "--ignore-scripts"], ["npx", "tsc"]):
                p = run(cmd, check=False, cwd=rdir, env=env, timeout=900)
                (ctx.work / "logs" / f"build-router-{v}.log").open("a").write(p.stdout + p.stderr)
                if p.returncode:
                    raise RuntimeError(f"router build failed for {v}: {' '.join(cmd)}; see logs/build-router-{v}.log")
            (rdir / ".sha").write_text(src[v]["sha"])
        out[v] = {"board_image": tag, "router_dist": str(dist)}
    return out


# ------------------------------------------------------------------------------------------------ one stack
class Stack:
    """A database container and a board container on a network of their own, for one version."""

    def __init__(self, ctx: Ctx, version: str, tag: str, builds, mysql_tpl: str | None):
        self.ctx, self.name_v = ctx, version
        self.v = "old" if version == "old" else "new"      # which kind of database; "base" is a NEW stack
        self.name = f"agensh-bench-{ctx.run_id}-{tag}"
        self.net, self.db, self.board = self.name + "-net", self.name + "-db", self.name + "-board"
        self.vol = self.name + "-data"
        self.port_board, self.port_db = free_port(), free_port()
        self.dir = ctx.work / "run" / self.name
        self.secret = secrets.token_hex(24)
        self.db_pw = ctx.db_pw      # one per run: a MySQL data directory cloned from the template keeps its password
        self.admin = secrets.token_hex(24)
        self.builds = builds[version]
        self.mysql_tpl = mysql_tpl
        self.base = f"http://127.0.0.1:{self.port_board}"
        self.expected_notes = {}
        self.expected_events = {}
        self.failed_requests = {}
        self.key_dir = self.dir / "key"
        self.dir.mkdir(parents=True, exist_ok=True)

    # -- naming
    @property
    def db_kind(self):
        return "mysql" if self.v == "old" else "relata"

    def label_args(self):
        return ["--label", self.ctx.label]

    def _members_json(self):
        return json.dumps({b: a for b, a in BOARDS.items()}, separators=(",", ":"))

    def _write_env(self):
        board = {"BOARD_LISTEN_PORT": "8660", "BOARD_LIFECYCLE_DIR": "/data/lifecycle", "BOARD_ACP_ROOT": "/data/acp",
                 "SECRET_SERVICE_INTERNAL_AUTH": self.secret, "SYSTEM_AGENTS": "", "BOARD_MEMBERS_JSON": self._members_json()}
        if self.v == "old":
            board["MYSQL_DSN"] = f"mysql://agensh:{self.db_pw}@mysql:3306/agensh"
            write_private(self.dir / "db.env", f"MYSQL_ROOT_PASSWORD={self.db_pw}\nMYSQL_DATABASE=agensh\nMYSQL_USER=agensh\nMYSQL_PASSWORD={self.db_pw}\n")
        else:
            board.update(RELATA_URL="http://relata:8080", RELATA_TOKEN_FILE="/run/relata/board.key")
            write_private(self.dir / "db.env", (
                f"RELATA_HTTP_BIND=0.0.0.0:8080\nRELATA_ADMIN_TOKEN={self.admin}\nRELATA_PLAINTEXT_OK=true\n"
                "RELATA_ENCRYPTION_AT_REST=false\nRELATA_MEMORY_BUDGET_MB=2048\n"))
        write_private(self.dir / "board.env", "".join(f"{k}={v}\n" for k, v in board.items()))

    # -- lifecycle
    def up(self):
        ctx = self.ctx
        self._write_env()
        docker("network", "create", *self.label_args(), self.net)
        ctx.networks.append(self.net)
        docker("volume", "create", *self.label_args(), self.vol)
        ctx.volumes.append(self.vol)
        if self.v == "old" and self.mysql_tpl:
            docker("run", "--rm", "-v", f"{self.mysql_tpl}:/from:ro", "-v", f"{self.vol}:/to", "--entrypoint", "sh",
                   MYSQL_IMAGE, "-c", "cp -a /from/. /to/")
        t0 = time.monotonic()
        self._run_db()
        t_db = self._wait_db() - t0
        if self.v == "new":
            self._make_key()
        self._run_board()
        t_board = self._wait_board()
        return {"db_ready_s": t_db, "board_healthy_s": t_board - t0, "total_s": t_board - t0}

    def _limits(self, kind):
        return ["--cpus", LIMITS[f"{kind}_cpus"], "--memory", LIMITS[f"{kind}_mem"], "--memory-swap", LIMITS[f"{kind}_mem"]]

    def _run_db(self, init=False):
        args = ["run", "-d", "--name", self.db, "--network", self.net, *self.label_args(), *self._limits("db"),
                "--env-file", str(self.dir / "db.env"), "-p", f"127.0.0.1:{self.port_db}:{3306 if self.v == 'old' else 8080}"]
        if self.v == "old":
            # The settings core/tools/gen_compose_prod.py had at b1b4a11 (durable: MySQL's defaults of
            # innodb_flush_log_at_trx_commit=1 and sync_binlog=1 are not changed).
            args += ["--network-alias", "mysql", "-v", f"{self.vol}:/var/lib/mysql"]
            if init:
                args += ["-v", f"{self.ctx.work / 'old-init'}:/docker-entrypoint-initdb.d:ro"]
            args += [MYSQL_IMAGE, "--innodb-use-native-aio=0", "--max-connections=1000", "--innodb-buffer-pool-size=134217728"]
        else:
            # The settings of the new generator's `relata` service; RelataDB's own defaults for durability.
            args += ["--network-alias", "relata", "--stop-timeout", "90", "-v", f"{self.vol}:/data/relata", RELATA_IMAGE]
        self.ctx.containers.append(self.db)
        docker(*args)

    def _run_board(self):
        args = ["run", "-d", "--name", self.board, "--network", self.net, *self.label_args(), *self._limits("board"),
                "--env-file", str(self.dir / "board.env"), "-p", f"127.0.0.1:{self.port_board}:8660"]
        if self.v == "new":
            args += ["-v", f"{self.key_dir}:/run/relata:ro"]
        args.append(self.builds["board_image"])
        self.ctx.containers.append(self.board)
        docker(*args)

    def _make_key(self):
        self.key_dir.mkdir(parents=True, exist_ok=True)
        os.chmod(self.key_dir, 0o777)
        docker("run", "--rm", "--network", f"container:{self.db}", "--env-file", str(self.dir / "db.env"),
               "-v", f"{self.ctx.work / self.name_v / 'core/docker/relata/token.sh'}:/opt/agensh/token.sh:ro",
               "-v", f"{self.key_dir}:/run/relata", "--entrypoint", "/bin/sh", RELATA_IMAGE, "/opt/agensh/token.sh")

    def relata_token(self):
        return (self.key_dir / "board.key").read_text().strip()

    def _wait_db(self, timeout=300):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if self.v == "new":
                try:
                    http("GET", f"http://127.0.0.1:{self.port_db}/health/ready", timeout=2)
                    return time.monotonic()
                except Exception:
                    time.sleep(0.05)
            else:
                p = docker("exec", self.db, "sh", "-c", "MYSQL_PWD=$MYSQL_ROOT_PASSWORD mysqladmin ping -h 127.0.0.1 -P 3306 --protocol=TCP -uroot",
                           check=False, timeout=20)
                if p.returncode == 0:
                    return time.monotonic()
                time.sleep(0.1)
        raise RuntimeError(f"{self.db_kind} did not become ready")

    def _wait_board(self, timeout=300):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            try:
                http("GET", self.base + "/healthz", timeout=2)
                return time.monotonic()
            except Exception:
                if docker("inspect", "-f", "{{.State.Running}}", self.board, check=False).stdout.strip() == "false":
                    break
                time.sleep(0.05)
        tail = docker("logs", "--tail", "15", self.board, check=False)
        raise RuntimeError("board did not become healthy: " + (tail.stdout + tail.stderr)[-600:])

    def stop_board(self):
        t = time.monotonic()
        docker("stop", "-t", "60", self.board)
        return time.monotonic() - t

    def start_board(self):
        t = time.monotonic()
        docker("start", self.board)
        return self._wait_board() - t

    def restart_board(self):
        stop = self.stop_board()
        return {"stop_s": stop, "healthy_s": self.start_board()}

    def restart_all(self, kill=False):
        """Both containers, as a stack restart: the board first off, the database last off and first on."""
        out = {}
        t = time.monotonic()
        if kill:
            docker("kill", self.board, self.db)
        else:
            docker("stop", "-t", "60", self.board)
            docker("stop", "-t", "90", self.db)
        out["stop_s"] = time.monotonic() - t
        t = time.monotonic()
        docker("start", self.db)
        out["db_ready_s"] = self._wait_db() - t
        docker("start", self.board)
        out["healthy_s"] = self._wait_board() - t
        return out

    def down(self):
        for c in (self.board, self.db):
            docker("rm", "-f", "-v", c, check=False)
        docker("network", "rm", self.net, check=False)
        docker("volume", "rm", "-f", self.vol, check=False)

    # -- observation
    def _cpu_usec(self, c):
        out = docker("exec", c, "cat", "/sys/fs/cgroup/cpu.stat", check=False).stdout
        m = re.search(r"usage_usec (\d+)", out)
        return int(m.group(1)) if m else None

    def cpu_sample(self):
        with cf.ThreadPoolExecutor(2) as ex:
            t = time.monotonic()
            b, d = ex.map(self._cpu_usec, (self.board, self.db))
        return t, b, d

    def memory(self):
        out = {}
        for role, c in (("board", self.board), ("db", self.db)):
            rss = docker("exec", c, "sh", "-c", "cat /proc/[0-9]*/status 2>/dev/null | grep ^VmRSS", check=False).stdout
            kb = sum(int(x) for x in re.findall(r"VmRSS:\s+(\d+)", rss))
            cg = docker("exec", c, "sh", "-c", "cat /sys/fs/cgroup/memory.current; grep -E '^(anon|file) ' /sys/fs/cgroup/memory.stat", check=False).stdout.split("\n")
            stat = {l.split()[0]: int(l.split()[1]) for l in cg[1:] if l.strip()}
            out[role] = {"rss_mb": kb / 1024, "cgroup_mb": int(cg[0]) / 1048576 if cg[0].strip().isdigit() else None,
                         "anon_mb": stat.get("anon", 0) / 1048576, "page_cache_mb": stat.get("file", 0) / 1048576}
        return out

    def oom(self):
        r = {}
        for role, c in (("board", self.board), ("db", self.db)):
            p = docker("inspect", "-f", "{{.State.OOMKilled}} {{.RestartCount}} {{.State.Running}}", c, check=False).stdout.split()
            r[role] = {"oom_killed": p[0] == "true", "restarts": int(p[1]), "running": p[2] == "true"} if len(p) == 3 else None
        return r

    def grep_total(self, board, viewer):
        types = urllib.parse.quote("FACT|OBSERVED|FAIL")
        return http("GET", f"{self.base}/board/{board}/grep?viewer={viewer}&types={types}&limit=1", timeout=120)["total"]

    def db_note_count(self, board):
        if self.v == "old":
            out = docker("exec", self.db, "sh", "-c",
                         f"MYSQL_PWD=$MYSQL_ROOT_PASSWORD mysql -uroot -N -B agensh -e \"SELECT COUNT(*) FROM board_gists WHERE board_id='{board}'\"").stdout
            return int(out.strip())
        url, hdr = f"http://127.0.0.1:{self.port_db}/v1/query", {"Authorization": f"Bearer {self.relata_token()}"}
        n, last = 0, ""
        while True:
            rows = http("POST", url, {"sql": "SELECT id, board_id FROM AgenshGist WHERE id > $1 ORDER BY id LIMIT 1000", "params": [last]}, hdr, 120).get("data") or []
            n += sum(1 for r in rows if r["board_id"] == board)
            if len(rows) < 1000:
                return n
            last = str(rows[-1]["id"])

    def event_counts(self):
        """agent -> {state: n}, read from the store itself."""
        if self.v == "old":
            out = docker("exec", self.db, "sh", "-c",
                         "MYSQL_PWD=$MYSQL_ROOT_PASSWORD mysql -uroot -N -B agensh -e \"SELECT agent,state,COUNT(*) FROM events GROUP BY agent,state\"").stdout
            res = {}
            for line in out.strip().splitlines():
                a, s, n = line.split("\t")
                res.setdefault(a, {})[s] = int(n)
            return res
        return http("GET", self.base + "/system/events/counts", headers={"X-Internal-Auth": self.secret})["counts"]

    # -- the load generator
    def drive(self, mode, window_s, warmup_s, cpu=True, **params):
        a = self.ctx.args
        cfg = {"mode": mode, "base": self.base, "secret": self.secret, "version": self.v, "router_dist": self.builds["router_dist"],
               "mysql_uri": f"mysql://agensh:{self.db_pw}@127.0.0.1:{self.port_db}/agensh", "window_s": window_s,
               "warmup_s": warmup_s, "detail_kind": a.detail_kind, "mix": {**MIX, "human_scale": a.mix_human_scale}, **params}
        stem = self.dir / f"drv-{mode}-{secrets.token_hex(3)}"
        cfg["out"] = str(stem) + ".out.json"
        write_private(Path(str(stem) + ".cfg.json"), json.dumps(cfg))
        proc = subprocess.Popen(["node", str(HERE / "driver.mjs"), str(stem) + ".cfg.json"], stdout=subprocess.PIPE,
                                stderr=open(str(stem) + ".err", "w"), text=True)
        marks = {}
        timer = threading.Timer(window_s + warmup_s + 300, proc.kill)
        timer.start()
        for line in proc.stdout:
            line = line.strip()
            if cpu and line in ("T0", "T1"):
                marks[line] = self.cpu_sample()
        proc.wait()
        timer.cancel()
        if not Path(cfg["out"]).exists():
            raise RuntimeError(f"driver {mode} died: {Path(str(stem) + '.err').read_text()[-500:]}")
        res = json.loads(Path(cfg["out"]).read_text())
        if not res.get("ok"):
            raise RuntimeError(f"driver {mode} failed: {res.get('error', '')[-600:]}")
        cpu = None
        if "T0" in marks and "T1" in marks:
            (t0, b0, d0), (t1, b1, d1) = marks["T0"], marks["T1"]
            if None not in (b0, b1, d0, d1) and t1 > t0:
                cpu = {"board_cores": (b1 - b0) / 1e6 / (t1 - t0), "db_cores": (d1 - d0) / 1e6 / (t1 - t0)}
        for f in (cfg["out"], str(stem) + ".cfg.json", str(stem) + ".err"):
            try:
                os.unlink(f)
            except OSError:
                pass
        res["cpu"] = cpu
        return res


def make_mysql_template(ctx: Ctx, builds):
    """First boot of MySQL on an empty data directory (the init scripts), kept as a template volume: each stack
    starts from a copy, so the ~25 s of initialisation is not paid for every stack; it is measured once."""
    tpl = f"agensh-bench-{ctx.run_id}-mysql-tpl"
    docker("volume", "create", "--label", ctx.label, tpl)
    ctx.volumes.append(tpl)
    s = Stack(ctx, "old", "tpl", builds, None)
    s.vol = tpl
    s._write_env()
    docker("network", "create", "--label", ctx.label, s.net)
    ctx.networks.append(s.net)
    t0 = time.monotonic()
    s._run_db(init=True)
    t = s._wait_db() - t0
    docker("stop", "-t", "120", s.db)
    docker("rm", "-f", s.db, check=False)
    docker("network", "rm", s.net, check=False)
    return tpl, t


# ------------------------------------------------------------------------------------------------ the phases
class Run:
    def __init__(self, version, rep, kind):
        self.d = {"version": version, "rep": rep, "kind": kind, "cells": [], "checks": [], "errors": []}

    def cell(self, cid, phase, params, res, extra=None):
        self.d["cells"].append({"id": cid, "phase": phase, "params": params, "result": res, **(extra or {})})

    def check(self, name, ok, detail=""):
        self.d["checks"].append({"name": name, "ok": bool(ok), "detail": detail})
        if not ok:
            log(f"   CHECK FAILED: {name}: {detail}")

    def guard(self, what, fn):
        try:
            return fn()
        except Exception as e:  # a failed cell is recorded and the run goes on
            self.d["errors"].append({"what": what, "error": str(e)[-800:]})
            log(f"   ERROR in {what}: {str(e)[-300:]}")
            return None


def sum_errors(res):
    return sum(o.get("errors", 0) for o in res.get("ops", {}).values())


def phase_writes(st: Stack, run: Run, cfg):
    for label, size in (("small", 0), ("large", LARGE_DETAIL)):
        for c in cfg["conc"]:
            def one():
                res = st.drive("notes", cfg["window"], cfg["warmup"], board="w", agents=BOARDS["w"], concurrency=c, detail_bytes=size)
                st.expected_notes["w"] = st.expected_notes.get("w", 0) + res["admitted"]
                stored = st.grep_total("w", "ww0")
                errs = sum_errors(res)
                st.failed_requests["w"] = st.failed_requests.get("w", 0) + errs
                run.check(f"notes {label} c={c}: stored == acknowledged", st.expected_notes["w"] <= stored <= st.expected_notes["w"] + errs,
                          f"acknowledged {st.expected_notes['w']}, board holds {stored}, failed requests {errs}")
                if size:
                    run.check(f"notes {label} c={c}: a large detail reads back whole", (res.get("detail_check") or {}).get("ok"), str(res.get("detail_check")))
                run.cell(f"notes|detail={label}|c={c}", "notes", {"detail": label, "concurrency": c}, res)
                ops = res["ops"]["note"]
                log(f"   notes {label:5} c={c:<3} {ops['per_s']:8.1f}/s p50 {f(ops['p50'])} p99 {f(ops['p99'])} ms err {ops['errors']}")
            run.guard(f"notes {label} c={c}", one)
    def db_rows():
        got, exp = st.db_note_count("w"), st.expected_notes.get("w", 0)
        run.check("notes: database rows == acknowledged", exp <= got <= exp + st.failed_requests.get("w", 0), f"database {got}, acknowledged {exp}")
    run.guard("db note count", db_rows)
    run.d["memory_after_writes"] = run.guard("memory", st.memory)


def check_events(st: Stack, run: Run, name, per_agent, tolerate):
    for a, n in per_agent.items():
        st.expected_events[a] = st.expected_events.get(a, 0) + n
    counts = st.event_counts()
    bad = []
    for a, n in st.expected_events.items():
        got = counts.get(a, {})
        other = sum(v for k, v in got.items() if k != "sent")
        if not (n <= got.get("sent", 0) <= n + tolerate) or other:
            bad.append(f"{a}: expected {n} sent, store has {got}")
    run.check(f"{name}: every event delivered exactly once, none left open", not bad, "; ".join(bad[:4]))


def phase_router(st: Stack, run: Run, cfg):
    for n in cfg["router_agents"]:
        def one():
            res = st.drive("router", cfg["window"], cfg["warmup"], agents_n=n)
            run.check(f"router n={n}: batches hold the ingested event, claims are 1, nothing shown", res["wrong"] == 0, "; ".join(res["wrong_samples"]))
            check_events(st, run, f"router n={n}", res["per_agent"], sum_errors(res))
            run.cell(f"router|agents={n}", "router", {"agents": n}, res)
            c = res["ops"]["cycle"]
            log(f"   router n={n:<3} {c['per_s']:8.1f} cycles/s p50 {f(c['p50'])} p99 {f(c['p99'])} ms err {c['errors']}")
        run.guard(f"router n={n}", one)
    for n in cfg["idle_agents"]:
        def idle():
            res = st.drive("idle", cfg["idle_window"], cfg["warmup"], agents_n=n)
            run.check(f"idle n={n}: no event appeared from nowhere", res["wrong"] == 0, "; ".join(res["wrong_samples"]))
            run.cell(f"idle|agents={n}", "idle", {"agents": n}, res)
            o = res["ops"]["idle_poll"]
            log(f"   idle   n={n:<3} {o['per_s']:7.1f} polls/s p50 {f(o['p50'])} p99 {f(o['p99'])} ms cpu {res['cpu']}")
        run.guard(f"idle n={n}", idle)


def phase_mixed(st: Stack, run: Run, cfg):
    for n in cfg["mixed"]:
        def one():
            res = st.drive("mixed", cfg["mixed_window"], cfg["mixed_warmup"], workers=n, board="mix", agent_prefix="mx")
            st.expected_notes["mix"] = st.expected_notes.get("mix", 0) + res["admitted"]
            stored = st.grep_total("mix", "mx0")
            errs = sum_errors(res)
            run.check(f"mixed n={n}: stored notes == acknowledged", st.expected_notes["mix"] <= stored <= st.expected_notes["mix"] + errs,
                      f"acknowledged {st.expected_notes['mix']}, board holds {stored}")
            run.check(f"mixed n={n}: event cycles consistent", res["wrong"] == 0, "; ".join(res["wrong_samples"]))
            check_events(st, run, f"mixed n={n}", res["per_agent"], errs)
            run.cell(f"mixed|workers={n}", "mixed", {"workers": n}, res)
            log(f"   mixed  n={n:<3} pending p50 {res['ops'].get('pending', {}).get('p50')} cpu {res['cpu']} err {errs}")
        run.guard(f"mixed n={n}", one)


READS = ("pending_clear", "snapshot", "snapshot_fresh", "read", "grep")


def lifecycle_fresh(ctx, version, rep, builds, tpl, cfg):
    run = Run(version, rep, "fresh")
    st = Stack(ctx, version, f"f{rep}{version[0]}", builds, tpl)
    log(f"== rep {rep} {version.upper()}: fresh stack, load {os.getloadavg()[0]:.1f}")
    try:
        run.d["load_avg_1m"] = os.getloadavg()[0]
        run.d["startup_empty"] = st.up()
        log(f"   up in {run.d['startup_empty']['total_s']:.1f} s (db {run.d['startup_empty']['db_ready_s']:.1f} s)")
        phase_writes(st, run, cfg)
        phase_router(st, run, cfg)
        phase_mixed(st, run, cfg)
        run.d["oom"] = st.oom()
        run.check("no container was OOM-killed or restarted", all(v and not v["oom_killed"] and v["restarts"] == 0 and v["running"] for v in run.d["oom"].values()), json.dumps(run.d["oom"]))
    except Exception as e:
        run.d["errors"].append({"what": "lifecycle", "error": str(e)[-800:]})
        log(f"   ERROR {e}")
    finally:
        st.down()
    return run.d


def lifecycle_scale(ctx, version, rep, builds, tpl, cfg):
    run = Run(version, rep, "scale")
    st = Stack(ctx, version, f"s{rep}{version[0]}", builds, tpl)
    log(f"== rep {rep} {version.upper()}: scale stack, load {os.getloadavg()[0]:.1f}")
    sizes = cfg["sizes"]
    run.d["sizes"] = sizes
    seeded = widgets = 0
    try:
        run.d["startup_empty"] = st.up()
        for size in sizes:
            def stage():
                nonlocal seeded, widgets
                need = size - seeded
                res = st.drive("seed", 0, 0, board="r", agents=BOARDS["r"][:8], count=need, concurrency=64)
                seeded += res["admitted"]
                widgets += math.ceil(need / 10)
                stored = st.grep_total("r", "rd0")
                run.check(f"size {size}: stored == acknowledged", seeded <= stored <= seeded + res["failed"], f"acknowledged {seeded}, board holds {stored}, failed {res['failed']}")
                dbn = st.db_note_count("r")
                run.check(f"size {size}: database rows == board's count", dbn == stored, f"db {dbn}, board {stored}")
                run.cell(f"seed|size={size}", "seed", {"size": size}, res)
                log(f"   seeded to {size}: {res['per_s']:.0f} notes/s, failed {res['failed']}")
                for ep in READS:
                    def one(ep=ep):
                        r = st.drive("reads", cfg["read_window"], 0.5, endpoint=ep, board="r", agents=BOARDS["r"][8:16],
                                     concurrency=8, expect_total=widgets if ep == "grep" else None)
                        run.check(f"size {size} {ep}: answers are right", r["unexpected_notices"] == 0 and r["wrong_grep_total"] == 0 and r["ops"][ep]["errors"] == 0,
                                  f"unexpected notices {r['unexpected_notices']}, wrong grep totals {r['wrong_grep_total']}, errors {r['ops'][ep]['errors']}")
                        run.cell(f"reads|endpoint={ep}|size={size}", "reads", {"endpoint": ep, "size": size}, r)
                        o = r["ops"][ep]
                        log(f"   {ep:14} @{size:<6} {o['per_s']:8.1f}/s p50 {f(o['p50'], 2)} p99 {f(o['p99'], 2)} ms err {o['errors']}")
                    run.guard(f"reads {ep} {size}", one)
                if size in cfg["startup_sizes"]:
                    mem = {"after_reads": st.memory()}
                    sb = st.restart_board()
                    total = st.grep_total("r", "rd0")
                    run.check(f"size {size}: board restart keeps every note", total == seeded, f"{total} of {seeded}")
                    mem["after_board_restart"] = st.memory()
                    sa = st.restart_all()
                    total = st.grep_total("r", "rd0")
                    run.check(f"size {size}: stack restart keeps every note", total == seeded, f"{total} of {seeded}")
                    mem["after_stack_restart"] = st.memory()
                    run.cell(f"startup|size={size}", "startup", {"size": size}, {"board_restart": sb, "stack_restart": sa, "memory": mem})
                    log(f"   startup @{size}: board {sb['healthy_s']:.1f} s, stack {sa['healthy_s']:.1f} s; mem {mem['after_stack_restart']}")
                    if cfg["crash_check"] and rep == 0 and size == cfg["startup_sizes"][0]:
                        r2 = st.drive("seed", 0, 0, board="r", agents=BOARDS["r"][:8], count=300, concurrency=64)
                        seeded += r2["admitted"]
                        widgets += 30
                        kk = st.restart_all(kill=True)
                        total = st.grep_total("r", "rd0")
                        run.check("crash: every acknowledged note survives SIGKILL of board and database", total == seeded, f"{total} of {seeded}")
                        run.cell("crash", "crash", {}, {"restart": kk, "acknowledged": seeded, "found": total})
            run.guard(f"stage {size}", stage)
        run.d["oom"] = st.oom()
    except Exception as e:
        run.d["errors"].append({"what": "lifecycle", "error": str(e)[-800:]})
        log(f"   ERROR {e}")
    finally:
        st.down()
    return run.d



# ------------------------------------------------------------------------------------------------ paired mode
# OLD, BASE (the migration as committed) and NEW (the working tree) are up together with the same limits; only one is
# under load at a time. Each cell is run in short rounds, the order of the three rotated (and reversed every third round),
# so that a slow minute of the machine hits all three alike; the numbers compared are the ratios inside one round.
#
# The rule that calls a difference, fixed before any result was looked at: a ratio is oriented so that above 1 means
# the first of the pair is better (throughput a/b, latency b/a). "better" when at least 85 % of the rounds are above 1.05
# and the median is above 1.10; "worse" when at least 85 % are below 1/1.05 and the median is below 1/1.10; anything else
# (rounds that disagree, or a difference under 10 %) is "no verdict". Fewer than 5 usable rounds: "n/a".
PAIRED_VERSIONS = ("old", "base", "new")
AGREE, MARGIN, MEDIAN_MIN = 0.85, 1.05, 1.10


def rotate(versions, r):
    k = r % len(versions)
    seq = list(versions[k:]) + list(versions[:k])
    return seq[::-1] if (r // len(versions)) % 2 else seq


def judge(ratios):
    r = [x for x in ratios if x]
    if len(r) < 5:
        return "n/a"
    med = statistics.median(r)
    n = len(r)
    if sum(x > MARGIN for x in r) >= math.ceil(AGREE * n) and med > MEDIAN_MIN:
        return "BETTER"
    if sum(x < 1 / MARGIN for x in r) >= math.ceil(AGREE * n) and med < 1 / MEDIAN_MIN:
        return "WORSE"
    return "no verdict"


def ratios(rounds, a, b, getter, higher):
    out = []
    for rd in rounds:
        try:
            x, y = getter(rd["results"][a]), getter(rd["results"][b])
        except (KeyError, TypeError):
            continue
        if x and y:
            out.append(x / y if higher else y / x)
    return out


class Paired:
    def __init__(self, ctx, builds, tpl, cfg):
        self.ctx, self.cfg, self.tpl, self.builds = ctx, cfg, tpl, builds
        self.stacks = {v: Stack(ctx, v, f"p{v}", builds, tpl) for v in PAIRED_VERSIONS}
        self.cells, self.checks, self.errors, self.startup = [], [], [], []
        self.widgets = {}

    def check(self, name, ok, detail=""):
        self.checks.append({"name": name, "ok": bool(ok), "detail": detail})
        if not ok:
            log(f"   CHECK FAILED: {name}: {detail}")

    def each(self, fn):
        """fn(version, stack) for the three stacks, at the same time (for set-up only, never for a measurement)."""
        with cf.ThreadPoolExecutor(3) as ex:
            futures = {v: ex.submit(fn, v, st) for v, st in self.stacks.items()}
            return {v: f.result() for v, f in futures.items()}

    def cell(self, cid, phase, params, runner, post=None, rounds=None):
        rounds = rounds or self.cfg["rounds"]
        done = []
        for r in range(rounds):
            row = {}
            for v in rotate(PAIRED_VERSIONS, r):
                try:
                    row[v] = runner(self.stacks[v])
                except Exception as e:
                    self.errors.append({"what": f"{cid} round {r} {v}", "error": str(e)[-500:]})
                    log(f"   ERROR {cid} r{r} {v}: {str(e)[-200:]}")
            done.append({"order": rotate(PAIRED_VERSIONS, r), "results": row})
        if post:
            try:
                post()
            except Exception as e:
                self.errors.append({"what": f"{cid} check", "error": str(e)[-500:]})
        self.cells.append({"id": cid, "phase": phase, "params": params, "rounds": done})
        log(f"   {cid}: {rounds} rounds")

    def verify_notes(self, board):
        for v, st in self.stacks.items():
            stored = st.grep_total(board, "ww0" if board == "w" else "mx0")
            exp, failed = st.expected_notes.get(board, 0), st.failed_requests.get(board, 0)
            self.check(f"{v} {board}: stored notes == acknowledged", exp <= stored <= exp + failed, f"acknowledged {exp}, board holds {stored}, failed {failed}")

    def verify_events(self, name):
        for v, st in self.stacks.items():
            counts, bad = st.event_counts(), []
            for a, n in st.expected_events.items():
                got = counts.get(a, {})
                other = sum(x for k, x in got.items() if k != "sent")
                if not (n <= got.get("sent", 0) <= n + st.failed_requests.get("events", 0)) or other:
                    bad.append(f"{a}: expected {n}, store has {got}")
            self.check(f"{v} {name}: every event delivered exactly once, none left open", not bad, "; ".join(bad[:3]))


def paired_phases(P: Paired, cfg):
    W, WU = cfg["window"], cfg["warmup"]

    def notes(size, c):
        def run(st):
            res = st.drive("notes", W, WU, cpu=False, board="w", agents=BOARDS["w"], concurrency=c, detail_bytes=size)
            st.expected_notes["w"] = st.expected_notes.get("w", 0) + res["admitted"]
            st.failed_requests["w"] = st.failed_requests.get("w", 0) + sum_errors(res)
            if size:
                P.check(f"{st.name_v} notes large c={c}: a large detail reads back whole", (res.get("detail_check") or {}).get("ok"), str(res.get("detail_check")))
            return res
        return run

    def routed(n):
        def run(st):
            res = st.drive("router", W, WU, cpu=False, agents_n=n)
            P.check(f"{st.name_v} router n={n}: batches hold the ingested event", res["wrong"] == 0, "; ".join(res["wrong_samples"]))
            for a, k in res["per_agent"].items():
                st.expected_events[a] = st.expected_events.get(a, 0) + k
            st.failed_requests["events"] = st.failed_requests.get("events", 0) + sum_errors(res)
            return res
        return run

    for label, size in (("small", 0), ("large", LARGE_DETAIL)):
        for c in cfg["conc"]:
            P.cell(f"notes|detail={label}|c={c}", "notes", {"detail": label, "concurrency": c}, notes(size, c))
    P.verify_notes("w")
    for n in cfg["router_agents"]:
        P.cell(f"router|agents={n}", "router", {"agents": n}, routed(n))
    P.verify_events("router")
    for n in cfg["idle_agents"]:
        P.cell(f"idle|agents={n}", "idle", {"agents": n}, lambda st, n=n: st.drive("idle", cfg["idle_window"], cfg["idle_warmup"], agents_n=n), rounds=cfg["rounds"])

    def mixed(n):
        def run(st):
            res = st.drive("mixed", cfg["mixed_window"], cfg["mixed_warmup"], workers=n, board="mix", agent_prefix="mx")
            st.expected_notes["mix"] = st.expected_notes.get("mix", 0) + res["admitted"]
            st.failed_requests["mix"] = st.failed_requests.get("mix", 0) + sum_errors(res)
            P.check(f"{st.name_v} mixed n={n}: event cycles consistent", res["wrong"] == 0, "; ".join(res["wrong_samples"]))
            for a, k in res["per_agent"].items():
                st.expected_events[a] = st.expected_events.get(a, 0) + k
            st.failed_requests["events"] = st.failed_requests.get("events", 0) + sum_errors(res)
            return res
        return run
    for n in cfg["mixed"]:
        P.cell(f"mixed|workers={n}", "mixed", {"workers": n}, mixed(n))
    P.verify_notes("mix")
    P.verify_events("mixed")

    def reading(ep, size):
        def run(st):
            res = st.drive("reads", cfg["read_window"], cfg["read_warmup"], cpu=False, endpoint=ep, board=f"r{size}",
                           agents=BOARDS[f"r{size}"][8:], concurrency=8, expect_total=P.widgets[size] if ep == "grep" else None)
            P.check(f"{st.name_v} {size} {ep}: answers are right", res["unexpected_notices"] == 0 and res["wrong_grep_total"] == 0 and res["ops"][ep]["errors"] == 0,
                    f"unexpected notices {res['unexpected_notices']}, wrong grep totals {res['wrong_grep_total']}, errors {res['ops'][ep]['errors']}")
            return res
        return run
    for size in cfg["sizes"]:
        for ep in READS:
            P.cell(f"reads|endpoint={ep}|size={size}", "reads", {"endpoint": ep, "size": size}, reading(ep, size))


def paired_seed(P: Paired, sizes):
    def seed(v, st):
        out = {}
        for size in sizes:
            res = st.drive("seed", 0, 0, cpu=False, board=f"r{size}", agents=BOARDS[f"r{size}"][:8], count=size, concurrency=64)
            out[size] = res
        return out
    seeded = P.each(seed)
    for v, by_size in seeded.items():
        for size, res in by_size.items():
            P.widgets[size] = math.ceil(size / 10)
            stored = P.stacks[v].grep_total(f"r{size}", f"rd{size}_0")
            P.check(f"{v} seed {size}: stored == acknowledged", res["admitted"] <= stored <= res["admitted"] + res["failed"] and res["admitted"] >= size - res["failed"],
                    f"acknowledged {res['admitted']}, board holds {stored}, failed {res['failed']}")
            P.cells.append({"id": f"seed|size={size}", "phase": "seed", "params": {"size": size}, "rounds": [{"order": [v], "results": {v: res}}]})


def paired_startup(P: Paired, label, rounds, stack_restart):
    for r in range(rounds):
        for v in rotate(PAIRED_VERSIONS, r):
            st = P.stacks[v]
            try:
                before = st.memory()
                sb = st.restart_board()
                after_board = st.memory()
                sa = st.restart_all() if stack_restart else None
                P.startup.append({"label": label, "round": r, "version": v, "board_restart": sb, "stack_restart": sa,
                                  "memory_before": before, "memory_after_board_restart": after_board, "memory_after": st.memory()})
                log(f"   startup {label} r{r} {v}: board {sb['healthy_s']:.1f} s" + (f", stack {sa['healthy_s']:.1f} s (stop {sa['stop_s']:.1f})" if sa else ""))
            except Exception as e:
                P.errors.append({"what": f"startup {label} r{r} {v}", "error": str(e)[-400:]})


def run_paired(ctx, args, builds, tpl, cfg):
    P = Paired(ctx, builds, tpl, cfg)
    res = {"meta": None}
    try:
        for v, st in P.stacks.items():
            t = st.up()
            P.startup.append({"label": "empty", "version": v, **t})
            log(f"   {v} up in {t['total_s']:.1f} s")
        small = [s for s in cfg["sizes"] if s <= 5000]
        t0 = time.time()
        paired_seed(P, small)
        log(f"   seeded {small} in {time.time() - t0:.0f} s")
        paired_startup(P, "5,100 notes", cfg["startup_rounds"], stack_restart=False)
        big = [s for s in cfg["sizes"] if s > 5000]
        if big:
            t0 = time.time()
            paired_seed(P, big)
            log(f"   seeded {big} in {time.time() - t0:.0f} s")
            paired_startup(P, "55,100 notes", cfg["startup_rounds"], stack_restart=True)
        paired_phases(P, cfg)
        # a crash, once per stack: every acknowledged note must come back
        def crash(v, st):
            try:
                r = st.drive("seed", 0, 0, cpu=False, board="r100", agents=BOARDS["r100"][:8], count=300, concurrency=64)
                kk = st.restart_all(kill=True)
                stored = st.grep_total("r100", "rd100_0")
                P.check(f"{v} crash: every acknowledged note survives SIGKILL of board and database", stored >= 100 + r["admitted"], f"{stored} of {100 + r['admitted']}")
            except Exception as e:
                P.check(f"{v} crash: board and database come back after SIGKILL", False, str(e)[-400:])
        P.each(crash)
        for v, st in P.stacks.items():
            oom = st.oom()
            P.check(f"{v}: no container was OOM-killed or restarted", all(x and not x["oom_killed"] and x["restarts"] == 0 and x["running"] for x in oom.values()), json.dumps(oom))
    except Exception as e:
        P.errors.append({"what": "run aborted", "error": str(e)[-500:]})
        log(f"   RUN ABORTED: {str(e)[-300:]}")
    finally:
        for st in P.stacks.values():
            st.down()
    return {"cells": P.cells, "checks": P.checks, "errors": P.errors, "startup": P.startup}


PAIR_NAMES = (("new", "base", "NEW vs BASE"), ("new", "old", "NEW vs OLD"), ("base", "old", "BASE vs OLD"))


def paired_metrics(phase, cell):
    g = lambda op, k: (lambda r: r["ops"][op][k])
    if phase in ("notes",):
        return [("req/s", g("note", "per_s"), True), ("p50 ms", g("note", "p50"), False), ("p99 ms", g("note", "p99"), False)]
    if phase == "router":
        return [("cycles/s", g("cycle", "per_s"), True), ("p50 ms", g("cycle", "p50"), False), ("p99 ms", g("cycle", "p99"), False)]
    if phase == "idle":
        return [("poll p50 ms", g("idle_poll", "p50"), False), ("poll p99 ms", g("idle_poll", "p99"), False),
                ("board cores", lambda r: r["cpu"]["board_cores"], False), ("db cores", lambda r: r["cpu"]["db_cores"], False)]
    if phase == "reads":
        ep = cell["params"]["endpoint"]
        return [("req/s", g(ep, "per_s"), True), ("p50 ms", g(ep, "p50"), False), ("p99 ms", g(ep, "p99"), False)]
    if phase == "mixed":
        out = []
        for op in ("pending", "router_poll", "note", "snapshot", "turn_cycle", "grep"):
            out += [(f"{op} p50", g(op, "p50"), False), (f"{op} p99", g(op, "p99"), False)]
        return out + [("board cores", lambda r: r["cpu"]["board_cores"], False), ("db cores", lambda r: r["cpu"]["db_cores"], False)]
    return []


def pfmt(rs):
    if not rs:
        return "-"
    m = statistics.median(rs)
    agree = sum((x > 1) == (m > 1) for x in rs)
    return f"{m:.2f}x [{min(rs):.2f}-{max(rs):.2f}] {agree}/{len(rs)}"


def paired_report(results) -> str:
    cfg, P = results["meta"]["config"], results["paired"]
    L = [f"# Agensh coordination layer, paired run: OLD (MySQL, {OLD_COMMIT}), BASE ({BASE_COMMIT}, the migration as committed), NEW (working tree)", "",
         f"Run `{results['meta']['run_id']}`, {results['meta']['started']}, {cfg['rounds']} rounds per cell. The three stacks are up together with the "
         "same limits; one is under load at a time; each cell is repeated in short rounds with the order rotated (reversed every third round). "
         "Cells show the median over rounds of each version's own value, then the per-round ratios (median [min-max], rounds on the median's side / "
         "rounds used) and the verdict. A ratio above 1 always means the first version of the pair is better (throughput a/b, latency b/a, "
         "cores and memory b/a). **Rule, fixed before the results were read:** better when at least 85 % of the rounds are above 1.05 and the "
         "median is above 1.10; worse when at least 85 % are below 1/1.05 and the median is below 1/1.10; otherwise `no verdict` (rounds disagree, "
         "or under 10 %); under 5 usable rounds `n/a`. Coordination layer only: no model, no whole team run.", ""]
    failed = [c for c in P["checks"] if not c["ok"]]
    L += [f"**Correctness: {len(P['checks']) - len(failed)} of {len(P['checks'])} checks passed; {len(P['errors'])} round(s) failed to run.**", ""]
    L += [f"- FAILED: {c['name']} - {c['detail']}" for c in failed] + [f"- ERROR: {e['what']}: {e['error'][:160]}" for e in P["errors"]] + [""]
    titles = {"notes": "Note writes", "router": "Router event cycle", "idle": "Idle polling", "mixed": "Mixed load", "reads": "Reads"}
    tally = {k: 0 for k in ("BETTER", "WORSE", "no verdict", "n/a")}
    for phase in ("notes", "reads", "router", "idle", "mixed"):
        rows = []
        for cell in [c for c in P["cells"] if c["phase"] == phase]:
            for name, getter, higher in paired_metrics(phase, cell):
                vals = {v: [x for x in (_try(getter, rd["results"].get(v)) for rd in cell["rounds"]) if x is not None] for v in PAIRED_VERSIONS}
                cols = [fmt(med(vals[v]), 2 if "ms" in name or "cores" in name else 0) for v in PAIRED_VERSIONS]
                cmp = []
                for a, b, _ in PAIR_NAMES:
                    rs = ratios(cell["rounds"], a, b, lambda r, getter=getter: getter(r), higher)
                    verdict_ = judge(rs)
                    tally[verdict_] += 1
                    cmp.append(f"{pfmt(rs)} **{verdict_}**" if verdict_ in ("BETTER", "WORSE") else f"{pfmt(rs)} {verdict_}")
                rows.append([cell["id"].split("|", 1)[1].replace("|", ", "), name, *cols, *cmp])
        if rows:
            L += [f"## {titles[phase]}", "", table(rows, ["cell", "metric", "OLD", "BASE", "NEW", "NEW vs BASE", "NEW vs OLD", "BASE vs OLD"]), ""]
    L += [f"Verdict tally over all comparisons: {tally}.", ""]
    # startup
    rows = []
    for label in sorted({s["label"] for s in P["startup"] if s["label"] != "empty"}):
        by = {v: [s for s in P["startup"] if s["label"] == label and s["version"] == v] for v in PAIRED_VERSIONS}
        for name, g, hb in (("board restart to healthy s", lambda s: s["board_restart"]["healthy_s"], False), ("board stop s", lambda s: s["board_restart"]["stop_s"], False),
                            ("stack restart to healthy s", lambda s: (s["stack_restart"] or {}).get("healthy_s"), False), ("stack stop s", lambda s: (s["stack_restart"] or {}).get("stop_s"), False),
                            ("board RSS MB", lambda s: s["memory_before"]["board"]["rss_mb"], False), ("db RSS MB", lambda s: s["memory_before"]["db"]["rss_mb"], False)):
            vals = {v: [x for x in (_try(g, s) for s in by[v]) if x] for v in PAIRED_VERSIONS}
            if not any(vals.values()):
                continue
            rows.append([label, name, *[spread(vals[v], 1) for v in PAIRED_VERSIONS], *[
                (f"{statistics.median(vals[a]) and statistics.median(vals[b]) / statistics.median(vals[a]):.2f}x" if vals[a] and vals[b] else "-") for a, b in (("new", "base"), ("new", "old"))]])
    e = {v: [s["board_healthy_s"] for s in P["startup"] if s["label"] == "empty" and s["version"] == v] for v in PAIRED_VERSIONS}
    L += ["## Startup and memory", "", "Each stack restarted 3 times in rotated order; memory is read before the restart. The two stacks hold 5,100 and 55,100 notes (the 100, 5,000 and 50,000-note boards together). Ratio = first/second, so below 1 means the first is quicker or smaller.", "",
          table(rows, ["notes", "measure", "OLD", "BASE", "NEW", "NEW/BASE", "NEW/OLD"]), "",
          f"Empty stack to healthy board: OLD {spread(e['old'])} s, BASE {spread(e['base'])} s, NEW {spread(e['new'])} s.", ""]
    L += ["## Environment", "", "```json", json.dumps(results["meta"]["machine"], indent=1), "```", "",
          f"Limits per container: {json.dumps(LIMITS)}. Source hashes: " + json.dumps({k: v["sha"] for k, v in results["meta"]["sources"].items()}), ""]
    return "\n".join(L)


def _try(fn, arg):
    try:
        return fn(arg) if arg is not None else None
    except (KeyError, TypeError):
        return None


# ------------------------------------------------------------------------------------------------ the report
def machine():
    def sc(*a):
        return run(list(a), check=False).stdout.strip()
    info = docker("info", "--format", "{{.NCPU}}|{{.MemTotal}}|{{.ServerVersion}}|{{.OperatingSystem}}|{{.KernelVersion}}", check=False).stdout.strip().split("|")
    others = docker("ps", "--format", "{{.Names}}", check=False).stdout.split()
    return {
        "host": platform.platform(), "cpu": sc("sysctl", "-n", "machdep.cpu.brand_string"), "host_cpus": os.cpu_count(),
        "host_mem_gb": round(int(sc("sysctl", "-n", "hw.memsize") or 0) / 2**30, 1),
        "docker_vm": {"cpus": info[0], "mem_gb": round(int(info[1]) / 2**30, 1), "server": info[2], "os": info[3], "kernel": info[4]} if len(info) == 5 else info,
        "docker_containers_running_before": len([n for n in others if not n.startswith("agensh-bench-")]),
        "load_avg_start": os.getloadavg(), "node": sc("node", "-v"), "python": platform.python_version(),
        "note": "Docker Desktop: containers run in a VM; ports are forwarded to loopback. Other workloads on the machine are not stopped.",
    }


def cells(results, version, cid):
    out = []
    for r in results["runs"]:
        if r["version"] == version:
            out += [c for c in r["cells"] if c["id"] == cid]
    return out


def vals(cs, getter):
    out = []
    for c in cs:
        try:
            v = getter(c["result"])
        except (KeyError, TypeError):
            v = None
        if v is not None:
            out.append(v)
    return out


def fmt(v, d=1):
    if v is None:
        return "-"
    if v >= 1000:
        return f"{v:,.0f}"
    return f"{v:.{d}f}"


def spread(v, d=1):
    return "-" if not v else (f"{fmt(statistics.median(v), d)}" + (f" [{fmt(min(v), d)}-{fmt(max(v), d)}]" if len(v) > 1 and min(v) != max(v) else ""))


def verdict(o, n, higher_better):
    """NEW against OLD by medians; '~' when the two runs' ranges overlap or the difference is under 10 %."""
    if not o or not n:
        return "-"
    mo, mn = statistics.median(o), statistics.median(n)
    if mo == 0 or mn == 0:
        return "-"
    ratio = mn / mo
    overlap = min(max(o), max(n)) >= max(min(o), min(n))
    if overlap and (len(o) > 1 or len(n) > 1) or abs(ratio - 1) < 0.10:
        tag = "~"
    else:
        tag = "NEW better" if (ratio > 1) == higher_better else "**NEW WORSE**"
    return f"{ratio:.2f}x {tag}"


def table(rows, header):
    return "\n".join(["| " + " | ".join(header) + " |", "|" + "|".join("---" for _ in header) + "|", *("| " + " | ".join(map(str, r)) + " |" for r in rows)])


def report(results) -> str:
    cfg = results["meta"]["config"]
    L = []
    nr = len({(r["rep"]) for r in results["runs"]})
    L += [f"# Agensh coordination layer: OLD (MySQL, {OLD_COMMIT}) against NEW (RelataDB behind the board)", "",
          f"Run `{results['meta']['run_id']}`, {results['meta']['started']}. {nr} repetition(s), order of OLD and NEW alternated; "
          "each cell shows the median over repetitions and [min-max] when they differ. Ratios are NEW/OLD of the medians; "
          "`~` means within 10 % or overlapping ranges. This measures the coordination layer only (board, router event store, "
          "databases), not model quality or a whole team run.", ""]
    failed = [(r["version"], r["rep"], c) for r in results["runs"] for c in r["checks"] if not c["ok"]]
    errs = [(r["version"], r["rep"], e) for r in results["runs"] for e in r["errors"]]
    total_checks = sum(len(r["checks"]) for r in results["runs"])
    L += [f"**Correctness: {total_checks - len(failed)} of {total_checks} checks passed; {len(errs)} cell(s) failed to run.**"
          + ("" if not failed and not errs else " Numbers of a failed cell are not valid."), ""]
    for v, rep, c in failed:
        L.append(f"- FAILED ({v}, rep {rep}): {c['name']} - {c['detail']}")
    for v, rep, e in errs:
        L.append(f"- ERROR ({v}, rep {rep}): {e['what']}: {e['error'][:200]}")
    L.append("")

    def two(cid, getters, higher):
        """cells for both versions, one (old, new, verdict) per getter"""
        co, cn = cells(results, "old", cid), cells(results, "new", cid)
        return [(vals(co, g), vals(cn, g), h) for g, h in zip(getters, higher)], co, cn

    # 1. writes
    L += ["## 1. Board note writes (POST /board/{id}/note)", "",
          f"Closed loop, N concurrent workers, each a distinct agent. Large detail = {LARGE_DETAIL // 1024} KiB. Latency in ms.", ""]
    rows = []
    for d in ("small", "large"):
        for c in cfg["conc"]:
            cid = f"notes|detail={d}|c={c}"
            (t, p50, p95, p99), co, cn = two(cid, [lambda r: r["ops"]["note"]["per_s"], lambda r: r["ops"]["note"]["p50"], lambda r: r["ops"]["note"]["p95"],
                                                    lambda r: r["ops"]["note"]["p99"]], [True, False, False, False])
            e = (sum(vals(co, lambda r: r["ops"]["note"]["errors"])), sum(vals(cn, lambda r: r["ops"]["note"]["errors"])))
            rows.append([d, c, spread(t[0], 0), spread(t[1], 0), verdict(t[0], t[1], True), spread(p50[0]), spread(p50[1]),
                         spread(p95[0]), spread(p95[1]), spread(p99[0]), spread(p99[1]), verdict(p99[0], p99[1], False), f"{e[0]}/{e[1]}"])
    L += [table(rows, ["detail", "workers", "OLD notes/s", "NEW notes/s", "thr NEW/OLD", "OLD p50", "NEW p50", "OLD p95", "NEW p95", "OLD p99", "NEW p99", "p99 NEW/OLD", "failed old/new"]), ""]

    # 2. reads
    L += ["## 2. Reads, by number of notes on the board", "",
          "8 workers, closed loop. `pending_clear` is GET /pending/{agent} with nothing new (the call after every tool call); "
          "`snapshot` is the turn-start call with nothing unread; `snapshot_fresh` renders the whole recent window; `read` and `grep` "
          "(words=widget, limit 500, 10 % of notes match) are the tools' calls. Latency in ms.", ""]
    rows = []
    for ep in READS:
        for size in cfg["sizes"]:
            cid = f"reads|endpoint={ep}|size={size}"
            g = lambda k: (lambda r: r["ops"][ep][k])
            (t, p50, p95, p99), co, cn = two(cid, [g("per_s"), g("p50"), g("p95"), g("p99")], [True, False, False, False])
            if not co and not cn:
                continue
            rows.append([ep, f"{size:,}", spread(t[0], 0), spread(t[1], 0), verdict(t[0], t[1], True), spread(p50[0], 2), spread(p50[1], 2), spread(p95[0], 2),
                         spread(p95[1], 2), spread(p99[0], 2), spread(p99[1], 2), verdict(p99[0], p99[1], False)])
    L += [table(rows, ["endpoint", "notes", "OLD req/s", "NEW req/s", "thr NEW/OLD", "OLD p50", "NEW p50", "OLD p95", "NEW p95", "OLD p99", "NEW p99", "p99 NEW/OLD"]), ""]

    # 3. router
    L += ["## 3. Router event cycle (the real built EventStore of each version)", "",
          "Each agent loops ingest, nextPendingBatch, markBatchSending, claimShown, markBatchSent as fast as it can. OLD talks to MySQL "
          "(pool of 4 per store); NEW calls the board's /router API. Cycle latency in ms; per-step medians below.", ""]
    rows = []
    for n in cfg["router_agents"]:
        cid = f"router|agents={n}"
        g = lambda k: (lambda r: r["ops"]["cycle"][k])
        (t, p50, p95, p99), co, cn = two(cid, [g("per_s"), g("p50"), g("p95"), g("p99")], [True, False, False, False])
        steps = lambda cs: "/".join(fmt(med(vals(cs, lambda r, s=s: r["ops"][s]["p50"])), 1) for s in ("ingest", "next_batch", "mark_sending", "claim_shown", "mark_sent"))
        rows.append([n, spread(t[0], 0), spread(t[1], 0), verdict(t[0], t[1], True), spread(p50[0]), spread(p50[1]), spread(p99[0]), spread(p99[1]),
                     verdict(p99[0], p99[1], False), steps(co), steps(cn)])
    L += [table(rows, ["agents", "OLD cycles/s", "NEW cycles/s", "thr NEW/OLD", "OLD p50", "NEW p50", "OLD p99", "NEW p99", "p99 NEW/OLD",
                       "OLD step p50 (ing/next/snd/shn/sent)", "NEW step p50"]), ""]
    L += ["### Idle polling (dispatcher: one nextPendingBatch per agent per second, nothing to deliver)", ""]
    rows = []
    for n in cfg["idle_agents"]:
        cid = f"idle|agents={n}"
        g = lambda k: (lambda r: r["ops"]["idle_poll"][k])
        (rate, p50, p99), co, cn = two(cid, [g("per_s"), g("p50"), g("p99")], [True, False, False])
        cb = lambda cs, k: spread(vals(cs, lambda r: (r["cpu"] or {})[k]), 3)
        rows.append([n, spread(rate[0]), spread(rate[1]), spread(p50[0], 2), spread(p50[1], 2), spread(p99[0], 2), spread(p99[1], 2),
                     cb(co, "board_cores"), cb(cn, "board_cores"), cb(co, "db_cores"), cb(cn, "db_cores")])
    L += [table(rows, ["agents", "OLD polls/s", "NEW polls/s", "OLD p50 ms", "NEW p50 ms", "OLD p99", "NEW p99", "OLD board cores", "NEW board cores", "OLD db cores", "NEW db cores"]), ""]

    # 4. mixed
    L += ["## 4. Mixed load like a team run", "",
          f"Per worker: dispatcher poll 1/s and retry sweep every {MIX['sweep_ms'] // 1000} s (from the code); GET /pending every {MIX['tool_call_ms'] / 1000:g} s "
          f"(+POST /shown when it has notices), a note every {MIX['note_ms'] / 1000:g} s ({int(MIX['detail_share'] * 100)} % with {MIX['detail_bytes'] // 1024} KiB detail), "
          f"a turn (snapshot + event cycle) every {MIX['turn_ms'] / 1000:g} s, grep every {MIX['grep_ms'] / 1000:g} s, read every {MIX['read_ms'] / 1000:g} s "
          f"(assumed, times {cfg['mix_human_scale']:g} intensity). Latency in ms; cores = CPU of the container.", ""]
    rows = []
    for n in cfg["mixed"]:
        cid = f"mixed|workers={n}"
        co, cn = cells(results, "old", cid), cells(results, "new", cid)
        for opn in ("pending", "router_poll", "note", "snapshot", "turn_cycle", "grep", "read"):
            g = lambda k, opn=opn: (lambda r: r["ops"][opn][k])
            (p50, p99, cnt, er) = [vals(co, g("p50")), vals(cn, g("p50"))], [vals(co, g("p99")), vals(cn, g("p99"))], \
                [sum(vals(co, g("n"))), sum(vals(cn, g("n")))], [sum(vals(co, g("errors"))), sum(vals(cn, g("errors")))]
            if not cnt[0] and not cnt[1]:
                continue
            low = " (few samples)" if min(cnt) < 20 else ""
            rows.append([n, opn + low, f"{cnt[0]}/{cnt[1]}", spread(p50[0], 2), spread(p50[1], 2), verdict(*p50, False), spread(p99[0], 2), spread(p99[1], 2), verdict(*p99, False), f"{er[0]}/{er[1]}"])
        cb = lambda cs, k: spread(vals(cs, lambda r: (r["cpu"] or {})[k]), 3)
        rows.append([n, "CPU cores board / db", "", cb(co, "board_cores") + " / " + cb(co, "db_cores"), cb(cn, "board_cores") + " / " + cb(cn, "db_cores"), "", "", "", "", ""])
    L += [table(rows, ["workers", "operation", "n old/new", "OLD p50", "NEW p50", "p50 NEW/OLD", "OLD p99", "NEW p99", "p99 NEW/OLD", "failed old/new"]), ""]

    # 5. startup and memory
    L += ["## 5. Startup and resident memory", "",
          "Time to healthy (the board's /healthz answers; NEW's answers only once the state is loaded). `board restart` = board container "
          "stopped and started, database up; `stack restart` = both stopped, database started first. RSS = sum of VmRSS of all processes "
          "in the container; `cgroup` = container memory including page cache.", ""]
    rows = []
    for size in cfg["sizes"]:
        cid = f"startup|size={size}"
        co, cn = cells(results, "old", cid), cells(results, "new", cid)
        if not co and not cn:
            continue
        for label, getter, hb in (("board restart to healthy s", lambda r: r["board_restart"]["healthy_s"], False),
                                  ("stack restart to healthy s", lambda r: r["stack_restart"]["healthy_s"], False),
                                  ("stack stop s", lambda r: r["stack_restart"]["stop_s"], False),
                                  ("board RSS MB (after reads)", lambda r: r["memory"]["after_reads"]["board"]["rss_mb"], False),
                                  ("board RSS MB (after stack restart)", lambda r: r["memory"]["after_stack_restart"]["board"]["rss_mb"], False),
                                  ("db RSS MB (after reads)", lambda r: r["memory"]["after_reads"]["db"]["rss_mb"], False),
                                  ("db RSS MB (after stack restart)", lambda r: r["memory"]["after_stack_restart"]["db"]["rss_mb"], False),
                                  ("db cgroup MB (after reads)", lambda r: r["memory"]["after_reads"]["db"]["cgroup_mb"], False),
                                  ("board+db RSS MB (after reads)", lambda r: r["memory"]["after_reads"]["db"]["rss_mb"] + r["memory"]["after_reads"]["board"]["rss_mb"], False)):
            o, n = vals(co, getter), vals(cn, getter)
            rows.append([f"{size:,}", label, spread(o), spread(n), verdict(o, n, hb)])
        so, sn = vals(cells(results, "old", f"seed|size={size}"), lambda r: r["per_s"]), vals(cells(results, "new", f"seed|size={size}"), lambda r: r["per_s"])
        rows.append([f"{size:,}", "bulk seeding notes/s (64 workers)", spread(so, 0), spread(sn, 0), verdict(so, sn, True)])
    L += [table(rows, ["notes", "measure", "OLD", "NEW", "NEW/OLD"]), ""]
    eo = vals([{"result": r["startup_empty"]} for r in results["runs"] if r["version"] == "old" and r.get("startup_empty")], lambda r: r["board_healthy_s"])
    en = vals([{"result": r["startup_empty"]} for r in results["runs"] if r["version"] == "new" and r.get("startup_empty")], lambda r: r["board_healthy_s"])
    L += [f"Empty stack to healthy board: OLD {spread(eo)} s (MySQL from a data directory initialised earlier; the first boot with the init scripts took "
          f"{results['meta'].get('mysql_first_boot_s', 0):.1f} s, once), NEW {spread(en)} s (a fresh RelataDB data directory).", ""]
    crash = [c for r in results["runs"] for c in r["cells"] if c["id"] == "crash"]
    for c in crash:
        L.append(f"Crash test ({[r['version'] for r in results['runs'] if c in r['cells']][0]}): {c['result']['found']} of {c['result']['acknowledged']} acknowledged notes found after SIGKILL of both containers.")
    L += ["", "## Environment", "", "```json", json.dumps(results["meta"]["machine"], indent=1), "```", "",
          f"Limits per container, both versions: {json.dumps(LIMITS)}. Source hashes: " + json.dumps({k: v["sha"] for k, v in results["meta"]["sources"].items()}),
          "", f"Load generator CPU use (cores, median over cells; above ~0.8 it may be limiting): "
          f"{fmt(med([c['result'].get('gen_cpu_cores') for r in results['runs'] for c in r['cells'] if c['result'].get('gen_cpu_cores')]), 2)}, "
          f"max {fmt(max([c['result'].get('gen_cpu_cores') or 0 for r in results['runs'] for c in r['cells']] or [0]), 2)}.", ""]
    return "\n".join(L)


# ------------------------------------------------------------------------------------------------ main
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--work", default=str(Path(tempfile.gettempdir()) / "agensh-bench-board"), help="scratch directory (sources, builds, results); default <tmp>/agensh-bench-board")
    ap.add_argument("--out-dir", default=None, help="where the JSON and Markdown go (default: <work>/results)")
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--smoke", action="store_true", help="tiny run to check the harness; its numbers mean nothing")
    ap.add_argument("--window", type=float, default=2.5)
    ap.add_argument("--warmup", type=float, default=1.0)
    ap.add_argument("--scale-reps", type=int, default=2, help="repetitions that also run the 100/5,000/50,000-note stacks")
    ap.add_argument("--read-window", type=float, default=2.0)
    ap.add_argument("--detail-kind", choices=("text", "random"), default="text",
                    help="what the large `detail` holds: log-like text (default) or random base64 (worst case for an indexing store)")
    ap.add_argument("--mix-human-scale", type=float, default=1.0, help="divide the model-paced intervals of the mixed load by this")
    ap.add_argument("--no-crash-check", action="store_true")
    ap.add_argument("--cleanup-only", action="store_true")
    ap.add_argument("--paired", action="store_true", help="OLD, BASE and NEW up together, cells run in rotated rounds (see the rule in the README)")
    ap.add_argument("--rounds", type=int, default=7, help="rounds per cell in paired mode (at least 7 for a verdict)")
    ap.add_argument("--versions", default="old,new")
    args = ap.parse_args()
    if args.cleanup_only:
        cleanup_stale()
        return 0
    if args.smoke:
        args.reps, args.window, args.warmup, args.read_window, args.scale_reps = 1, 1.5, 0.5, 1.5, 1
        args.mix_human_scale = max(args.mix_human_scale, 15.0)
    cfg = {
        "conc": [1, 4] if args.smoke else [1, 8, 32, 128],
        "router_agents": [1, 4] if args.smoke else [1, 8, 32, 128],
        "idle_agents": [4] if args.smoke else [8, 128], "idle_window": 3 if args.smoke else 5,
        "mixed": [4] if args.smoke else [4, 32, 128], "mixed_window": 4 if args.smoke else 12, "mixed_warmup": 1 if args.smoke else 2,
        "sizes": [100, 500] if args.smoke else [100, 5000, 50000], "startup_sizes": [500] if args.smoke else [5000, 50000],
        "scale_reps": min(args.scale_reps, args.reps),
        "window": args.window, "warmup": args.warmup, "read_window": args.read_window, "detail_kind": args.detail_kind, "crash_check": not args.no_crash_check,
        "mix_human_scale": args.mix_human_scale, "reps": args.reps, "versions": args.versions.split(","), "smoke": args.smoke,
    }
    if args.paired:
        return main_paired(args)
    ctx = Ctx(args)
    out_dir = Path(args.out_dir or ctx.work / "results")
    out_dir.mkdir(parents=True, exist_ok=True)
    t_start = time.time()
    log(f"run {ctx.run_id}: work dir {ctx.work}")
    src = prepare_sources(ctx)
    builds = build_all(ctx, src)
    meta = {"run_id": ctx.run_id, "started": dt.datetime.now().astimezone().isoformat(timespec="seconds"), "old_commit": OLD_COMMIT,
            "sources": {k: {"sha": v["sha"], "files": v["files"]} for k, v in src.items()}, "config": cfg, "mix": {**MIX, "human_scale": args.mix_human_scale},
            "limits": LIMITS, "images": {"mysql": MYSQL_IMAGE, "relata": RELATA_IMAGE, **{k: v["board_image"] for k, v in builds.items()}},
            "machine": machine()}
    results = {"meta": meta, "runs": []}
    tpl, t_first = make_mysql_template(ctx, builds) if "old" in cfg["versions"] else (None, 0)
    meta["mysql_first_boot_s"] = t_first
    log(f"MySQL first boot with init scripts: {t_first:.1f} s")

    def save():
        stamp = f"bench-board-{ctx.run_id}"
        (out_dir / f"{stamp}.json").write_text(json.dumps(results, indent=1))
        (out_dir / f"{stamp}.md").write_text(report(results))
        return out_dir / f"{stamp}.json", out_dir / f"{stamp}.md"

    for rep in range(cfg["reps"]):
        order = cfg["versions"] if rep % 2 == 0 else cfg["versions"][::-1]
        for v in order:
            results["runs"].append(lifecycle_fresh(ctx, v, rep, builds, tpl, cfg))
            if rep < cfg["scale_reps"]:
                results["runs"].append(lifecycle_scale(ctx, v, rep, builds, tpl, cfg))
            save()
    meta["finished"] = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    meta["elapsed_s"] = time.time() - t_start
    j, m = save()
    ctx.cleanup()
    log(f"done in {meta['elapsed_s'] / 60:.1f} min\n  {j}\n  {m}")
    bad = sum(1 for r in results["runs"] for c in r["checks"] if not c["ok"]) + sum(len(r["errors"]) for r in results["runs"])
    return 1 if bad else 0


def main_paired(args):
    smoke = args.smoke
    if smoke:
        args.rounds = 2
    cfg = {
        "paired": True, "rounds": args.rounds, "smoke": smoke, "startup_rounds": 1 if smoke else 3,
        "conc": [1, 4] if smoke else [1, 8, 32, 128], "router_agents": [1, 4] if smoke else [1, 8, 32, 128],
        "idle_agents": [4] if smoke else [8, 128], "idle_window": 2 if smoke else 3, "idle_warmup": 0.5 if smoke else 1,
        "mixed": [4] if smoke else [4, 32, 128], "mixed_window": 3 if smoke else 5, "mixed_warmup": 1 if smoke else 1.5,
        "sizes": [100, 500] if smoke else [100, 5000, 50000],
        "window": 1.0 if smoke else 1.5, "warmup": 0.3 if smoke else 0.4, "read_window": 1.0 if smoke else 0.8, "read_warmup": 0.3,
        "mix_human_scale": args.mix_human_scale if args.mix_human_scale != 1.0 else (15.0 if smoke else 6.0),
        "detail_kind": args.detail_kind, "versions": list(PAIRED_VERSIONS),
    }
    args.mix_human_scale = cfg["mix_human_scale"]
    if smoke:
        BOARDS["r500"] = [f"sd500_{i}" for i in range(8)] + [f"rd500_{i}" for i in range(8)]
    ctx = Ctx(args)
    out_dir = Path(args.out_dir or ctx.work / "results")
    out_dir.mkdir(parents=True, exist_ok=True)
    t_start = time.time()
    log(f"paired run {ctx.run_id}: work dir {ctx.work}")
    src = prepare_sources(ctx)
    builds = build_all(ctx, src, PAIRED_VERSIONS)
    meta = {"run_id": ctx.run_id, "started": dt.datetime.now().astimezone().isoformat(timespec="seconds"), "old_commit": OLD_COMMIT, "base_commit": BASE_COMMIT,
            "sources": {k: {"sha": v["sha"], "files": v["files"]} for k, v in src.items()}, "config": cfg, "mix": {**MIX, "human_scale": cfg["mix_human_scale"]},
            "limits": LIMITS, "images": {"mysql": MYSQL_IMAGE, "relata": RELATA_IMAGE, **{k: v["board_image"] for k, v in builds.items()}}, "machine": machine()}
    tpl, t_first = make_mysql_template(ctx, builds)
    meta["mysql_first_boot_s"] = t_first
    results = {"meta": meta}
    try:
        results["paired"] = run_paired(ctx, args, builds, tpl, cfg)
    finally:
        meta["finished"] = dt.datetime.now().astimezone().isoformat(timespec="seconds")
        meta["elapsed_s"] = time.time() - t_start
        if "paired" in results:
            stamp = f"bench-board-paired-{ctx.run_id}"
            (out_dir / f"{stamp}.json").write_text(json.dumps(results, indent=1))
            (out_dir / f"{stamp}.md").write_text(paired_report(results))
            log(f"done in {meta['elapsed_s'] / 60:.1f} min\n  {out_dir / (stamp + '.json')}\n  {out_dir / (stamp + '.md')}")
        ctx.cleanup()
    bad = sum(1 for c in results.get("paired", {}).get("checks", []) if not c["ok"]) + len(results.get("paired", {}).get("errors", []))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
