# A private RelataDB node for the tests: loopback only, token-protected, on a data directory of its own.
# RELATA_BIN names the `relata` binary.
import os, re, secrets, shutil, signal, socket, subprocess, sys, tempfile, time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from relata_store import RelataClient


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


class Node:
    def __init__(self, env=None) -> None:
        self.binary = os.environ["RELATA_BIN"]
        self.directory = tempfile.mkdtemp(prefix="agensh-relata-")
        self.port = _free_port()
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("RELATA_")}
        self.env.update(HOME=self.directory, RELATA_DATA_DIR=self.directory + "/data", RELATA_MEMORY_BUDGET_MB="1024",
                        RELATA_HTTP_BIND=f"127.0.0.1:{self.port}", RELATA_ADMIN_BIND=f"127.0.0.1:{_free_port()}",
                        RELATA_ADMIN_TOKEN=secrets.token_hex(32))
        self.env.update(env or {})
        self.process = None
        self.token = ""
        try:
            self.start()
            made = subprocess.run([self.binary, "token", "create", "--description", "tests"], env=self.env,
                                  cwd=self.directory, capture_output=True, text=True, timeout=60, check=True)
            self.token = re.search(r"export RELATA_API_KEY=(\S+)", made.stdout).group(1)
        except BaseException:
            self.close()
            raise

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def client(self, **options) -> RelataClient:
        return RelataClient(self.url, self.token, **options)

    def start(self) -> None:
        with open(self.directory + "/node.log", "ab") as log:
            self.process = subprocess.Popen([self.binary, "serve"], env=self.env, cwd=self.directory,
                                            stdout=log, stderr=log)
        until = time.monotonic() + 60
        while not self.client(timeout=5).ready():
            if self.process.poll() is not None or time.monotonic() > until:
                raise RuntimeError("the node did not start:\n" + Path(self.directory, "node.log").read_text()[-3000:])
            time.sleep(0.05)

    def kill(self) -> None:
        self.process.send_signal(signal.SIGKILL)
        self.process.wait()

    def close(self) -> None:
        if self.process is not None and self.process.poll() is None:
            self.kill()
        shutil.rmtree(self.directory, ignore_errors=True)
