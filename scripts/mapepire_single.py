"""Drive `MapepireServer --single` over real pipes, for the smoke tests.

The server runs most requests on their own threads, so a test sends one request, waits for the reply with the same id,
and only then sends the next. Every request and reply is printed, with the given secrets masked, so that the output
can be kept as a record.
"""
import json
import subprocess
import threading
import time

class Server:
    def __init__(self, classpath, java_args=(), secrets=()):
        self.secrets = [x for x in secrets if x]
        self.proc = subprocess.Popen(
            ["java"] + list(java_args) + ["-cp", classpath, "com.github.ibm.mapepire.MapepireServer", "--single"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, bufsize=1)
        self.replies = {}
        self.cond = threading.Condition()
        self.stderr_lines = []
        threading.Thread(target=self._read_stdout, daemon=True).start()
        threading.Thread(target=self._read_stderr, daemon=True).start()

    def _read_stdout(self):
        assert self.proc.stdout is not None
        for line in self.proc.stdout:
            line = line.strip()
            if not line:
                continue
            try:
                reply = json.loads(line)
            except ValueError:
                # Anything on stdout that is not a JSON reply would corrupt the protocol: record it loudly
                reply = {"id": "<non-json>", "raw": line}
            with self.cond:
                self.replies.setdefault(reply.get("id"), []).append(reply)
                self.cond.notify_all()

    def _read_stderr(self):
        assert self.proc.stderr is not None
        for line in self.proc.stderr:
            self.stderr_lines.append(line.rstrip())

    def send(self, req, timeout=30):
        shown = dict(req)
        if "password" in shown:
            shown["password"] = "***"
        self.show(">>> " + json.dumps(shown))
        assert self.proc.stdin is not None
        self.proc.stdin.write(json.dumps(req) + "\n")
        self.proc.stdin.flush()
        return self.wait(req["id"], timeout)

    def show(self, line):
        for secret in self.secrets:
            line = line.replace(secret, "***")
        print(line)

    def send_nowait(self, req):
        self.show(">>> " + json.dumps(req))
        assert self.proc.stdin is not None
        self.proc.stdin.write(json.dumps(req) + "\n")
        self.proc.stdin.flush()

    def wait(self, rid, timeout=30):
        deadline = time.time() + timeout
        with self.cond:
            while not self.replies.get(rid):
                left = deadline - time.time()
                if left <= 0:
                    raise TimeoutError("no reply for id " + rid)
                self.cond.wait(left)
            reply = self.replies[rid].pop(0)
        shown = reply
        if "tracedata" in reply:
            shown = dict(reply, tracedata="<%d characters of trace, checked below>" % len(reply["tracedata"]))
        self.show("<<< " + json.dumps(shown))
        return reply

    def close(self):
        try:
            self.send({"id": "bye", "type": "exit"}, timeout=10)
        except Exception:
            pass
        self.proc.wait(timeout=10)
        if "<non-json>" in self.replies:
            raise AssertionError("stdout carried non-protocol output: %r" % self.replies["<non-json>"])


failures = []


def check(label, ok):
    print(("PASS " if ok else "FAIL ") + label)
    if not ok:
        failures.append(label)


def col(row, name):
    """Read a catalog column by its JDBC name. Drivers differ in case: pgjdbc says table_schem, the spec TABLE_SCHEM."""
    for k, v in row.items():
        if k.upper() == name:
            return v
    raise KeyError(name)
