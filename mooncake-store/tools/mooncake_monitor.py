#!/usr/bin/env python3
"""Local SubMaster supervisor. Run --ensure-running from the service user's cron."""

import argparse
import base64
import contextlib
import fcntl
import hashlib
import json
import logging
import os
from pathlib import Path
import secrets
import signal
import socket
import ssl
import struct
import subprocess
import sys
import time
import urllib.error
import urllib.request


BOOT_ID = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
LOG = logging.getLogger("mooncake-monitor")
STOP = False
MAX_FRAME = 4096


def stop(_signum, _frame):
    global STOP
    STOP = True


def atomic_write(path, value):
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with tmp.open("w", encoding="utf-8") as stream:
            json.dump(value, stream, separators=(",", ":"))
            stream.flush()
            os.fsync(stream.fileno())
        tmp.replace(path)
        fd = os.open(path.parent, os.O_DIRECTORY | os.O_CLOEXEC)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        tmp.unlink(missing_ok=True)


def read_state(path, default=None):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return default


@contextlib.contextmanager
def lock(path, blocking=False):
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB))
        except BlockingIOError:
            yield None
        else:
            yield fd
    finally:
        os.close(fd)


def proc_stat(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rpartition(") ")[2].split()
    return fields[0], int(fields[19])


def identity(pid, executable):
    return {
        "pid": pid,
        "boot": BOOT_ID,
        "ticks": proc_stat(pid)[1],
        "executable": os.path.realpath(executable),
    }


def matches(record):
    if not record or record["boot"] != BOOT_ID or record["pid"] <= 1:
        return False
    pid = record["pid"]
    try:
        state, start = proc_stat(pid)
        return (
            start == record["ticks"]
            and state != "Z"
            and os.readlink(f"/proc/{pid}/exe") == record["executable"]
        )
    except (FileNotFoundError, ProcessLookupError):
        return False


@contextlib.contextmanager
def checked_pidfd(record):
    fd = None
    try:
        try:
            if matches(record):
                fd = os.pidfd_open(record["pid"])
                if not matches(record):
                    os.close(fd)
                    fd = None
        except ProcessLookupError:
            pass
        yield fd
    finally:
        if fd is not None:
            os.close(fd)


def paused_threads(pid):
    """Verify every live thread has stopped before committing a live fence."""
    try:
        tasks = list(Path(f"/proc/{pid}/task").iterdir())
        return bool(tasks) and all(
            proc_stat(task.name)[0] in ("T", "t", "Z") for task in tasks
        )
    except (FileNotFoundError, ProcessLookupError):
        return False


class RestartBudget:
    def __init__(self, path, limit=3, window=600):
        self.path, self.limit, self.window = path, limit, window

    def attempts(self, now):
        state = read_state(self.path, {"boot": BOOT_ID, "attempts": []})
        if state["boot"] != BOOT_ID:
            state = {"boot": BOOT_ID, "attempts": [now] * len(state["attempts"])}
            atomic_write(self.path, state)
        return [when for when in state["attempts"] if now - when < self.window]

    def available(self, now):
        attempts = self.attempts(now)
        return len(attempts) < self.limit and (
            not attempts or now >= attempts[-1] + min(60, 2 ** len(attempts))
        )

    def record(self, now):
        atomic_write(
            self.path, {"boot": BOOT_ID, "attempts": self.attempts(now) + [now]}
        )


def b64(value):
    return base64.b64encode(value.encode()).decode()


def unb64(value):
    return base64.b64decode(value).decode()


def json_value(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


class Etcd:
    def __init__(self, endpoints):
        ca = os.environ.get("MOONCAKE_ETCD_CA_CERT")
        cert = os.environ.get("MOONCAKE_ETCD_CLIENT_CERT")
        key = os.environ.get("MOONCAKE_ETCD_CLIENT_KEY")
        tls = ssl.create_default_context(cafile=ca)
        if cert and key:
            tls.load_cert_chain(cert, key)
        base = "https://" if ca or cert else "http://"
        self.urls = [e.rstrip("/") if "://" in e else base + e for e in endpoints]
        self.opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}), urllib.request.HTTPSHandler(context=tls)
        )
        self.next_endpoint = 0

    def call(self, method, request, *, write=False):
        # A write response may be lost after commit. Resolve it by reading
        # the event/record on the next iteration.
        for _ in range(len(self.urls)):
            base = self.urls[self.next_endpoint]
            req = urllib.request.Request(
                base + "/v3/kv/" + method,
                json_value(request).encode(),
                {"Content-Type": "application/json"},
            )
            try:
                with self.opener.open(req, timeout=0.7) as response:
                    result = json.load(response)
                if "error" in result:
                    raise OSError(result["error"])
                return result
            except (OSError, urllib.error.URLError, ValueError):
                self.next_endpoint = (self.next_endpoint + 1) % len(self.urls)
                if write:
                    raise
        raise OSError("etcd quorum read unavailable")

    def get(self, key):
        rows = self.call("range", {"key": b64(key)}).get("kvs", [])
        return rows[0] if rows else None

    def members(self, prefix):
        end = prefix[:-1] + chr(ord(prefix[-1]) + 1)
        return self.call("range", {"key": b64(prefix), "range_end": b64(end)}).get(
            "kvs", []
        )

    def txn(self, conditions, *operations):
        response = self.call(
            "txn", {"compare": conditions, "success": list(operations)}, write=True
        )
        return response.get("succeeded", False)


def compare(key, row, *, creation=False):
    if row is None:
        return {"key": b64(key), "target": "VERSION", "result": "EQUAL", "version": "0"}
    field = "create_revision" if creation else "mod_revision"
    return {
        "key": b64(key),
        "target": "CREATE" if creation else "MOD",
        "result": "EQUAL",
        field: row[field],
    }


def put(key, value):
    return {"request_put": {"key": b64(key), "value": b64(json_value(value))}}


def delete(key):
    return {"request_delete_range": {"key": b64(key)}}


def decoded(row):
    return json.loads(unb64(row["value"])) if row else {}


class Admission:
    def __init__(self, etcd, config):
        self.etcd = etcd
        root = f"/cvm/{config['cluster_id']}/"
        self.member_prefix = root + "masters/"
        self.partition_prefix = root + "partitions/"
        self.member = self.member_prefix + config["master_id"]
        self.record = root + "watchdog/admissions/" + config["master_id"]
        self.budget = root + "watchdog/isolation_revision"
        self.events = root + "watchdog/events/"
        self.next_handoff_check = 0
        self.min_hosts = config.get("minimum_surviving_hosts", 3)

    def status(self):
        return decoded(self.etcd.get(self.record))

    def prepare(self, token):
        row = self.etcd.get(self.record)
        old = decoded(row)
        if old.get("state") == "Allowed" or self.etcd.get(self.member):
            return False
        record = {
            "generation": old.get("generation", 0) + 1,
            "state": "Starting",
            "token_digest": hashlib.sha256(token.encode()).hexdigest(),
        }
        return self.etcd.txn(
            [compare(self.record, row), compare(self.member, None)],
            put(self.record, record),
        )

    def handoff_pending(self, record, now):
        # Reusing the same master_id before CVM moves its assignments would
        # mask the old owner's absence. Release as soon as ownership moves,
        # or when the cluster has no other registered recovery candidate.
        if record.get("state") != "Fenced":
            return False
        if now < self.next_handoff_check:
            return True
        if not self.etcd.members(self.member_prefix):
            return False
        master_id = self.member.removeprefix(self.member_prefix)
        if any(
            decoded(row)["primary_id"] == master_id
            for row in self.etcd.members(self.partition_prefix)
        ):
            self.next_handoff_check = now + 5
            return True
        return False

    def bind_launch(self, pid, start_id):
        row = self.etcd.get(self.record)
        record = decoded(row)
        token = os.environ["MOONCAKE_SUBMASTER_ADMISSION_TOKEN"]
        if (
            record.get("state") != "Starting"
            or record.get("token_digest") != hashlib.sha256(token.encode()).hexdigest()
        ):
            return False
        return self.etcd.txn(
            [compare(self.record, row)],
            put(self.record, {**record, "pid": pid, "start_id": start_id}),
        )

    def fence(self, pending, exited, *, dry_run=False):
        row = self.etcd.get(self.record)
        record = decoded(row)
        if record.get("generation") != pending["generation"]:
            return "replaced"
        if record.get("state") == "Fenced":
            return (
                "confirmed" if record.get("event") == pending["event"] else "replaced"
            )
        if (
            record.get("state") not in ("Starting", "Allowed")
            or record.get("pid") != pending["pid"]
            or record.get("start_id") != pending["start_id"]
        ):
            return "replaced"
        registration = row["mod_revision"] if record["state"] == "Allowed" else "0"
        if pending["revision"] not in ("0", registration):
            return "replaced"
        membership = self.etcd.get(self.member)
        if membership and membership["create_revision"] != registration:
            return "replaced"
        conditions = [
            compare(self.record, row),
            compare(self.member, membership, creation=True),
        ]
        event = {
            "member": self.member,
            "generation": pending["generation"],
            "pid": pending["pid"],
            "start_id": pending["start_id"],
            "registration_revision": registration,
            "reason": pending["reason"],
        }
        actions = [
            put(
                self.record,
                {
                    **record,
                    "state": "Fenced",
                    "event": pending["event"],
                    "reason": pending["reason"],
                },
            ),
            put(self.events + pending["event"], event),
            delete(self.member),
        ]
        # A launch that never registered does not remove serving capacity.
        if not exited and record["state"] == "Allowed":
            budget = self.etcd.get(self.budget)
            rows = self.etcd.members(self.member_prefix)
            current_host = pending.get("host")
            hosts = {}
            for peer in rows:
                key = unb64(peer["key"])
                host = self.host(decoded(peer))
                if key != self.member and host and host != current_host:
                    hosts.setdefault(host, peer)
            if len(hosts) < self.min_hosts:
                return "budget"
            conditions.append(compare(self.budget, budget))
            conditions.extend(
                compare(unb64(peer["key"]), peer, creation=True)
                for peer in hosts.values()
            )
            actions.append(put(self.budget, {"event": pending["event"]}))
        if dry_run:
            return "prepared"
        return "confirmed" if self.etcd.txn(conditions, *actions) else "retry"

    @staticmethod
    def host(member):
        return member.get("host_id") or member.get("address", "").rpartition(":")[0]


def receive_exact(sock, size, deadline):
    data = bytearray()
    while len(data) < size:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("health deadline exceeded")
        sock.settimeout(remaining)
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise OSError("incomplete health frame")
        data.extend(chunk)
    return data


def probe(path, expected_pid, timeout):
    nonce = secrets.token_hex(12)
    request = json_value({"version": 1, "nonce": nonce}).encode()
    deadline = time.monotonic() + timeout
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        sock.settimeout(timeout)
        sock.connect(str(path))
        pid, uid, _ = struct.unpack(
            "3i",
            sock.getsockopt(
                socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i")
            ),
        )
        if uid != os.geteuid() or (expected_pid and pid != expected_pid):
            raise OSError("health peer identity mismatch")
        sock.sendall(struct.pack("!I", len(request)) + request)
        size = struct.unpack("!I", receive_exact(sock, 4, deadline))[0]
        if not 1 <= size <= MAX_FRAME:
            raise OSError("invalid health frame")
        reply = json.loads(receive_exact(sock, size, deadline))
        if reply["version"] != 1 or reply["nonce"] != nonce or reply["pid"] != pid:
            raise OSError("health reply identity mismatch")
        return reply


class Observation:
    def __init__(self, interval, stall_seconds):
        self.interval, self.stall_seconds = interval, stall_seconds
        self.identity, self.last = None, None
        self.fault, self.first, self.failures = None, None, 0
        self.successes = 0
        self.progress, self.changed = {}, {}
        self.ready = False

    def update(self, now, record, reply, frozen=False):
        launch = (record["boot"], record["ticks"], record["pid"]) if record else None
        if (
            launch != self.identity
            or self.last is None
            or now - self.last > 2.5 * self.interval
        ):
            self.__init__(self.interval, self.stall_seconds)
            self.identity = launch
        self.last = now
        fault = None
        if reply:
            self.ready = self.ready or bool(reply["registration"])
            for key in ("business", "cvm", "replay", "completed"):
                if key in reply and reply[key] != self.progress.get(key):
                    self.progress[key], self.changed[key] = reply[key], now

            def stalled(key):
                return now - self.changed.get(key, now) >= self.stall_seconds

            if not reply["etcd_reachable"]:
                fault = "etcd-unavailable"
            elif reply["leader"] and stalled("cvm"):
                fault = "cvm-stalled"
            elif (
                reply["business_expected"]
                and reply["running"]
                and stalled("business")
                and stalled("completed")
            ):
                fault = "business-stalled"
            elif self.ready and stalled("replay"):
                fault = "replay-stalled"
        else:
            fault = "frozen" if frozen else "socket-unavailable"

        if fault is None:
            self.successes += 1
            if self.successes >= 3:
                self.fault, self.first, self.failures = None, None, 0
            return None, False

        self.successes = 0
        if fault != self.fault:
            self.fault, self.first, self.failures = fault, now, 0
        self.failures += 1
        # Progress-based failures already count the no-progress window above.
        elapsed = now - self.first
        confirmed = self.failures >= 3 and (
            fault in ("cvm-stalled", "business-stalled")
            or (fault == "frozen" and elapsed >= self.stall_seconds)
        )
        return fault, confirmed


class Supervisor:
    def __init__(self, filename):
        self.filename = Path(filename).resolve()
        self.config = read_state(self.filename)
        self.directory = Path(self.config["runtime_dir"]).resolve()
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        st = self.directory.stat()
        if st.st_uid != os.geteuid() or st.st_mode & 0o077:
            raise ValueError(
                "runtime_dir must be owned by the service user with mode 0700"
            )
        self.socket = self.directory / "health.sock"
        if len(os.fsencode(self.socket)) >= 108:
            raise ValueError("health socket path exceeds the Linux limit")
        if self.config.get("mode", "observe") not in ("observe", "automatic"):
            raise ValueError("mode must be observe or automatic")
        self.automatic = self.config.get("mode", "observe") == "automatic"
        if self.automatic and (
            not self.config.get("master_command")
            or not self.config.get("etcd_endpoints")
        ):
            raise ValueError(
                "automatic mode requires master_command and etcd_endpoints"
            )
        if self.config.get("minimum_surviving_hosts", 3) < 1:
            raise ValueError("minimum_surviving_hosts must be positive")
        self.admission = None
        self.interval = self.config.get("probe_interval_seconds", 1.0)
        self.timeout = self.config.get("probe_timeout_seconds", 0.3)
        stall = self.config.get("stall_seconds", 5.0)
        self.startup_timeout = self.config.get("startup_timeout_seconds", 60)
        if (
            not 0 < self.timeout < self.interval <= stall
            or self.startup_timeout <= stall
        ):
            raise ValueError(
                "require 0 < probe timeout < interval <= stall < startup timeout"
            )
        self.observation = Observation(self.interval, stall)
        self.children = []
        self.last_report = (None, 0)
        self.next_activity_log = 0

    def record_activity(self, name, now):
        if now >= self.next_activity_log:
            atomic_write(
                self.directory / (name + ".activity.json"),
                {"pid": os.getpid(), "boot": BOOT_ID, "monotonic": now},
            )
            self.next_activity_log = now + 5

    def stopped(self):
        return (self.directory / "Stopped").exists()

    def spawn(self, args, **kwargs):
        log_path = self.directory / (
            "master.log" if "--launch-master" in args else "watchdog.log"
        )
        with log_path.open("ab") as output:
            process = subprocess.Popen(
                args,
                stdin=subprocess.DEVNULL,
                stdout=output,
                stderr=output,
                start_new_session=True,
                **kwargs,
            )
        self.children.append(process)
        LOG.info("started mode=%s pid=%d", args[2], process.pid)
        return process

    def reap(self):
        self.children[:] = [child for child in self.children if child.poll() is None]

    def args(self, mode):
        return [
            sys.executable,
            str(Path(__file__).resolve()),
            mode,
            "--config",
            str(self.filename),
        ]

    def ensure_running(self):
        with lock(self.directory / "launch.lock", blocking=True):
            if self.stopped():
                return
            with lock(self.directory / "monitor.lock") as fd:
                if fd is not None:
                    # Transfer the lock across exec, with no gap between the
                    # periodic startup request and actual monitor ownership.
                    env = {**os.environ, "MOONCAKE_MONITOR_LOCK_FD": str(fd)}
                    self.spawn(self.args("--monitor"), env=env, pass_fds=(fd,))

    def monitor(self):
        fd = int(os.environ.pop("MOONCAKE_MONITOR_LOCK_FD"))
        os.set_inheritable(fd, False)
        atomic_write(
            self.directory / "monitor.json",
            identity(os.getpid(), os.readlink("/proc/self/exe")),
        )
        budget = RestartBudget(self.directory / "watchdog-budget.json")
        while not STOP:
            self.reap()
            self.record_activity("monitor", time.monotonic())
            with lock(self.directory / "launch.lock", blocking=True):
                with lock(self.directory / "watchdog.lock") as watchdog_lock:
                    if not self.stopped() and watchdog_lock is not None:
                        now = time.monotonic()
                        if budget.available(now):
                            budget.record(now)
                            env = {
                                **os.environ,
                                "MOONCAKE_WATCHDOG_LOCK_FD": str(watchdog_lock),
                            }
                            self.spawn(
                                self.args("--watchdog"),
                                env=env,
                                pass_fds=(watchdog_lock,),
                            )
                        else:
                            self.report("watchdog-restart-budget", False, now)
            time.sleep(1)

    def launch_master(self):
        fd = int(os.environ.pop("MOONCAKE_MASTER_LOCK_FD"))
        with lock(self.directory / "launch.lock", blocking=True):
            if self.stopped():
                return
        self.admission = Admission(Etcd(self.config["etcd_endpoints"]), self.config)
        command = self.config["master_command"]
        binary = os.path.realpath(command[0])
        if not os.path.isabs(command[0]):
            raise ValueError(
                "master_command must begin with an absolute executable path"
            )
        record = identity(os.getpid(), binary)
        record["launched"] = time.monotonic()
        record["start_id"] = f"{record['boot']}:{record['pid']}:{record['ticks']}"
        atomic_write(self.directory / "master.json", record)
        if not self.admission.bind_launch(record["pid"], record["start_id"]):
            raise RuntimeError("SubMaster launch no longer has the expected admission")
        os.environ["MOONCAKE_SUBMASTER_START_ID"] = record["start_id"]
        # The master holds this lock for its entire lifetime.
        os.set_inheritable(fd, True)
        os.environ["MOONCAKE_SUBMASTER_MASTER_LOCK_FD"] = str(fd)
        os.execv(binary, command)

    def report(self, fault, confirmed, now):
        current, last_at = self.last_report
        if (fault, confirmed) != current or now - last_at >= 30:
            LOG.warning(
                "fault=%s confirmed=%s mode=%s",
                fault,
                confirmed,
                "automatic" if self.automatic else "observe",
            )
            self.last_report = ((fault, confirmed), now)

    def request_start(self, budget, now):
        with lock(self.directory / "launch.lock", blocking=True):
            if self.stopped():
                return
            with lock(self.directory / "master.lock") as fd:
                if fd is None:
                    return
                record = self.admission.status()
                if record.get("state") == "Allowed":
                    # This launch's lifetime lock is free. Unregister the
                    # exact exited generation even if its lease still exists.
                    member = self.admission.etcd.get(self.admission.member)
                    pending = {
                        "generation": record["generation"],
                        "pid": record["pid"],
                        "start_id": record["start_id"],
                        "revision": member["create_revision"] if member else "0",
                        "reason": "process-exited",
                        "event": secrets.token_hex(16),
                    }
                    self.admission.fence(pending, exited=True)
                    # Re-read the resulting state for either outcome. This
                    # also applies the handoff gate to an exited owner.
                    return
                if self.admission.handoff_pending(record, now):
                    self.report("awaiting-partition-handoff", False, now)
                    return
                if not budget.available(now):
                    self.report("master-restart-budget", False, now)
                    return
                token = secrets.token_hex(32)
                if self.admission.prepare(token):
                    budget.record(now)
                    env = {
                        **os.environ,
                        "MOONCAKE_MASTER_LOCK_FD": str(fd),
                        "MOONCAKE_SUBMASTER_ADMISSION_TOKEN": token,
                        "MOONCAKE_SUBMASTER_HEALTH_SOCKET": str(self.socket),
                    }
                    self.spawn(self.args("--launch-master"), env=env, pass_fds=(fd,))

    def isolate(self, record, reply, reason=None):
        path = self.directory / "pending-isolation.json"
        pending = read_state(path)
        with checked_pidfd(record) as fd:
            if fd is None:
                if pending:
                    path.unlink(missing_ok=True)
                return
            if pending and pending["identity"] != record:
                path.unlink(missing_ok=True)
                return
            if not pending:
                admission = self.admission.status()
                member = self.admission.etcd.get(self.admission.member)
                if (
                    self.stopped()
                    or admission.get("state") not in ("Starting", "Allowed")
                    or admission.get("pid") != record["pid"]
                    or admission.get("start_id") != record["start_id"]
                    or (
                        reply
                        and reply["generation"]
                        and admission["generation"] != reply["generation"]
                    )
                ):
                    return
                pending = {
                    "generation": admission["generation"],
                    "pid": record["pid"],
                    "identity": record,
                    "start_id": record["start_id"],
                    "revision": member["create_revision"] if member else "0",
                    "host": self.admission.host(decoded(member)),
                    "was_stopped": paused_threads(record["pid"]),
                    "reason": reason,
                    "event": secrets.token_hex(16),
                }
                result = self.admission.fence(pending, exited=False, dry_run=True)
                if result != "prepared":
                    self.report(f"isolation-{result}", False, time.monotonic())
                    return
                atomic_write(path, pending)

            # Prevent already-admitted RPCs from continuing between cluster
            # fencing and process exit. A D-state task is left for manual
            # handling when the entire process cannot be quiesced.
            signal.pidfd_send_signal(fd, signal.SIGSTOP)
            deadline = time.monotonic() + self.timeout
            while not paused_threads(record["pid"]) and time.monotonic() < deadline:
                time.sleep(0.01)
            if not paused_threads(record["pid"]):
                self.report("process-still-running-after-stop", False, time.monotonic())
                return
            result = self.admission.fence(pending, exited=False)
            LOG.warning(
                "event=%s generation=%s isolation=%s",
                pending["event"],
                pending["generation"],
                result,
            )
            if result == "confirmed":
                signal.pidfd_send_signal(fd, signal.SIGKILL)
                path.unlink(missing_ok=True)
            elif result in ("budget", "replaced"):
                # Never resume a process whose admission was changed. If the
                # same launch is still allowed, release only our local stop.
                admission = self.admission.status()
                if (
                    not pending["was_stopped"]
                    and admission.get("state") in ("Allowed", "Starting")
                    and admission.get("generation") == pending["generation"]
                    and admission.get("start_id") == pending["start_id"]
                ):
                    signal.pidfd_send_signal(fd, signal.SIGCONT)
                path.unlink(missing_ok=True)

    def watchdog(self):
        fd = int(os.environ.pop("MOONCAKE_WATCHDOG_LOCK_FD"))
        os.set_inheritable(fd, False)
        atomic_write(
            self.directory / "watchdog.json",
            identity(os.getpid(), os.readlink("/proc/self/exe")),
        )
        budget = RestartBudget(self.directory / "master-budget.json")
        if self.automatic:
            self.admission = Admission(Etcd(self.config["etcd_endpoints"]), self.config)
        while not STOP:
            self.reap()
            start = time.monotonic()
            try:
                self.record_activity("watchdog", start)
                record = read_state(self.directory / "master.json")
                pending = (self.directory / "pending-isolation.json").exists()
                if pending and self.automatic:
                    self.isolate(record, None)
                elif self.automatic and not matches(record):
                    self.request_start(budget, start)
                else:
                    reply = None
                    try:
                        reply = probe(
                            self.socket, record["pid"] if record else None, self.timeout
                        )
                    except (OSError, ValueError, KeyError):
                        pass
                    frozen = matches(record) and paused_threads(record["pid"])
                    fault, confirmed = self.observation.update(
                        start, record, reply, frozen
                    )
                    if (
                        record
                        and not self.observation.ready
                        and start - record["launched"] >= self.startup_timeout
                        and (not reply or not reply["registration"])
                    ):
                        # Prove the dependency is reachable and this launch is
                        # still in startup before restarting it.
                        startup = self.admission.status() if self.admission else {}
                        confirmed = confirmed or (
                            startup.get("state") == "Starting"
                            and self.observation.failures >= 3
                        )
                        self.report("startup-no-response", confirmed, start)
                    elif fault and self.observation.failures >= 3:
                        self.report(fault, confirmed, start)
                    if (
                        confirmed
                        and self.automatic
                        and not self.stopped()
                        and matches(record)
                    ):
                        self.isolate(record, reply, fault or "startup-no-response")
            except (OSError, ValueError, KeyError) as error:
                self.report(f"watchdog-iteration-{type(error).__name__}", False, start)
            jitter = self.interval * (secrets.randbelow(20) / 100 - 0.1)
            time.sleep(max(0.0, self.interval + jitter - (time.monotonic() - start)))

    def set_stopped(self):
        with lock(self.directory / "launch.lock", blocking=True):
            atomic_write(self.directory / "Stopped", True)

    def set_running(self):
        with lock(self.directory / "launch.lock", blocking=True):
            (self.directory / "Stopped").unlink(missing_ok=True)
        self.ensure_running()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True)
    modes = parser.add_mutually_exclusive_group(required=True)
    for mode in (
        "ensure-running",
        "monitor",
        "watchdog",
        "launch-master",
        "set-stopped",
        "set-running",
    ):
        modes.add_argument("--" + mode, action="store_true")
    args = parser.parse_args()
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        supervisor = Supervisor(args.config)
        for mode in (
            "ensure_running",
            "monitor",
            "watchdog",
            "launch_master",
            "set_stopped",
            "set_running",
        ):
            if getattr(args, mode):
                getattr(supervisor, mode)()
                break
    except (OSError, ValueError, KeyError, RuntimeError) as error:
        LOG.error("startup failed: %s", error)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
