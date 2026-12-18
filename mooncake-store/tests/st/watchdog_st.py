"""Linux process fault injection with real SubMasters and etcd."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import contextlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import select
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from urllib.request import Request, urlopen

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
import mooncake_monitor as monitor


def wait_for(description, test, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            value = test()
            if value:
                return value
        except (OSError, KeyError):
            pass
        time.sleep(0.1)
    raise AssertionError(f"timeout waiting for {description}")


def ports(count):
    with contextlib.ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(count)]
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]


def daemon_at(path):
    record = monitor.read_state(path)
    return record if monitor.matches(record) else None


def send(record, signum):
    with monitor.checked_pidfd(record) as fd:
        if fd is not None:
            signal.pidfd_send_signal(fd, signum)
            return True
    return False


def scenario(args, root, etcd_binary):
    etcd_port, peer_port, master_a, master_b, metrics_a, metrics_b = ports(6)
    endpoint = f"127.0.0.1:{etcd_port}"
    peer_endpoint = f"http://127.0.0.1:{peer_port}"
    client_endpoint = f"http://{endpoint}"
    with contextlib.ExitStack() as cleanup:

        def spawn(argv, log, env=None):
            out = cleanup.enter_context((root / log).open("wb"))
            proc = subprocess.Popen(
                argv,
                cwd=root,
                stdin=subprocess.DEVNULL,
                stdout=out,
                stderr=out,
                env=env,
            )

            def shutdown():
                if proc.poll() is None:
                    proc.kill()
                proc.wait(timeout=10)

            cleanup.callback(shutdown)
            return proc

        etcd_process = spawn(
            [
                etcd_binary,
                "--data-dir",
                str(root / "etcd"),
                "--listen-client-urls",
                client_endpoint,
                "--advertise-client-urls",
                client_endpoint,
                "--listen-peer-urls",
                peer_endpoint,
                "--initial-advertise-peer-urls",
                peer_endpoint,
                "--initial-cluster",
                f"default={peer_endpoint}",
            ],
            "etcd.log",
        )
        etcd = monitor.Etcd([endpoint])
        wait_for("etcd", lambda: etcd.call("range", {"key": monitor.b64("init")}))
        namespace = "watchdog-st"
        prefix = f"/cvm/{namespace}/"
        first, second = f"127.0.0.1:{master_a}", f"127.0.0.1:{master_b}"

        def flags(rpc, metrics):
            return [
                str(args.master),
                "--rpc_address=127.0.0.1",
                f"--rpc_port={rpc}",
                f"--metrics_port={metrics}",
                "--ha_mode=submaster",
                "--enable_ha=true",
                "--enable_oplog=true",
                "--ha_backend_type=etcd",
                f"--etcd_endpoints={endpoint}",
                f"--cluster_id={namespace}",
                "--expected_submaster_count=2",
                "--submaster_standby_copies=1",
                f"--root_fs_dir={root / str(rpc)}",
            ]

        runtime = root / "wd"
        config = root / "watchdog.json"
        monitor.atomic_write(
            config,
            {
                "runtime_dir": str(runtime),
                "mode": "automatic",
                "cluster_id": namespace,
                "master_id": first,
                "etcd_endpoints": [endpoint],
                "master_command": flags(master_a, metrics_a),
                "minimum_surviving_hosts": 1,
                "probe_interval_seconds": 0.25,
                "probe_timeout_seconds": 0.12,
                "stall_seconds": 3,
                "startup_timeout_seconds": 30,
            },
        )
        env = {
            **os.environ,
            "MOONCAKE_HOST_ID": "watchdog-st-host-a",
            "MOONCAKE_TEST_FAILPOINT_DIR": str(root),
            "MOONCAKE_TEST_FAILPOINT_TIMEOUT_SEC": "90",
        }
        command = [sys.executable, str(args.monitor), "--config", str(config)]

        def invoke(flag):
            subprocess.run([*command, flag], cwd=root, env=env, check=True, timeout=10)

        def shutdown_daemons():
            invoke("--set-stopped")
            master = monitor.read_state(runtime / "master.json")
            if master:
                send(master, signal.SIGKILL)
            for name in ("watchdog.json", "monitor.json"):
                daemon = daemon_at(runtime / name)
                if daemon:
                    send(daemon, signal.SIGTERM)

        cleanup.callback(shutdown_daemons)

        admission = monitor.Admission(
            etcd, {"cluster_id": namespace, "master_id": first}
        )
        member_a = prefix + "masters/" + first
        member_b = prefix + "masters/" + second

        def generation(number):
            current = admission.status()
            return (
                current
                if current.get("generation") == number
                and current.get("state") == "Allowed"
                else None
            )

        if args.fault == "restart-budget":
            failed = monitor.read_state(config)
            failed["master_command"] = ["/bin/false"]
            monitor.atomic_write(config, failed)
            check_restart_budget(runtime, invoke, etcd_process)
            return

        if args.fault == "guardrails":
            with ThreadPoolExecutor(max_workers=6) as callers:
                list(callers.map(invoke, ["--ensure-running"] * 6))
        else:
            invoke("--ensure-running")
        initial = wait_for("first admission", lambda: generation(1))
        pid = initial["pid"]
        invoke("--ensure-running")
        assert admission.status()["pid"] == pid

        def healthy_probe(expected_pid, *, serving=False):
            response = monitor.probe(runtime / "health.sock", expected_pid, 0.25)
            if response["registration"] and response["etcd_reachable"]:
                if not serving or response.get("business", 0):
                    return response
            return None

        health = wait_for(
            "a running RPC pool probe", lambda: healthy_probe(pid, serving=True)
        )
        assert health["generation"] == 1
        for item in ("cvm", "replay"):
            wait_for(
                f"{item} progress",
                lambda: (healthy_probe(pid) or {}).get(item, 0) > health[item],
            )

        peer = spawn(
            flags(master_b, metrics_b),
            "peer.log",
            {**os.environ, "MOONCAKE_HOST_ID": "watchdog-st-host-b"},
        )
        wait_for("second registration", lambda: etcd.get(member_b))

        def assignment():
            return monitor.decoded(etcd.get(prefix + "partitions/0000"))

        original = wait_for(
            "initial partition owner",
            lambda: (
                candidate
                if (candidate := assignment()).get("primary_id") == first
                else None
            ),
        )
        assert second in original["standby_ids"]
        if args.fault == "guardrails":
            check_guardrails(runtime, invoke, etcd, admission, assignment, original)
            return

        watchdog = wait_for(
            "watchdog identity", lambda: daemon_at(runtime / "watchdog.json")
        )
        assert send(watchdog, signal.SIGKILL)
        wait_for(
            "watchdog restarted by monitor",
            lambda: (
                candidate
                if (candidate := daemon_at(runtime / "watchdog.json"))
                and candidate["pid"] != watchdog["pid"]
                else None
            ),
        )
        assert admission.status()["pid"] == pid

        old_monitor = wait_for(
            "monitor identity", lambda: daemon_at(runtime / "monitor.json")
        )
        running_watchdog = daemon_at(runtime / "watchdog.json")
        assert send(old_monitor, signal.SIGKILL)
        invoke("--ensure-running")
        wait_for(
            "cron entry restores monitor",
            lambda: (
                replacement
                if (replacement := daemon_at(runtime / "monitor.json"))
                and replacement["pid"] != old_monitor["pid"]
                else None
            ),
        )
        assert daemon_at(runtime / "watchdog.json") == running_watchdog

        before = monitor.read_state(runtime / "master.json")
        register_revision = etcd.get(member_a)["create_revision"]
        if args.fault == "cvm":
            wait_for(
                "managed CVM leads", lambda: (healthy_probe(pid) or {}).get("leader")
            )
            wait_for("route table published", lambda: etcd.get(prefix + "route_table"))
            current_progress = monitor.probe(runtime / "health.sock", pid, 0.25)["cvm"]
            wait_for(
                "CVM loop active after bootstrap",
                lambda: (healthy_probe(pid) or {}).get("cvm", 0) > current_progress,
            )
            (root / "cvm_watchdog_control_loop.arm").touch()
            wait_for(
                "CVM loop blocked",
                lambda: (root / "cvm_watchdog_control_loop.hit").exists(),
            )
            assert monitor.probe(runtime / "health.sock", pid, 0.25)["etcd_reachable"]
            assert etcd.get(member_a)["create_revision"] == register_revision
            assert not monitor.paused_threads(pid)
            fault = "cvm-stalled"
        else:
            assert send(before, signal.SIGSTOP)
            fault = "frozen"

        def event(reason, expected_generation):
            for row in etcd.members(admission.events):
                value = monitor.decoded(row)
                if (
                    value["reason"] == reason
                    and value["generation"] == expected_generation
                ):
                    return value

        isolated = wait_for(f"{fault} instance fenced", lambda: event(fault, 1))
        assert isolated["registration_revision"] == register_revision
        wait_for("fenced process exited", lambda: not monitor.matches(before))
        wait_for(
            "isolated partition Stable on the new CVM leader",
            lambda: (
                assignment().get("primary_id") == second
                and assignment()["epoch"] > original["epoch"]
                and assignment()["state"] == 0
                and monitor.unb64(etcd.get(prefix + "leader")["value"]).startswith(
                    second + "|"
                )
            ),
            timeout=60,
        )
        restarted = wait_for(
            "fenced instance restarted", lambda: generation(2), timeout=65
        )
        assert restarted["pid"] != pid
        second_probe = wait_for(
            "second generation probe", lambda: healthy_probe(restarted["pid"])
        )
        assert second_probe["generation"] == 2
        wait_for(
            "restarted standby replay progress",
            lambda: (healthy_probe(restarted["pid"]) or {}).get("replay", 0)
            > second_probe["replay"],
        )
        assert peer.poll() is None

        # Prevent relaunch under etcd loss. The same generation is still
        # authoritative once quorum becomes reachable again.
        current = monitor.read_state(runtime / "master.json")
        etcd_process.send_signal(signal.SIGSTOP)
        try:
            assert send(current, signal.SIGKILL)
            time.sleep(3)
            assert monitor.read_state(runtime / "master.json") == current
        finally:
            etcd_process.send_signal(signal.SIGCONT)
        wait_for("exited event after etcd recovery", lambda: event("process-exited", 2))
        third = wait_for("exited process relaunched", lambda: generation(3))
        assert third["pid"] != current["pid"]
        wait_for("third generation probe", lambda: healthy_probe(third["pid"]))

        # Use exactly the old process identity to prove a delayed local action
        # cannot affect the currently admitted instance.
        assert not send(current, signal.SIGKILL)
        invoke("--set-stopped")
        monitor.atomic_write(
            runtime / "master-budget.json", {"boot": monitor.BOOT_ID, "attempts": []}
        )
        assert send(monitor.read_state(runtime / "master.json"), signal.SIGKILL)
        time.sleep(2)
        assert monitor.read_state(runtime / "master.json")["pid"] == third["pid"]


def check_restart_budget(runtime, invoke, etcd_process):
    def attempts():
        return monitor.read_state(runtime / "master-budget.json", {"attempts": []})[
            "attempts"
        ]

    etcd_process.send_signal(signal.SIGSTOP)
    try:
        invoke("--ensure-running")
        wait_for(
            "watchdog started with etcd unavailable",
            lambda: daemon_at(runtime / "watchdog.json"),
        )
        time.sleep(2.1)
        assert attempts() == []
        assert not (runtime / "master.json").exists()
    finally:
        etcd_process.send_signal(signal.SIGCONT)

    wait_for(
        "two local startup failures after quorum recovery", lambda: len(attempts()) == 2
    )
    previous_launch = monitor.read_state(runtime / "master.json")
    original = daemon_at(runtime / "watchdog.json")
    assert send(original, signal.SIGKILL)
    replacement = wait_for(
        "watchdog restarts with persisted budget",
        lambda: daemon
        if (daemon := daemon_at(runtime / "watchdog.json")) != original
        else None,
    )
    assert replacement
    wait_for("third startup failure consumes last slot", lambda: len(attempts()) == 3)
    before = wait_for(
        "last child recorded its own identity",
        lambda: record
        if (record := monitor.read_state(runtime / "master.json"))
        and record != previous_launch
        else None,
    )
    # Stay beyond the next exponential delay to distinguish budget exhaustion
    # from a watchdog that is simply sleeping until its next attempt.
    time.sleep(8.5)
    assert len(attempts()) == 3
    assert monitor.read_state(runtime / "master.json") == before
    invoke("--set-stopped")
    invoke("--ensure-running")
    assert (runtime / "Stopped").exists()
    assert monitor.read_state(runtime / "master.json") == before


def check_guardrails(runtime, invoke, etcd, admission, assignment, original):
    registration = etcd.get(admission.member)["create_revision"]
    instance = admission.status()
    members_before = {
        row["key"]: row["create_revision"]
        for row in etcd.members(admission.member_prefix)
    }

    def verify_unchanged():
        assert admission.status() == instance
        assert {
            row["key"]: row["create_revision"]
            for row in etcd.members(admission.member_prefix)
        } == members_before
        assert etcd.get(admission.member)["create_revision"] == registration
        assert etcd.members(admission.events) == []
        current = assignment()
        assert (current["primary_id"], current["epoch"]) == (
            original["primary_id"],
            original["epoch"],
        )

    assert len(monitor.read_state(runtime / "watchdog-budget.json")["attempts"]) == 1
    for name in ("monitor", "watchdog"):
        record_file = runtime / f"{name}.json"
        activity_file = runtime / f"{name}.activity.json"
        daemon = wait_for(f"{name} identity", lambda: daemon_at(record_file))
        wait_for(f"{name} activity", lambda: monitor.read_state(activity_file))
        assert send(daemon, signal.SIGSTOP)
        try:
            last = monitor.read_state(activity_file)["monotonic"]
            invoke("--ensure-running")
            time.sleep(5.3)
            assert monitor.read_state(activity_file)["monotonic"] == last
            assert time.monotonic() - last > 5
            assert daemon_at(record_file) == daemon
            verify_unchanged()
        finally:
            assert send(daemon, signal.SIGCONT)
        wait_for(
            f"{name} resumes activity",
            lambda: monitor.read_state(activity_file)["monotonic"] > last,
        )

    # The process and all execution groups keep running even though the
    # watchdog temporarily cannot open its configured socket pathname.
    path = runtime / "health.sock"
    renamed = runtime / "health.off"
    path.rename(renamed)
    try:
        wait_for(
            "repeated socket failures reported without confirmation",
            lambda: "fault=socket-unavailable confirmed=False"
            in (runtime / "watchdog.log").read_text(),
            timeout=15,
        )
        verify_unchanged()
    finally:
        renamed.rename(path)
    wait_for("socket recovered", lambda: monitor.probe(path, instance["pid"], 0.4))


class TrafficClient:
    def __init__(self, cleanup, root, binary, endpoints, *, mount=False, address=None):
        port = ports(1)[0]
        path = root / f"client-{port}.log"
        pipe = cleanup.enter_context(path.open("w+b"))
        self.process = subprocess.Popen(
            [
                str(binary),
                address or "etcd://" + endpoints,
                f"127.0.0.1:{port}",
                "mount" if mount else "client",
            ],
            cwd=root,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=pipe,
            text=True,
        )
        self.log = pipe
        cleanup.callback(self.close)

    def close(self):
        if self.process.poll() is None:
            self.process.kill()
        self.process.wait(timeout=10)

    def receive(self, timeout=20):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if not select.select(
                [self.process.stdout], [], [], deadline - time.monotonic()
            )[0]:
                break
            line = self.process.stdout.readline()
            if line.startswith("WATCHDOG_ST "):
                return line.removeprefix("WATCHDOG_ST ").strip()
            if not line:
                break
        self.log.seek(0)
        detail = self.log.read().decode(errors="replace").splitlines()[-12:]
        raise AssertionError(f"client response missing: {detail}")

    def send(self, command):
        self.process.stdin.write(command + "\n")
        self.process.stdin.flush()

    def call(self, command):
        self.send(command)
        return self.receive()


def lose_fence_response(cleanup, endpoint, event_prefix):
    """Use a real etcd commit and suppress only its first fence response."""
    dropped = threading.Event()
    event_ids = []

    class Gateway(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            request = Request(
                f"http://{endpoint}{self.path}",
                body,
                {"Content-Type": "application/json"},
            )
            with urlopen(request, timeout=5) as response:
                result = response.read()
            if self.path == "/v3/kv/txn" and json.loads(result).get("succeeded"):
                for operation in json.loads(body).get("success", []):
                    key = monitor.unb64(operation.get("request_put", {}).get("key", ""))
                    if key.startswith(event_prefix) and not dropped.is_set():
                        event_ids.append(key.removeprefix(event_prefix))
                        dropped.set()
                        time.sleep(1.1)
                        return
            self.send_response(200)
            self.end_headers()
            self.wfile.write(result)

        def log_message(self, *_):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Gateway)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    def stop_gateway():
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)

    cleanup.callback(stop_gateway)
    return f"http://127.0.0.1:{server.server_port}", dropped, event_ids


def mount_store(cleanup, root, args, etcd, prefix, endpoints, owner):
    def segment_names():
        return {
            monitor.decoded(row)["segment_name"]
            for row in etcd.members(prefix + "segments/")
        }

    before = segment_names()
    store = TrafficClient(
        cleanup, root, args.client, ",".join(endpoints), mount=True, address=owner
    )
    reply = store.receive(25)
    assert reply == "ready", reply
    added = wait_for(
        "new mounted store visible in etcd", lambda: segment_names() - before
    )
    assert len(added) == 1
    return store, added.pop()


def check_peer_outage(cleanup, root, args, etcd, prefix, endpoints, addresses, old):
    def registrations():
        return {
            row["key"]: row["create_revision"]
            for row in etcd.members(prefix + "masters/")
        }

    def assignment_epochs():
        return {
            value["partition_id"]: (value["primary_id"], value["epoch"])
            for row in etcd.members(prefix + "partitions/")
            for value in [monitor.decoded(row)]
        }

    for i in range(3):
        log = root / f"wd{i}" / "master.log"
        wait_for(
            "managed master observed a blocked peer RPC",
            lambda: "event=test_submaster_peer_rpc_blocked"
            in log.read_text(errors="replace"),
        )
    leader = etcd.get(prefix + "leader")
    original_registrations = registrations()
    original_assignments = assignment_epochs()
    assert len(original_registrations) == 5 and len(original_assignments) == 1024
    stores = [
        mount_store(cleanup, root, args, etcd, prefix, endpoints, owner)
        for owner in addresses[:3]
    ]
    until = time.monotonic() + 6
    sample = 0
    while time.monotonic() < until:
        for address, (client, segment) in zip(addresses[:3], stores):
            key = client.call(f"key peer-fault-{sample} {old[address]['partition_id']}")
            assert client.call(f"put_on {key} local-bytes {segment}") == "0"
            assert client.call(f"get {key}") == "local-bytes"
        sample += 1
        time.sleep(0.2)
    assert sample >= 3
    assert etcd.get(prefix + "leader")["mod_revision"] == leader["mod_revision"]
    assert registrations() == original_registrations
    assert assignment_epochs() == original_assignments
    assert etcd.members(prefix + "watchdog/events/") == []
    print(
        f"peer RPC failures observed on three guarded hosts; local_write_reads={sample * 3}"
    )


def scenario_dual(args, root, etcd_binary):
    # Five voting members and five logical hosts, including three with guardians.
    numbers = ports(20)
    endpoints = [f"127.0.0.1:{p}" for p in numbers[:5]]
    peer_urls = [f"http://127.0.0.1:{p}" for p in numbers[5:10]]
    addresses = [f"127.0.0.1:{p}" for p in numbers[10:15]]
    initial = ",".join(f"n{i}={peer_urls[i]}" for i in range(5))
    namespace = "watchdog-dual"
    prefix = f"/cvm/{namespace}/"

    with contextlib.ExitStack() as cleanup:

        def start(command, env=None):
            process = subprocess.Popen(
                command,
                cwd=root,
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )

            def close():
                if process.poll() is None:
                    process.kill()
                process.wait(timeout=10)

            cleanup.callback(close)

        for i, endpoint in enumerate(endpoints):
            url, peer = f"http://{endpoint}", peer_urls[i]
            start(
                [
                    etcd_binary,
                    "--name",
                    f"n{i}",
                    "--data-dir",
                    str(root / f"etcd{i}"),
                    "--listen-client-urls",
                    url,
                    "--advertise-client-urls",
                    url,
                    "--listen-peer-urls",
                    peer,
                    "--initial-advertise-peer-urls",
                    peer,
                    "--initial-cluster",
                    initial,
                ]
            )
        etcd = monitor.Etcd(endpoints)
        wait_for(
            "five-member etcd quorum",
            lambda: etcd.call("range", {"key": monitor.b64("ready")}),
        )
        etcd.txn(
            [],
            monitor.put(
                prefix + "rebalance_control",
                {"paused": True, "pinned": [], "manual_queue": [], "request_seq": 0},
            ),
        )

        def guardian_cli(command, env, flag):
            subprocess.run([*command, flag], cwd=root, env=env, check=True, timeout=10)

        def stop_guardian(command, env, runtime):
            guardian_cli(command, env, "--set-stopped")
            for name in ("master.json", "watchdog.json", "monitor.json"):
                record = daemon_at(runtime / name)
                if record:
                    send(record, signal.SIGKILL)

        business = args.fault == "business"
        peer_outage = args.fault == "peer"
        event_prefix = prefix + "watchdog/events/"
        if business:
            gateway, dropped, dropped_ids = lose_fence_response(
                cleanup, endpoints[0], event_prefix
            )
        runtimes = []
        failpoints = [root / f"failpoint{i}" for i in range(5)]
        for i, address in enumerate(addresses):
            failpoints[i].mkdir()
            if peer_outage:
                (failpoints[i] / "submaster_peer_rpc_unreachable.arm").touch()
            (root / f"data{i}").mkdir()
            env = {
                **os.environ,
                "MOONCAKE_HOST_ID": f"dual-host-{i}",
                "MOONCAKE_TEST_FAILPOINT_DIR": str(failpoints[i]),
                "MOONCAKE_TEST_FAILPOINT_TIMEOUT_SEC": "100",
            }
            command = [
                str(args.master),
                "--rpc_address=127.0.0.1",
                f"--rpc_port={numbers[10+i]}",
                f"--metrics_port={numbers[15+i]}",
                "--ha_mode=submaster",
                "--enable_ha=true",
                "--enable_oplog=true",
                "--ha_backend_type=etcd",
                "--expected_submaster_count=5",
                "--submaster_standby_copies=2",
                f"--cluster_id={namespace}",
                "--etcd_endpoints=" + ",".join(endpoints),
                f"--root_fs_dir={root / f'data{i}'}",
            ]
            if business and i < 2:
                command.append("--handler_worker_thread_num=1")
            if i >= 3:
                start(command, env)
                continue
            runtime, config = root / f"wd{i}", root / f"wd{i}.json"
            monitor.atomic_write(
                config,
                {
                    "runtime_dir": str(runtime),
                    "mode": "automatic",
                    "cluster_id": namespace,
                    "master_id": address,
                    "etcd_endpoints": [gateway] if business and i == 0 else endpoints,
                    "master_command": command,
                    "probe_interval_seconds": 0.3,
                    "probe_timeout_seconds": 0.15,
                    "stall_seconds": 4,
                    "startup_timeout_seconds": 45,
                },
            )
            cli = [sys.executable, str(args.monitor), "--config", str(config)]
            cleanup.callback(stop_guardian, cli, env, runtime)
            guardian_cli(cli, env, "--ensure-running")
            runtimes.append(runtime)
            wait_for(
                f"registration of {address}",
                lambda: etcd.get(prefix + "masters/" + address),
            )

        wait_for(
            "full route table", lambda: etcd.get(prefix + "route_table"), timeout=45
        )

        def original_partitions():
            owners = {}
            for row in etcd.members(prefix + "partitions/"):
                a = monitor.decoded(row)
                if a["primary_id"] in addresses[:3] and len(a["standby_ids"]) == 2:
                    owners.setdefault(a["primary_id"], a)
            return owners if len(owners) == 3 else None

        old = wait_for("three owners with two standby copies", original_partitions)
        if business or peer_outage:
            for i in range(5):

                def ready():
                    with urlopen(
                        f"http://127.0.0.1:{numbers[15+i]}/health", timeout=2
                    ) as response:
                        return json.load(response)["service_ready"]

                wait_for(f"business RPC on owner {i}", ready, timeout=45)
        if peer_outage:
            check_peer_outage(
                cleanup, root, args, etcd, prefix, endpoints, addresses, old
            )
            return
        processes = [
            monitor.read_state(runtime / "master.json") for runtime in runtimes
        ]
        assert send(processes[2], signal.SIGSTOP)
        time.sleep(0.6)
        assert send(processes[2], signal.SIGCONT)

        samples = []
        next_sample = 0

        def sample_healthy():
            nonlocal next_sample
            if not business or time.monotonic() < next_sample:
                return
            start = time.monotonic()
            counter = len(samples)
            key = client.call(
                f"key traffic-{counter} {old[addresses[2]]['partition_id']}"
            )
            assert client.call(f"put_on {key} steady {backing[2]}") == "0"
            assert client.call(f"get {key}") == "steady"
            samples.append(time.monotonic() - start)
            next_sample = time.monotonic() + 0.15

        if business:
            # Each initial owner writes to its own backing range. Keep
            # healthy traffic independent of the injected owners' allocators.
            backing = [
                mount_store(cleanup, root, args, etcd, prefix, endpoints, owner)[1]
                for owner in addresses[:3]
            ]
            client = TrafficClient(cleanup, root, args.client, ",".join(endpoints))
            blocked = [
                TrafficClient(cleanup, root, args.client, ",".join(endpoints))
                for _ in range(2)
            ]
            for connection in [client, *blocked]:
                reply = connection.receive(70)
                assert reply == "ready", reply
            seeds, pending, revisions = [], [], []
            for i, owner in enumerate(addresses[:2]):
                part = old[owner]["partition_id"]
                seeds.append(client.call(f"key durable-{i} {part}"))
                pending.append(client.call(f"key unacknowledged-{i} {part}"))
                assert (
                    client.call(f"put_on {seeds[-1]} before-fence {backing[i]}") == "0"
                )
                assert client.call(f"get {seeds[-1]}") == "before-fence"

                def recovered_baseline():
                    return any(
                        row and int(monitor.unb64(row["value"])) > 0
                        for peer in old[owner]["standby_ids"]
                        if peer in addresses[2:]
                        for row in [
                            etcd.get(prefix + f"standby_progress/{part}/{peer}")
                        ]
                    )

                wait_for("surviving standby replayed seeded write", recovered_baseline)
                revisions.append(
                    etcd.get(prefix + "masters/" + owner)["create_revision"]
                )
            sample_healthy()
            injected = time.monotonic()
            for i, connection in enumerate(blocked):
                (failpoints[i] / "watchdog_put_end_after_route_check.arm").touch()
                connection.send(f"put_on {pending[i]} must-not-commit {backing[i]}")
            for i, owner in enumerate(addresses[:2]):
                wait_for(
                    "PutEnd entered the blocked business worker",
                    lambda: (
                        failpoints[i] / "watchdog_put_end_after_route_check.hit"
                    ).exists(),
                )
                health = monitor.probe(
                    runtimes[i] / "health.sock", processes[i]["pid"], 0.5
                )
                assert health["etcd_reachable"] and health["running"] == 1
                assert (
                    etcd.get(prefix + "masters/" + owner)["create_revision"]
                    == revisions[i]
                )
        else:
            for process in processes[:2]:
                assert send(process, signal.SIGSTOP)

        targets = {prefix + "masters/" + address for address in addresses[:2]}

        def live_fences():
            sample_healthy()
            events = [monitor.decoded(row) for row in etcd.members(event_prefix)]
            return events if targets <= {event["member"] for event in events} else None

        events = wait_for("both concurrent live fences", live_fences)
        assert {event["member"] for event in events} == targets
        assert all(
            event["reason"] == ("business-stalled" if business else "frozen")
            for event in events
        )
        if business:
            fence_time = time.monotonic()
            assert dropped.is_set() and len(dropped_ids) == 1
            assert (
                monitor.decoded(etcd.get(event_prefix + dropped_ids[0]))["member"]
                == prefix + "masters/" + addresses[0]
            )
            for i, connection in enumerate(blocked):
                (failpoints[i] / "watchdog_put_end_after_route_check.release").touch()
                assert (
                    connection.receive() != "0"
                ), "fenced PutEnd returned a successful ACK"

        def assignment(owner):
            key = prefix + f"partitions/{old[owner]['partition_id']:04d}"
            return monitor.decoded(etcd.get(key))

        def both_ready():
            sample_healthy()
            for owner in addresses[:2]:
                current = assignment(owner)
                if (
                    current.get("primary_id") not in addresses[2:]
                    or current["epoch"] <= old[owner]["epoch"]
                    or current["state"] != 0
                ):
                    return False
            return True

        wait_for("partitions Stable after two faults", both_ready, timeout=90)
        if business:
            assert not (runtimes[0] / "pending-isolation.json").exists()
            assert len(etcd.members(event_prefix)) == 2
        healthy = assignment(addresses[2])
        assert healthy["primary_id"] == addresses[2]
        assert healthy["epoch"] == old[addresses[2]]["epoch"]
        assert monitor.matches(processes[2])
        leader = monitor.unb64(etcd.get(prefix + "leader")["value"]).rsplit("|", 1)[0]
        assert leader in addresses[2:]
        if business:
            ready_time = time.monotonic()
            for i, owner in enumerate(addresses[:2]):
                new_owner = assignment(owner)
                assert monitor.unb64(
                    etcd.get(prefix + f"oplog_fence/{old[owner]['partition_id']}")[
                        "value"
                    ]
                ) == (f"{new_owner['primary_id']}|{new_owner['epoch']}")

                def restored():
                    sample_healthy()
                    return client.call(f"get {seeds[i]}") == "before-fence"

                wait_for(f"previously durable bytes on new owner {i}", restored)
                wait_for(
                    f"pending key absent after handoff {i}",
                    lambda: client.call(f"exists {pending[i]}") == "0",
                )
                key = client.call(f"key after-{i} {old[owner]['partition_id']}")
                _, new_segment = mount_store(
                    cleanup,
                    root,
                    args,
                    etcd,
                    prefix,
                    endpoints,
                    new_owner["primary_id"],
                )
                wait_for(
                    f"new write on new owner {i}",
                    lambda: client.call(f"put_on {key} new-owner {new_segment}") == "0",
                )
                wait_for(
                    f"new bytes on new owner {i}",
                    lambda: client.call(f"get {key}") == "new-owner",
                )
            assert len(samples) >= 3
            ordered = sorted(samples)
            p99 = ordered[((99 * len(ordered) + 99) // 100) - 1]
            print(
                f"healthy_samples={len(samples)} healthy_cycle_p99_ms={p99*1000:.1f} "
                f"fence_observed_ms={(fence_time-injected)*1000:.1f} "
                f"ready_observed_ms={(ready_time-injected)*1000:.1f} "
                f"read_write_restored_ms={(time.monotonic()-injected)*1000:.1f}"
            )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--master", required=True, type=Path)
    parser.add_argument("--monitor", required=True, type=Path)
    parser.add_argument(
        "--fault",
        choices=(
            "frozen",
            "cvm",
            "dual",
            "business",
            "guardrails",
            "restart-budget",
            "peer",
        ),
        default="frozen",
    )
    parser.add_argument("--client", type=Path)
    args = parser.parse_args()
    if args.fault in ("business", "peer") and args.client is None:
        parser.error("--client is required for the selected fault scenario")
    etcd = os.environ.get("MOONCAKE_ETCD_BIN") or shutil.which("etcd")
    if not etcd or not hasattr(os, "pidfd_open"):
        print("SKIP: etcd and Linux pidfd support are required")
        return 77
    with tempfile.TemporaryDirectory(prefix="mc-watchdog-") as tmp:
        root = Path(tmp)
        try:
            case = (
                scenario_dual
                if args.fault in ("dual", "business", "peer")
                else scenario
            )
            case(args, root, etcd)
        except Exception:
            for path in sorted(root.glob("*.log")) + sorted(root.glob("wd*/*.log")):
                log = path.relative_to(root)
                if path.exists():
                    print(f"===== {log} =====", file=sys.stderr)
                    print(
                        "\n".join(path.read_text(errors="replace").splitlines()[-12:]),
                        file=sys.stderr,
                    )
            raise
    print("watchdog process, fencing, failover and quorum recovery passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
