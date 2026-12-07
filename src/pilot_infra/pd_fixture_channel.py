"""Coordinate fixed CPU and MUSA transport checks over a previously admitted pair.

The site supplies container-to-device inspection, admission of observed listeners
and a context manager that observes only the new WRITE stream. The registered
Owner driver supplies the authenticated, recipe-bound channel and its lease.
"""

import secrets
import time
from concurrent.futures import ThreadPoolExecutor

from .pd_transfer_probe import WriteStatus, verify_case


def run_channel_cases(channel, roles, run_id, native_sha, deadline, challenges, *, recipes, hosts, gpu_ids, inspect_device,
                      connect_listeners, watch_write, protocol=2, save_case=None):
    if (set(roles) != {"prefill", "decode"} or len(set(roles.values())) != 2 or set(hosts) != set(roles)
            or set(recipes) != set(roles) or set(gpu_ids) != set(roles) or type(protocol) is not int or protocol not in (1, 2)
            or set(challenges) != {"cpu", "musa"} or len(set(challenges.values())) != 2):
        raise ValueError("Expected two separate roles and two fresh transfer cases")
    by_node = {node: role for role, node in roles.items()}
    src, dst = roles["prefill"], roles["decode"]
    def single(memory):
        challenge = challenges[memory]
        tracker = WriteStatus(run_id, challenge)

        def send(node, operation, **fields):
            if time.time() >= deadline:
                raise TimeoutError("Native transfer case expired")
            channel.send(node, {"type": "native_fixture", "run_id": run_id, "challenge": challenge,
                                "memory": memory, "op": operation, **fields})

        def receive(event, participants, seconds):
            keys = {(node, "native_" + event) for node in participants}
            remaining = min(seconds, deadline - time.time())
            if remaining <= 0:
                raise TimeoutError("Native transfer case expired")
            rows = channel.wait_for(keys, remaining)
            if set(rows) != keys:
                raise ValueError("Unexpected fixture channel responses")
            for (node, _), row in rows.items():
                identity = (run_id, challenge, memory, recipes[by_node[node]])
                if tuple(row.get(k) for k in ("run_id", "challenge", "memory", "recipe_sha256")) != identity:
                    raise ValueError("Fixture event came from a different run or role")
            return {node: row for (node, _), row in rows.items()}

        secret = secrets.token_hex(32)
        for node in roles.values():
            send(node, "prepare", key=secret)
        del secret
        endpoints = receive("ready", roles.values(), 100)
        for node, row in endpoints.items():
            ports = [row.get(k) for k in ("rpc", "data")]
            if (not all(type(port) is int and 1024 <= port <= 65535 for port in ports) or ports[0] == ports[1]
                    or row.get("session") != hosts[by_node[node]] + ":" + str(ports[0])
                    or row.get("native_transfer_sha256") != native_sha or type(row.get("mapped_processes")) is not int
                    or row["mapped_processes"] != 1 or type(row.get("pid")) is not int or row["pid"] <= 0):
                raise ValueError("Native helper identity, session or listeners differ from the reviewed recipe")
        if endpoints[src].get("descriptor") is not None or not isinstance(endpoints[dst].get("descriptor"), dict):
            raise ValueError("Expected one destination allocation on the receiving role")
        descriptor = endpoints[dst]["descriptor"]
        # Only the authenticated write command receives the ephemeral allocation and tag.
        public = {node: {k: row[k] for k in ("rpc", "data", "pid")} for node, row in endpoints.items()}
        with ThreadPoolExecutor(max_workers=2) as pool:
            checks = {role: pool.submit(inspect_device, role, public[node]["pid"], memory) for role, node in roles.items()}
            devices = {role: future.result() for role, future in checks.items()}
        if any(memory == "cpu" and value is not None or memory == "musa" and (type(value) is not int or value not in gpu_ids[role])
               for role, value in devices.items()):
            raise ValueError("Native fixture device is outside the approved role")
        connect_listeners(public, deadline)
        with watch_write(src, public[dst]["data"], tracker):
            send(src, "write", session=endpoints[dst]["session"], descriptor=descriptor)
            receive("wrote", [src], 90)
            for node in roles.values():
                send(node, "observe")
            observed = receive("observed", roles.values(), 25)
            for node in roles.values():
                send(node, "close")
            exited = receive("retired", roles.values(), 35)
        item = {"source": observed[src]["observation"], "destination": observed[dst]["observation"], "ack": tracker.summary(),
                "runtime": {role: {"recipe_sha256": recipes[role], "native_transfer_sha256": native_sha,
                                   "mapped_processes": endpoints[node]["mapped_processes"], "physical_gpu_id": devices[role],
                                   "helper_exited": exited[node].get("helper_exited")} for role, node in roles.items()}}
        verify_case(item["source"], item["destination"], item["ack"], expected_protocol=protocol)
        if not all(row["helper_exited"] is True for row in item["runtime"].values()):
            raise ValueError("Native helper retirement was not confirmed")
        if save_case:
            save_case(memory, item)
        return item

    return {memory: single(memory) for memory in ("cpu", "musa")}
