import base64
import hashlib
import json
import os
import subprocess
import sys
import time
import uuid
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace

import pytest

from pilot_infra import pd_site_gateway_observer as observer
from pilot_infra import pd_site_runtime
from pilot_infra.pd_model_transport_ports import _identity
from pilot_infra.pd_site_gateway_control import guest_program, route_binding
from pilot_infra.pd_transfer_probe import OK
from tests.test_pd_site_gateway import write
from tests.test_pd_site_gateway_receipt import prepared_windows

GUEST = """
import base64,json,os,socket,sys
marker,stream_id=sys.argv[1:]
path='/dev/shm/pilot-gw-'+marker
tap=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)
tap.bind(path)
tap.listen(1)
wire=socket.socket()
wire.bind(('127.0.0.3',0))
wire.listen(1)
print(wire.getsockname()[1],flush=True)
try:
 route=sys.stdin.readline().strip()
 audit,_=tap.accept()
 with audit, audit.makefile('rb') as replies:
  def emit(event):
   audit.sendall(json.dumps(event).encode()+b'\\n')
   if replies.readline()!=b'ok\\n': raise EOFError()
  emit({'kind':'attach','route_sha256':route})
  if sys.stdin.readline().strip()!='flow': raise EOFError()
  conn,_=wire.accept()
  with conn:
   emit({'kind':'connection','id':stream_id,'origin':'prefill','destination_rank':0,'service':'data','local':list(conn.getsockname()),'peer':list(conn.getpeername())})
   block=conn.recv(4096)
   emit({'kind':'traffic','outbound':True,'frame':{'type':'data','id':stream_id,'seq':0,'data':base64.b64encode(block).decode()}})
   emit({'kind':'traffic','outbound':False,'frame':{'type':'ack','id':stream_id,'seq':0}})
   status=(0x4D435456<<32).to_bytes(8,'little')
   emit({'kind':'traffic','outbound':False,'frame':{'type':'data','id':stream_id,'seq':0,'data':base64.b64encode(status).decode()}})
   conn.sendall(status)
   emit({'kind':'traffic','outbound':True,'frame':{'type':'ack','id':stream_id,'seq':0}})
   emit({'kind':'seal'})
except (EOFError,BrokenPipeError,ConnectionError):
 pass
finally:
 tap.close()
 wire.close()
 os.unlink(path)
"""


@pytest.mark.skipif(not sys.platform.startswith("linux") or not hasattr(os, "pidfd_open"), reason="requires Linux peer credentials, pidfds and procfs TCP ownership")
@pytest.mark.parametrize("fault", ["none", "gateway_uid", "wrong_rank_process"])
def test_independent_gateway_tap_reads_real_credentials_socket_owners_bytes_and_status(tmp_path, monkeypatch, fault):
    prefill, decode = prepared_windows()
    marker, stream_id = uuid.uuid4().hex, uuid.uuid4().hex
    body = {"request_id": marker, "holders": {}, "ranks": {}}
    gw = prefill["gateway_receipt"]["gateway"]
    with ExitStack() as stack:
        def worker(argv):
            proc = stack.enter_context(subprocess.Popen([sys.executable, "-u", "-c", *argv], stdin=subprocess.PIPE,
                                                        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True))
            stack.callback(proc.kill)
            return proc
        guest = worker([GUEST, marker, stream_id])
        port = int(guest.stdout.readline())
        path = Path("/dev/shm")/("pilot-gw-"+marker)
        stack.callback(path.unlink, missing_ok=True)
        msg = write(0x4560, b"physical-kv")
        active = worker(["import base64,socket,sys;s=socket.create_connection(('127.0.0.3',int(sys.argv[1])));"
                         "s.sendall(base64.b64decode(sys.argv[2]));s.recv(8);sys.stdin.read(1)", str(port), base64.b64encode(msg).decode()])
        quiet = worker(["import sys;sys.stdin.read(1)"])
        ns = Path("/proc/self/ns/net").stat()
        for role, w in (("prefill", prefill), ("decode", decode)):
            h = w["gateway_receipt"]["gateway"]
            body["holders"][role] = {k: h[k] for k in ("profile_sha256", "holder_id", "holder_runtime_sha256", "netns")}
            body["holders"][role]["netns"] = [ns.st_dev, ns.st_ino]
            for i, row in enumerate(w["before"]["ranks"]):
                row["native_init"]["net_ns"] = ns.st_ino
                if role == "prefill":
                    pid = (quiet.pid, active.pid if fault != "wrong_rank_process" else os.getpid())[i]
                    row["host_pid"] = pid
                    row["native_init"].update(_identity(Path("/proc")/str(pid)))
            body["ranks"][role] = w["before"]["ranks"]
        row = body["ranks"]["decode"][0]
        row["native_init"]["data_candidate"]["port"] = row["native_listeners"]["data"]["port"] = port
        gw.update(host_pid=guest.pid, holder_init_pid=os.getpid(), netns=[ns.st_dev, ns.st_ino],
                  process=_identity(Path("/proc")/str(guest.pid)), program_sha256=hashlib.sha256(guest_program().encode()).hexdigest())
        route, _ = route_binding(prefill["scope"], body)
        guest.stdin.write(route+"\n")
        guest.stdin.flush()
        original = {"container_id": gw["holder_id"], "runtime_sha256": gw["holder_runtime_sha256"]}
        monkeypatch.setattr(pd_site_runtime, "_inspect", lambda *_: original)
        monkeypatch.setattr(observer, "GATEWAY_UID", os.geteuid() + int(fault == "gateway_uid"))
        def check_fixture_program(pid, spec):
            assert pid == guest.pid and spec["request_id"] == marker and GUEST.encode() in (Path("/proc")/str(pid)/"cmdline").read_bytes()
        monkeypatch.setattr(observer, "verify_program", check_fixture_program)
        scope = prefill["scope"]
        engine = prefill["engine_identity"]
        capture = SimpleNamespace(scope=scope, marker=marker, before={"ranks": body["ranks"]["prefill"]}, generation=lambda: engine,
                                  closed=False, folder=tmp_path, lease=time.time()+30, frozen={"pd_dp_protocol": "attention_dp2_gateway_v1",
                                  "engine_identity": engine, "dp_gateway_profile_sha256": gw["profile_sha256"], "engine_netns": gw["netns"]})
        bound = {**body, "route_sha256": route, "gateway": gw}
        if fault == "gateway_uid":
            with pytest.raises(ValueError, match="peer"):
                observer.GatewayObservation(capture, bound)
            return
        tap = observer.GatewayObservation(capture, bound)
        stack.callback(tap.close)
        guest.stdin.write("flow\n")
        guest.stdin.flush()
        assert tap.finished.wait(5)
        archived = tmp_path/"dp-gateway-window.json"
        if fault == "wrong_rank_process":
            assert not tap.sealed and not archived.exists()
            return
        assert tap.sealed and json.loads(archived.read_text()) == tap.receipt
        flow, = tap.receipt["streams"]
        assert flow["connection"]["rank"] == 1 and flow["connection"]["engine_pid"] == active.pid
        assert flow["connection"]["gateway_pid"] == guest.pid and flow["connection"]["gateway_inode"] != flow["connection"]["engine_inode"]
        assert flow["forward"] == {"bytes": len(msg), "sha256": hashlib.sha256(msg).hexdigest()}
        assert flow["reverse"] == {"bytes": len(OK), "sha256": hashlib.sha256(OK).hexdigest()}
        assert flow["writes"][0]["payload_sha256"] == hashlib.sha256(b"physical-kv").hexdigest()
