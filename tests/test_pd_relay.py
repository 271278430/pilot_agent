"""Socket-level checks for bounded PD stream flow control, without GPUs or SSH."""

import base64
import hashlib
import queue
import socket
import threading
import time
import uuid
from contextlib import ExitStack

import pytest

from pilot_infra.pd_relay import FRAME_BYTES, WindowedRelay


def ident():
    return uuid.uuid4().hex


def get_frame(frames, kind, timeout=3):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        frame = frames.get(timeout=max(0.01, deadline - time.monotonic()))
        if frame["type"] == kind:
            return frame
    raise TimeoutError("Expected relay frame")


def test_bidirectional_megabyte_streams_and_half_close():
    first_client, first_socket = socket.socketpair()
    second_client, second_socket = socket.socketpair()
    connection = ident()
    relay_a = WindowedRelay(lambda frame: relay_b.receive(frame))
    relay_b = WindowedRelay(lambda frame: relay_a.receive(frame))
    try:
        relay_a.attach(connection, first_socket)
        relay_b.attach(connection, second_socket)
        clients = [first_client, second_client]
        payloads = [b"prefill-" * 131072, b"decode--" * 131072]
        received = [bytearray(), bytearray()]
        errors = []

        def send(index):
            try:
                clients[index].sendall(payloads[index])
                clients[index].shutdown(socket.SHUT_WR)
            except OSError as exc:
                errors.append(exc)

        def read(index):
            try:
                while part := clients[index].recv(FRAME_BYTES):
                    received[index].extend(part)
            except OSError as exc:
                errors.append(exc)

        for client in clients:
            client.settimeout(15)
        threads = [threading.Thread(target=func, args=(index,), daemon=True)
                   for func in (send, read) for index in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=20)
        assert not errors and not any(thread.is_alive() for thread in threads)
        for index in range(2):
            assert hashlib.sha256(received[index]).digest() == hashlib.sha256(payloads[1 - index]).digest()
    finally:
        relay_a.close()
        relay_b.close()
        first_client.close()
        second_client.close()


def test_eight_rank_transfers_receive_and_acknowledge_every_state_block():
    """Exercise the relay's real per-stream sockets; the application returns a digest after EOF."""
    ranks, blocks, batch = 8, 90, 12
    prefill = WindowedRelay(lambda frame: decode.receive(frame), max_connections=256)
    decode = WindowedRelay(lambda frame: prefill.receive(frame), max_connections=256)
    receipts = {}
    try:
        for start in range(0, blocks, batch):
            with ExitStack() as sockets:
                streams = []
                for rank in range(ranks):
                    for block in range(start, min(start + batch, blocks)):
                        identity = f"{rank * blocks + block:032x}"
                        sender, prefill_socket = socket.socketpair()
                        receiver, decode_socket = socket.socketpair()
                        for sock in (sender, prefill_socket, receiver, decode_socket):
                            sockets.enter_context(sock)
                        for client in (sender, receiver):
                            client.settimeout(15)
                        prefill.attach(identity, prefill_socket)
                        decode.attach(identity, decode_socket)
                        # Each rank and slot has distinct bytes. Include payloads spanning two frames.
                        seed = hashlib.sha256(f"rank={rank},block={block}".encode()).digest()
                        size = (FRAME_BYTES if block % batch == 0 else 0) + 127 + block
                        payload = (seed * (size // len(seed) + 1))[:size]
                        streams.append((rank, block, sender, receiver, payload))
                assert len(streams) == ranks * min(batch, blocks - start)
                for _, _, sender, _, payload in streams:
                    sender.sendall(payload)
                    sender.shutdown(socket.SHUT_WR)
                for rank, block, sender, receiver, payload in streams:
                    with receiver.makefile('rb') as reader:
                        received = reader.read(len(payload) + 1)
                    assert received == payload
                    receiver.sendall(hashlib.sha256(received).digest())
                    receiver.shutdown(socket.SHUT_WR)
                    with sender.makefile('rb') as reader:
                        receipt = reader.read(hashlib.sha256().digest_size + 1)
                    assert receipt == hashlib.sha256(payload).digest()
                    receipts[rank, block] = receipt
        assert len(set(receipts.values())) == ranks * blocks
        assert len(prefill.used_ids) == len(decode.used_ids) == ranks * blocks
    finally:
        prefill.close()
        decode.close()


def test_sender_waits_for_delivery_acknowledgement():
    client, peer = socket.socketpair()
    frames = queue.Queue()
    relay = WindowedRelay(frames.put)
    connection = ident()
    try:
        relay.attach(connection, peer)
        client.sendall(b"a" * (FRAME_BYTES * 2))
        first = get_frame(frames, "data")
        assert first["seq"] == 0 and 0 < len(base64.b64decode(first["data"])) <= FRAME_BYTES
        with pytest.raises(queue.Empty):
            frames.get(timeout=0.2)
        relay.receive({"type": "ack", "id": connection, "seq": 0})
        assert get_frame(frames, "data")["seq"] == 1
    finally:
        relay.close()
        client.close()


def test_blocked_stream_does_not_block_another_stream():
    clients = []
    peers = []
    frames = queue.Queue()
    relay = WindowedRelay(frames.put)
    one, two = ident(), ident()
    try:
        for connection in (one, two):
            client, peer = socket.socketpair()
            client.settimeout(3)
            clients.append(client)
            peers.append(peer)
            relay.attach(connection, peer)
        peers[0].setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
        payload = base64.b64encode(b"x" * FRAME_BYTES).decode()
        for sequence in range(512):
            relay.receive({"type": "data", "id": one, "seq": sequence, "data": payload})
            try:
                frame = frames.get(timeout=0.1)
                assert frame == {"type": "ack", "id": one, "seq": sequence}
            except queue.Empty:
                break
        else:
            pytest.fail("Could not establish socket backpressure")
        relay.receive({"type": "data", "id": two, "seq": 0, "data": base64.b64encode(b"control").decode()})
        assert get_frame(frames, "ack") == {"type": "ack", "id": two, "seq": 0}
        assert clients[1].recv(7) == b"control"
    finally:
        relay.close()
        for client in clients:
            client.close()


def test_rejects_uncredited_data_and_reused_connection_identity():
    client, peer = socket.socketpair()
    relay = WindowedRelay(lambda _: None)
    connection = ident()
    try:
        relay.attach(connection, peer)
        with pytest.raises(ValueError, match="uncredited"):
            relay.receive({"type": "data", "id": connection, "seq": 1, "data": "YQ=="})
        assert connection not in relay.connections
        with pytest.raises(ValueError, match="acknowledgement"):
            relay.receive({"type": "ack", "id": ident(), "seq": 0})
        relay.receive({"type": "close", "id": connection})
        with pytest.raises(ValueError, match="unknown"):
            relay.receive({"type": "data", "id": ident(), "seq": 0, "data": "YQ=="})
        other_client, other_peer = socket.socketpair()
        try:
            with pytest.raises(ValueError, match="reused"):
                relay.attach(connection, other_peer)
        finally:
            other_client.close()
            other_peer.close()
    finally:
        relay.close()
        client.close()


def test_channel_write_failure_closes_every_stream():
    clients = []
    relay = WindowedRelay(lambda _: (_ for _ in ()).throw(OSError("channel disconnected")))
    try:
        for _ in range(2):
            client, peer = socket.socketpair()
            clients.append(client)
            relay.attach(ident(), peer)
        clients[0].sendall(b"x")
        assert relay.closed.wait(3)
        for client in clients:
            client.settimeout(3)
            assert client.recv(1) == b""
    finally:
        relay.close()
        for client in clients:
            client.close()


@pytest.mark.parametrize("stage", ["reader", "delivery"])
def test_thread_start_failure_closes_all_streams(stage, monkeypatch):
    clients = []
    relay = WindowedRelay(lambda _: None)
    first, second = ident(), ident()
    try:
        for _ in range(2):
            client, peer = socket.socketpair()
            client.settimeout(3)
            clients.append((client, peer))
        relay.attach(first, clients[0][1])
        if stage == "delivery":
            relay.attach(second, clients[1][1])

        class FailedThread:
            def __init__(self, *args, **kwargs):
                pass

            def start(self):
                raise RuntimeError("thread limit reached")

        monkeypatch.setattr("pilot_infra.pd_relay.threading.Thread", FailedThread)
        with pytest.raises(RuntimeError, match="thread limit"):
            if stage == "reader":
                relay.attach(second, clients[1][1])
            else:
                relay.receive({"type": "data", "id": first, "seq": 0, "data": "eA=="})
        assert relay.closed.is_set() and relay.connections == {}
        assert all(client.recv(1) == b"" for client, _ in clients)
        assert {first, second}.issubset(relay.used_ids)
    finally:
        relay.close()
        for client, peer in clients:
            client.close()
            peer.close()


@pytest.mark.parametrize("window", [False, 0, 17, 16])
def test_rejects_excessive_per_stream_or_total_credit(window):
    with pytest.raises(ValueError):
        WindowedRelay(lambda _: None, max_connections=256, window_frames=window)


@pytest.mark.parametrize("fault", ["future_ack", "replay_ack", "timeout_partial", "timeout_full", "peer_closed"])
def test_sender_retires_invalid_or_disconnected_credit(fault):
    frames = queue.Queue()
    window = 3
    relay = WindowedRelay(frames.put, window_frames=window, ack_timeout=.25)
    connection = ident()
    client, peer = socket.socketpair()
    client.settimeout(3)
    try:
        relay.attach(connection, peer)
        for seq in range(1 if fault == "timeout_partial" else window):
            client.sendall(bytes([seq + 1]))
            assert get_frame(frames, "data")["seq"] == seq
        if fault == "peer_closed":
            relay.receive({"type":"close", "id":connection})
        elif fault in {"future_ack", "replay_ack"}:
            if fault == "replay_ack":
                relay.receive({"type":"ack", "id":connection, "seq":0})
            with pytest.raises(ValueError, match="acknowledgement"):
                relay.receive({"type":"ack", "id":connection, "seq":1 if fault == "future_ack" else 0})
        if fault != "peer_closed":
            assert get_frame(frames, "close")["id"] == connection
        assert client.recv(1) == b"" and not relay.connections
    finally:
        relay.close()
        client.close()


@pytest.mark.parametrize("fault", ["early_eof", "excess_credit", "duplicate_data"])
def test_receiver_enforces_order_and_backpressure_per_connection(fault):
    frames = queue.Queue()
    relay = WindowedRelay(frames.put, window_frames=2)
    connection = ident()
    client, peer = socket.socketpair()
    try:
        # Fill the destination socket deterministically. Both data credits stay outstanding.
        peer.setblocking(False)
        block = b"x" * FRAME_BYTES
        while True:
            try:
                peer.send(block)
            except BlockingIOError:
                break
        peer.setblocking(True)
        relay.attach(connection, peer)
        frame = {"type":"data", "id":connection, "seq":0, "data":base64.b64encode(block).decode()}
        relay.receive(frame)
        relay.receive({**frame, "seq":1})
        bad = {"type":"eof", "id":connection} if fault == "early_eof" else {**frame, "seq":2 if fault == "excess_credit" else 0}
        with pytest.raises(ValueError, match="EOF|uncredited"):
            relay.receive(bad)
        assert get_frame(frames, "close")["id"] == connection and not relay.connections
    finally:
        relay.close()
        client.close()


def delayed_loopback(window, *, frame_count=32, delay=.012):
    """A fixed one-way delivery delay on ordered channels, without per-frame serialization of the delay."""
    with ExitStack() as stack:
        source, source_peer = socket.socketpair()
        dest, dest_peer = socket.socketpair()
        for conn in (source, source_peer, dest, dest_peer):
            stack.callback(conn.close)
            conn.settimeout(5)
        connection = ident()
        queues = (queue.Queue(), queue.Queue())
        events = ([], [])
        stop = threading.Event()
        errors = []

        def post(index, frame):
            events[index].append((frame["type"], frame.get("seq")))
            queues[index].put((time.monotonic() + delay, frame))

        a = WindowedRelay(lambda f: post(0, f), window_frames=window)
        b = WindowedRelay(lambda f: post(1, f), window_frames=window)
        stack.callback(a.close)
        stack.callback(b.close)
        a.attach(connection, source_peer, on_registered=lambda: events[0].append(("open", None)))
        b.attach(connection, dest_peer)

        def pump(index, receiver):
            try:
                while message := queues[index].get():
                    when, frame = message
                    if stop.wait(max(0, when - time.monotonic())):
                        return
                    receiver.receive(frame)
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=pump, args=(i, target), daemon=True) for i,target in enumerate((b,a))]
        for thread in threads:
            thread.start()
        payload = bytes(range(256)) * (frame_count * FRAME_BYTES // 256)
        started = time.monotonic()
        writer = threading.Thread(target=lambda: (source.sendall(payload), source.shutdown(socket.SHUT_WR)), daemon=True)
        writer.start()
        try:
            with dest.makefile("rb") as reader:
                received = reader.read(len(payload) + 1)
            elapsed = time.monotonic() - started
            assert received == payload and not errors
            data = [seq for kind,seq in events[0] if kind == "data"]
            acks = [seq for kind,seq in events[1] if kind == "ack"]
            assert data == acks == list(range(len(data))) and events[0][0][0] == "open" and events[0][-1][0] == "eof"
            return elapsed, len(data)
        finally:
            stop.set()
            for channel in queues:
                channel.put(None)
            for thread in [writer, *threads]:
                thread.join(5)


def test_delayed_lane_pipelines_frames_without_changing_bytes_or_ack_order():
    single, singles = delayed_loopback(1)
    pipelined, multiple = delayed_loopback(8)
    assert singles >= 32 and multiple >= 32
    assert pipelined < single * .65
