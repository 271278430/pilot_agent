"""Real sockets exercise listener overload and recovery without remote hosts."""

import queue
import socket
import threading

from pilot_infra.pd_accept import RelayCapacityError, accept_connections


def listener():
    server = socket.socket()
    server.bind(("127.0.0.1", 0))
    server.listen(8)
    return server


def test_capacity_rejection_does_not_disable_listener():
    server = listener()
    address = server.getsockname()
    stop, accepted, failures = threading.Event(), queue.Queue(), queue.Queue()
    registered, lock = [], threading.Lock()

    def admit(conn):
        with lock:
            if len(registered) == 2:
                raise RelayCapacityError("full")
            registered.append(conn)
        accepted.put(conn)

    worker = threading.Thread(target=accept_connections,
                              args=(server, admit, stop, failures.put), daemon=True)
    worker.start()
    clients = []
    try:
        for _ in range(2):
            clients.append(socket.create_connection(address, timeout=2))
            accepted.get(timeout=2)
        overloaded = socket.create_connection(address, timeout=2)
        clients.append(overloaded)
        overloaded.settimeout(2)
        try:
            assert overloaded.recv(1) == b""
        except ConnectionResetError:
            pass
        with lock:
            registered.pop(0).close()
        clients.append(socket.create_connection(address, timeout=2))
        accepted.get(timeout=2)
        assert not stop.is_set() and failures.empty()
    finally:
        stop.set()
        worker.join(timeout=2)
        for conn in registered + clients:
            conn.close()
    assert not worker.is_alive() and server.fileno() == -1


def test_unexpected_admission_error_stops_and_closes_listener():
    server = listener()
    address = server.getsockname()
    stop, failures = threading.Event(), queue.Queue()

    def fail(_conn):
        raise RuntimeError("unexpected registration error")

    worker = threading.Thread(target=accept_connections,
                              args=(server, fail, stop, failures.put), daemon=True)
    worker.start()
    client = socket.create_connection(address, timeout=2)
    try:
        assert isinstance(failures.get(timeout=2), RuntimeError)
        worker.join(timeout=2)
        assert stop.is_set() and not worker.is_alive() and server.fileno() == -1
        client.settimeout(2)
        try:
            assert client.recv(1) == b""
        except ConnectionResetError:
            pass
    finally:
        stop.set()
        client.close()
        worker.join(timeout=2)
