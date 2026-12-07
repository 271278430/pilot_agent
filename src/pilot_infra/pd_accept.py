"""Bounded socket admission for an experimental isolated PD relay.

The caller still owns peer authentication, endpoint authorization and the
relay's lifetime. This helper does not make a listener safe to expose.
"""

import socket


class RelayCapacityError(ValueError):
    """A temporary connection limit rejected the newly accepted socket."""


def accept_connections(listener, on_connection, stop, on_failure, *, poll_interval=0.25):
    """Reject overload without abandoning the listener; close on fatal errors.

    ``on_connection`` takes ownership only when it returns successfully. It
    must undo any partial registration before raising. ``stop`` is shared by
    the relay owner, which is responsible for closing existing connections.
    """
    if (not isinstance(listener, socket.socket) or not callable(on_connection)
            or not callable(on_failure) or not hasattr(stop, "is_set")
            or not hasattr(stop, "set") or type(poll_interval) not in (int, float)
            or not 0 < poll_interval <= 2):
        raise ValueError("Invalid relay listener")
    listener.settimeout(poll_interval)
    try:
        while not stop.is_set():
            try:
                conn, _ = listener.accept()
            except (TimeoutError, ConnectionAbortedError, InterruptedError):
                continue
            except OSError as exc:
                if not stop.is_set():
                    stop.set()
                    on_failure(exc)
                return
            try:
                on_connection(conn)
            except RelayCapacityError:
                conn.close()
            except Exception as exc:
                conn.close()
                stop.set()
                on_failure(exc)
                return
    finally:
        listener.close()
