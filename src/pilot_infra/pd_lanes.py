"""Classify reviewed relay ports onto separate experimental SSH channels.

This policy does not authenticate peers or discover and authorize dynamic
engine ports; those remain responsibilities of the future executor.
"""

from dataclasses import dataclass


@dataclass(frozen=True, init=False)
class RelayLanePolicy:
    control_ports: frozenset[int]
    data_ports: frozenset[int]

    def __init__(self, *, control_ports, data_ports):
        control, data = self._ports(control_ports), self._ports(data_ports)
        if not control or not data or control & data:
            raise ValueError("Relay lanes require nonempty disjoint port sets")
        object.__setattr__(self, "control_ports", control)
        object.__setattr__(self, "data_ports", data)

    @staticmethod
    def _ports(values):
        if not isinstance(values, (list, tuple, set, frozenset)) or len(values) > 256:
            raise ValueError("Invalid relay port set")
        if any(type(port) is not int or not 1024 <= port <= 65535 for port in values):
            raise ValueError("Invalid relay port")
        result = frozenset(values)
        if len(result) != len(values):
            raise ValueError("Duplicate relay port")
        return result

    def lane_for(self, port):
        if type(port) is not int:
            raise ValueError("Invalid relay port")
        if port in self.control_ports:
            return "control"
        if port in self.data_ports:
            return "data"
        raise ValueError("Relay port was not reviewed")

    def filter_observed(self, lane, ports):
        if lane not in {"control", "data"}:
            raise ValueError("Invalid relay lane")
        observed = self._ports(ports)
        allowed = self.control_ports if lane == "control" else self.data_ports
        return sorted(observed & allowed)
