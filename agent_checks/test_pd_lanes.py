"""Control and data channels may only expose reviewed, distinct ports."""

from dataclasses import FrozenInstanceError

import pytest

from pilot_infra.pd_lanes import RelayLanePolicy


def test_observed_ports_are_filtered_by_the_reviewed_lane():
    policy = RelayLanePolicy(control_ports=[32002], data_ports=[32001, 33001])
    assert policy.filter_observed("control", [32001, 32002, 44444]) == [32002]
    assert policy.filter_observed("data", [32001, 32002, 44444]) == [32001]
    assert policy.lane_for(32002) == "control"
    assert policy.lane_for(33001) == "data"
    with pytest.raises(ValueError, match="not reviewed"):
        policy.lane_for(44444)
    with pytest.raises(FrozenInstanceError):
        policy.control_ports = frozenset([44444])


@pytest.mark.parametrize("control,data", [([32002], [32002]), ([], [32001]),
                                          ([True], [32001]), ([80], [32001]),
                                          ([32002, 32002], [32001])])
def test_lane_policy_rejects_ambiguous_or_invalid_scopes(control, data):
    with pytest.raises(ValueError):
        RelayLanePolicy(control_ports=control, data_ports=data)
