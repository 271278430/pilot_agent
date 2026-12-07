import copy
import hashlib
import time
from pathlib import Path

import pytest

from pilot_infra import pd_model_rank_residency as rules
from pilot_infra import pd_model_transport_ports as observed
from tests.test_pd_model_transport_ports import evidence


def sample():
    pair = {r: evidence(r) for r in observed.ROLES}
    markers, rows, bindings = ({r: v[i] for r, v in pair.items()} for i in range(3))
    clocks = {}
    for role in observed.ROLES:
        binding = bindings[role]
        binding[rules.POLICY] = rules.source_sha256()
        binding["probe_sha256"] = observed._sha(
            Path(observed.__file__).read_text(encoding="utf-8").encode()
        )
        # Rank 0 is on physical 5 and rank 1 on physical 2; they are both visible.
        for marker, row in zip(markers[role], rows[role], strict=True):
            primary = binding["gpu_ids"][marker["rank"]]
            marker.update(probe_sha256=binding["probe_sha256"], at=18)
            row.update(
                binding=copy.deepcopy(binding),
                at=31,
                physical_gpu_ids=[2, 5],
                gpu_memory_mib={"2": 56, "5": 56},
                visible_gpu_ids=[5, 2],
                cuda_visible_devices="5,2",
                musa_visible_devices=None,
            )
            row["gpu_memory_mib"][str(primary)] = 60574
            row["gpu_memory_mib_after"] = dict(row["gpu_memory_mib"])
        clocks[role] = {
            **{k: binding[k] for k in ("role", "run_id", "boot_id", "node_identity")},
            "node_time": 31.6,
            "owner_sent": 29.0,
            "owner_received": 29.9,
            "observation_sent": 29.0,
            "observation_received": 29.9,
            "owner_elapsed": 0.9,
            "observation_elapsed": 0.9,
        }
    return markers, rows, bindings, clocks


def test_noncontiguous_authorized_devices_and_offset_with_raw_measurements_preserved():
    m, rows, bs, cs = sample()
    snap = copy.deepcopy((m, rows, bs, cs))
    result = rules.verify_evidence(m, rows, bs, cs, now=30.0)
    assert (m, rows, bs, cs) == snap
    for role in observed.ROLES:
        report = result[role]
        rank = report["ranks"][0]
        assert rank["physical_gpu"] == 5 and rank["gpu_memory_mib"] == {"2": 56, "5": 60574}
        assert rank["physical_gpu_ids"] == [2, 5] and rank["visible_gpu_ids"] == [5, 2]
        assert rank["musa_visible_devices"] is None and rank["cuda_visible_devices"] == "5,2"
        assert (
            rank["observed_at"] == 31
            and 29.0
            <= rank["observed_owner_interval"][0]
            < rank["observed_owner_interval"][1]
            <= 29.9
        )
        assert report["clock"]["raw"] == cs[role] and report["clock"][
            "node_minus_owner_seconds"
        ] == pytest.approx([1.7, 2.6])
        assert len(report["evidence_sha256"]) == 64
    assert result["prefill"]["evidence_sha256"] != result["decode"]["evidence_sha256"]


@pytest.mark.parametrize(
    "fault",
    [
        "duplicate_primary",
        "comparable",
        "medium_context",
        "low_primary",
        "wrong_rank",
        "unapproved",
        "missing_memory",
        "missing_device",
        "bool_size",
        "bad_ordinal",
        "unknown_ordinal",
        "visible_mismatch",
        "no_visibility",
        "split_visible",
        "duplicate_ordinals",
        "duplicate_physical",
        "bad_memory_key",
        "zero_memory",
        "secondary_wins",
    ],
)
def test_rank_claim_cannot_override_complete_memory_and_visibility(fault):
    m, rows, bs, cs = sample()
    row = rows["prefill"][0]
    if fault == "duplicate_primary":
        rows["prefill"][1]["gpu_memory_mib"] = {"5": 60574, "2": 56}
    elif fault == "comparable":
        row["gpu_memory_mib"]["2"] = 59000
    elif fault == "medium_context":
        row["gpu_memory_mib"]["2"] = 1024
    elif fault == "low_primary":
        row["gpu_memory_mib"]["5"] = 800
    elif fault == "wrong_rank":
        m["prefill"][0]["local_gpu"] = 1
    elif fault == "unapproved":
        row["physical_gpu_ids"].append(7)
        row["gpu_memory_mib"]["7"] = 1
    elif fault == "missing_memory":
        del row["gpu_memory_mib"]["2"]
    elif fault == "missing_device":
        row["physical_gpu_ids"] = [5]
    elif fault == "bool_size":
        row["gpu_memory_mib"]["2"] = True
    elif fault == "bad_ordinal":
        row["cuda_visible_devices"] = "5,-1"
    elif fault == "unknown_ordinal":
        row["visible_gpu_ids"] = [5, 7]
        row["cuda_visible_devices"] = "5,7"
    elif fault == "visible_mismatch":
        row["visible_gpu_ids"] = [2, 5]
    elif fault == "no_visibility":
        row["cuda_visible_devices"] = None
    elif fault == "split_visible":
        row["musa_visible_devices"] = "2,5"
    elif fault == "duplicate_ordinals":
        row["cuda_visible_devices"] = "5,5"
    elif fault == "duplicate_physical":
        row["physical_gpu_ids"] = [5, 5]
    elif fault == "bad_memory_key":
        row["gpu_memory_mib"]["02"] = row["gpu_memory_mib"].pop("2")
    elif fault == "zero_memory":
        row["gpu_memory_mib"]["2"] = 0
    else:
        row["gpu_memory_mib"]["2"] = 60575
    with pytest.raises(ValueError):
        rules.verify_evidence(m, rows, bs, cs, now=30.0)


@pytest.mark.parametrize(
    "fault",
    [
        "unknown_role",
        "wrong_node",
        "wrong_boot",
        "wrong_run",
        "future",
        "stale",
        "no_overlap",
        "large_offset",
        "reversed",
        "clock_jump",
        "slow_sync",
        "future_marker",
        "before_lease",
        "future_owner",
        "missing_monotonic",
        "infinite",
        "bool_sample",
        "changed_policy",
        "changed_probe",
        "wrong_fd",
        "no_native",
        "stale_pid",
    ],
)
def test_clock_and_model_evidence_fail_closed_when_incomplete(fault):
    m, rows, bs, cs = sample()
    c = cs["decode"]
    if fault == "unknown_role":
        c["role"] = "prefill"
    elif fault == "wrong_node":
        c["node_identity"] = bs["prefill"]["node_identity"]
    elif fault == "wrong_boot":
        c["boot_id"] = bs["prefill"]["boot_id"]
    elif fault == "wrong_run":
        c["run_id"] = "0" * 32
    elif fault == "future":
        rows["decode"][0]["at"] += 10
    elif fault == "stale":
        rows["decode"][0]["at"] = 22
    elif fault == "no_overlap":
        c.update(observation_sent=21, observation_received=21.9)
    elif fault == "large_offset":
        c["node_time"] = 100
    elif fault == "reversed":
        c["owner_received"] = 28
    elif fault == "clock_jump":
        c["owner_elapsed"] = 3
    elif fault == "slow_sync":
        c.update(owner_sent=11, owner_elapsed=18.9)
    elif fault == "future_marker":
        m["decode"][1]["at"] = 36
    elif fault == "before_lease":
        m["decode"][1]["at"] = 10
    elif fault == "future_owner":
        c["owner_received"] = 30.6
    elif fault == "missing_monotonic":
        del c["observation_elapsed"]
    elif fault == "infinite":
        c["owner_sent"] = float("nan")
    elif fault == "bool_sample":
        c["node_time"] = True
    elif fault == "changed_policy":
        bs["decode"][rules.POLICY] = "0" * 64
    elif fault == "changed_probe":
        bs["decode"]["probe_sha256"] = "0" * 64
    elif fault == "wrong_fd":
        rows["decode"][0]["listeners"][0]["inode"] += 5
    elif fault == "no_native":
        rows["decode"][0]["native_lines"] = []
    else:
        rows["decode"][0]["start_ticks"] += 1
    with pytest.raises(ValueError):
        rules.verify_evidence(m, rows, bs, cs, now=30.0)


def test_raw_matrix_changes_are_detectable_and_single_gpu_legacy_stays_explicit():
    m, rows, bs, cs = sample()
    original = rules.verify_evidence(m, rows, bs, cs, now=30.0)
    rows["prefill"][0]["gpu_memory_mib"]["2"] = 57
    updated = rules.verify_evidence(m, rows, bs, cs, now=30.0)
    assert original["prefill"]["evidence_sha256"] != updated["prefill"]["evidence_sha256"]
    rows["prefill"][0]["gpu_memory_mib_after"]["2"] = 20000
    with pytest.raises(ValueError, match="dominant"):
        rules.verify_evidence(m, rows, bs, cs, now=30.0)
    claims, records, binding = evidence()
    assert observed.verify_role_ports(claims, records, binding, now=20)["data_ports"] == [
        4401,
        4403,
    ]
    records[0]["physical_gpu_ids"] = [5, 2]
    with pytest.raises(ValueError):
        observed.verify_role_ports(claims, records, binding, now=20)


@pytest.mark.parametrize("fault", [None, "missing_clocks", "mixed_policy", "missing_second_matrix"])
def test_frozen_model_entry_records_full_matrices_after_two_real_role_ack_types(fault):
    from pilot_infra.pd_model_peer_admission import activate_model_peers

    m, rows, bs, clocks = sample()
    offset = int(time.time()) - 30
    for role, b in bs.items():
        b["issued_at"] += offset
        b["deadline"] += offset
        for marker, row in zip(m[role], rows[role], strict=True):
            marker["at"] += offset
            row["at"] += offset
            row["binding"] = copy.deepcopy(b)
        for key in (
            "node_time",
            "owner_sent",
            "owner_received",
            "observation_sent",
            "observation_received",
        ):
            clocks[role][key] += offset
    if fault == "mixed_policy":
        del bs["decode"][rules.POLICY]
    data = {"markers": m, "observations": rows, "bindings": bs, "clocks": clocks}
    if fault == "missing_clocks":
        del data["clocks"]
    if fault == "missing_second_matrix":
        del rows["prefill"][1]["gpu_memory_mib_after"]
    expected = {
        r: {k: v for k, v in b.items() if k not in ("started_at", "container_init_pid")}
        for r, b in bs.items()
    }
    calls = []

    class Channel:
        def review_peer_path(self, challenge, role_digests):
            calls.append(("review", challenge))
            assert len(set(role_digests.values())) == 2
            return "b" * 64

        def send(self, node, frame):
            calls.append((node, frame["type"]))
            assert "gpu_memory_mib_after" in frame["ranks"][node][0]

        def wait_for(self, events, timeout):
            assert 0 < timeout <= 30
            return {
                (r, n): {
                    "run_id": bs[r]["run_id"],
                    "recipe_sha256": bs[r]["recipe_sha256"],
                    "review_sha256": "b" * 64,
                }
                for r, n in events
            }

    args = (
        Channel(),
        {r: r for r in observed.ROLES},
        expected,
        lambda _: data,
        "a" * 32,
        bs["prefill"]["deadline"],
    )
    if fault:
        with pytest.raises(ValueError):
            activate_model_peers(*args)
        assert not calls
    else:
        scope = activate_model_peers(*args)
        assert len(calls) == 3 and set(scope["rank_residency"]) == set(observed.ROLES)
        assert scope["rank_residency"]["decode"]["clock"]["raw"] == clocks["decode"]


def test_residency_opt_in_is_frozen_and_old_recipes_keep_their_digest():
    from pilot_infra import pd_peer_data
    from pilot_infra.pd_container import ContainerRecipe
    from pilot_infra.pd_rehearsal import freeze_container_recipe
    from pilot_infra.store import digest
    from tests.test_distributed_planning import plan

    raw = plan()
    raw.update(pd_transport="ssh_tcp", served_model_name="alias", context_length=1024)
    raw["nodes"][0].update(
        rdma_device=None, ports={"api": 31001, "bootstrap": 32002, "router": 33001}
    )
    raw["nodes"][1].update(rdma_device=None, ports={"api": 31001})
    task = {"id": "1" * 32, "plan": raw, "plan_digest": digest(raw)}
    basic = dict(
        run_id="2" * 32,
        probe_id="3" * 32,
        deadline=int(time.time()) + 30,
        memory_fraction=0.72,
        attention_backend="fa3",
        chunked_prefill_size=-1,
        disable_cuda_graph=True,
        trust_remote_code=True,
        mini_lb=True,
        request_timeout=20,
        startup_timeout=15,
    )

    def hash_src(module):
        return hashlib.sha256(
            Path(module.__file__).read_text(encoding="utf-8").encode()
        ).hexdigest()

    legacy = freeze_container_recipe(task, "prefill", **basic)
    assert rules.POLICY not in legacy["frozen"]
    assert ContainerRecipe(**legacy["frozen"]).sha256 == legacy["sha256"]
    settings = {
        "transfer_native_sha256": "c" * 64,
        "model_port_source_sha256": observed.INSTRUMENTED_SHA256,
        "model_port_probe_sha256": hash_src(observed),
        "data_path": "peer_ssh_stdio",
        "data_path_source_sha256": hash_src(pd_peer_data),
    }
    current = freeze_container_recipe(
        task, "prefill", **basic, **settings, model_rank_evidence_sha256=rules.source_sha256()
    )
    assert current["frozen"][rules.POLICY] == rules.source_sha256()
    assert (
        current["sha256"] != freeze_container_recipe(task, "prefill", **basic, **settings)["sha256"]
    )
    for change in (
        {"data_path": None},
        {"model_port_probe_sha256": None},
        {rules.POLICY: "1" * 64},
    ):
        with pytest.raises(ValueError):
            freeze_container_recipe(
                task,
                "prefill",
                **basic,
                **{**settings, rules.POLICY: rules.source_sha256(), **change},
            )
