"""Original SGLang 0.5.17 sources used by the two-group Mooncake replay."""

ATTENTION_DP_WHEEL = "14f5aed92a0243e0bf5b1e0cc2617295bc21f56687feb2c01a7a8eb768160340"

ENGINE = "srt/distributed/device_communicators/mooncake_transfer_engine.py"
ORIGINAL_ENGINE = "14b672668a09728ad09afbe826780657db40641d06a0e0c645c8a70fd5be3054"
CANDIDATE_ENGINE = "39e7adae20a858a13197e8fc2be15cd2833bb91a611ec5b34fe34426dee3f62c"

_COMMON = {
    ENGINE: ORIGINAL_ENGINE,
    "srt/disaggregation/base/conn.py": "c3d84c421281ed0c5c4da6309a1efaafc5f66a802ce8a778c63c01903cfeec0b",
    "srt/disaggregation/common/conn.py": "ba33d63c6920f87b55cf57f9224bb7d08af67e1476bd70b8e1a70067f33a29d7",
    "srt/disaggregation/common/staging_handler.py": "4a68a7078fbbbce4185e421546b4bb3339f16b92bee632c71206d646f5ddc5e0",
    "srt/disaggregation/common/utils.py": "f88c6df72e470b4d28c96067355c9a6b29a567a7d9d3467927ca149e330aa62d",
    "srt/disaggregation/mooncake/conn.py": "2f606441ecaa1ec9bf28223f924d9c2694099c86b5034425114da01caa83292a",
    "srt/disaggregation/utils.py": "db1b6285e08a6949632d9347f546e1cb290359ca4ad077a1a204af19547caf82",
    "srt/entrypoints/openai/protocol.py": "6e2eb171d146e438c9af7641f44dd3dede4d0fa51f75f7a81d716cc988b91779",
    "srt/entrypoints/openai/serving_base.py": "c36339a71bb3332a9cff40ebcf8b98df1819185e61d27372c7f94a7ba0cea0a5",
    "srt/entrypoints/openai/serving_chat.py": "0eea8dc3911bf3f1a51f8ebf5acaff2823b14325bb67fca32f7dacc174b7488a",
    "srt/layers/dp_attention.py": "ff51e463898af18948351346f5b57f200e807a5a6b6b0d7e653e7fbf11bb52aa",
    "srt/managers/data_parallel_controller.py": "ba6bbee2be27a5cec6d1625a4ae8d131dc5bb19dd6c32d985e378116d085173e",
    "srt/managers/io_struct.py": "e3de0be2cbdf4778ee7529340015c849564eed6c78074315c8e8b866554ace71",
    "srt/managers/schedule_batch.py": "7bdd988f3274bb11b3b5fd699b985ae27c28ff9e2e7f601a6320e182efcf1595",
    "srt/managers/scheduler.py": "1d4a7683e32f0862cf5b03be33e5ec23f9d112e59546d391e28fa222fcd1619b",
    "srt/utils/network.py": "a14fb889f5d5c7404ed3162e01ed1184e1e15f722bf7103447efda22e566aca1",
}
_SCHEDULERS = {
    "prefill": "9fd0c9debefae5f4c675a79ad7b62c1a7fe1dc92aeac6cdda12d527e20189af3",
    "decode": "7d7d715013d5a72c1505f9a3a784f87a48938d8d52db6938102865cbd63e954b",
}


def attention_dp_sources(role):
    if role not in _SCHEDULERS:
        raise ValueError("Unknown attention DP source role")
    return {**_COMMON, f"srt/disaggregation/{role}.py": _SCHEDULERS[role]}


def attention_dp_candidate_sources(role, *, gateway=False):
    pins = attention_dp_sources(role)
    pins[ENGINE] = CANDIDATE_ENGINE
    pins["srt/entrypoints/openai/serving_chat.py"] = "666429ac3e9bb5e93bbe71855adf11c28776cb39facf11095d5f33cb2dde3ac1"
    pins["srt/disaggregation/mooncake/conn.py"], pins[f"srt/disaggregation/{role}.py"] = {
        "prefill": ("53580848204a7c436ac5e57c35373b7fe3043f1531d30de43b5330292c5524ec",
                    "42aecc170351749a78dcfe824aa0d063502b0fcd216623ce9c2c1c723f36eb63"),
        "decode": ("c4e120dbe634cb681389323033ccc36425af540414307d0b7d9f8389f190069a",
                   "b5c44cedbb7c7dcbe337c2a07a3146a0401e90c73819d2a363a63037b0e36d11"),
    }[role]
    if gateway and role == "prefill":
        pins["srt/disaggregation/mooncake/conn.py"] = "1fe0537a237dc4ca10069f7b1988753f8213c663af8b22381202975c347c2eaa"
    return pins
