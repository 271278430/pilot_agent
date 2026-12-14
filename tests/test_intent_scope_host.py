"""Verify scoped replies and provider traffic through the native conversation loop."""

import json
import os
import socket
import subprocess
import threading
import time
import uuid
from pathlib import Path

import httpx
import pytest

from pilot_host.cli import composition, prepare_profile
from pilot_infra.presets import ROLE_PROMPTS
from repopilot.harness import dsh_executable
from repopilot.mock_model import ScriptedModel
from tests.test_multimodal_host import png
from tests.test_pilot_infra import setup


@pytest.mark.pilot_scenario("resource_selection", workflow="agent_scope")
def test_native_scope_replies_locally_and_keeps_business_followups(tmp_path):
    project = Path(__file__).resolve().parents[1]
    service = setup(tmp_path)
    home = tmp_path / ".local/harness-web"
    home.mkdir(parents=True)
    inbox = tmp_path / "runs/harness-inbox"
    inbox.mkdir(parents=True)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    main_calls, classification_calls = [], []
    comparison = "Explain the difference between prefill and decode in an inference deployment."
    options = "Would you like a short explanation or a table? A for text, B for table."
    response = ""
    provider_entered = threading.Event()
    release_provider = threading.Event()
    interrupted_classification = threading.Event()
    finish_classification = threading.Event()
    cancel_question = "Why does inference throughput degrade at higher concurrency?"
    hold_next = False

    def respond(body):
        nonlocal hold_next
        if "PILOT_BUSINESS_INTENT_CLASSIFIER" in json.dumps(body.get("messages", [])):
            content = body["messages"][-1]["content"]
            raw = content if isinstance(content, str) else next(p["text"] for p in content if p["type"] == "text")
            classification = json.loads(raw)
            request = classification["request"]
            classification_calls.append(body)
            if request == cancel_question:
                interrupted_classification.set()
                if not finish_classification.wait(20):
                    raise TimeoutError("The pending steering message was not inspected")
            if request == "GPU推理部署看不懂":
                return "invalid classification"
            if request == "Prepare the deployment":
                return json.dumps({"relevance": "unclear", "intent": "clarify", "confidence": 0.99,
                                   "reason": "missing resources", "evidence_quote": request, "missing_fields": ["node", "model"]})
            if request == "B":
                assert "short explanation or a table" in classification.get("previous_assistant_reply", "")
            return json.dumps({"relevance": "related", "intent": "domain_question", "confidence": 0.99,
                               "reason": "inference deployment question",
                               "evidence_quote": request, "missing_fields": []})
        main_calls.append(body)
        if hold_next:
            hold_next = False
            provider_entered.set()
            if not release_provider.wait(20):
                raise TimeoutError("Queued prompts did not reach the test Host")
        return response

    with ScriptedModel([], responder=respond) as model:
        patch = composition(project, {"REPOPILOT_MODEL": "scripted-vision", "REPOPILOT_BASE_URL": model.url,
                                      "PILOT_CLIENT_URL": f"http://127.0.0.1:{port}"}, settings_root=tmp_path)
        for row in patch[-1]["insert"]:
            if "root" in row.get("config", {}):
                row["config"]["root"] = str(tmp_path)
        for row in patch:
            if row.get("id") == "working-directory":
                row["config"]["defaultDirectory"] = str(inbox)
            if row.get("id") == "llm-pi-ai":
                row["config"]["providers"]["apps"]["models"][0]["input"] = ["text", "image"]
        path = home / "patch.json"
        path.write_text(json.dumps(patch), encoding="utf-8")
        prepare_profile(home, path)
        command = [dsh_executable(), "--profile", "web", "--no-open", "--port", str(port)]
        if os.name == "nt":
            command = ["cmd.exe", "/c", *command]
        def launch():
            with (home / "host.log").open("ab") as log:
                return subprocess.Popen(command, cwd=inbox, stdout=log, stderr=log,
                                        env={**os.environ, "DSH_HOME": str(home), "REPOPILOT_API_KEY": "fixture-only",
                                             "TMPDIR": str(tmp_path), "TMP": str(tmp_path), "TEMP": str(tmp_path)})

        def ready(client):
            for _ in range(200):
                assert process.poll() is None
                if (home / "entry.json").is_file():
                    try:
                        if client.get(json.loads((home / "entry.json").read_text())["url"]).status_code == 200:
                            return
                    except httpx.TransportError:
                        pass
                time.sleep(0.2)
            raise AssertionError("Native scope Host startup timeout")

        def stop():
            if process.poll() is None:
                if os.name == "nt":
                    subprocess.run(["taskkill", "/PID", str(process.pid), "/T", "/F"], capture_output=True, check=False)
                else:
                    process.terminate()
                process.wait(timeout=20)

        process = launch()
        try:
            with httpx.Client(follow_redirects=True, timeout=30, trust_env=False) as client:
                ready(client)

                def rpc(method, args):
                    response = client.post(f"http://127.0.0.1:{port}/api/{method}", json={
                        "type": "client-request", "rpcId": uuid.uuid4().hex, "method": method, "payload": {"args": args}})
                    response.raise_for_status()
                    result = response.json()["result"]
                    assert result["ok"], result
                    return result["value"]

                sid = rpc("session/create", {"request": {"cwd": str(inbox), "agentPreset": "infra-lead"}})["sessionId"]

                def events():
                    return rpc("session/events", {"request": {"address": {"kind": "session", "sessionId": sid},
                                                                "maxMessages": 1000}})["records"]

                def submit(text, attachments=(), mode="queue", request_id=None):
                    content = ([{"type": "text", "text": text}] if text else []) + list(attachments)
                    rpc("session/prompt", {"request": {"sessionId": sid, "requestId": request_id or uuid.uuid4().hex, "mode": mode,
                                                      "content": content}})

                def completed(start, count=1):
                    deadline = time.monotonic() + 80
                    while time.monotonic() < deadline:
                        rpc("session/wait", {"request": {"sessionId": sid, "timeoutMs": 5000}})
                        records = events()[start:]
                        ends = [r["event"] for r in records if r["event"]["type"] == "turn/end"]
                        if len(ends) >= count:
                            assert len(ends) == count and all(e["data"]["reason"]["kind"] == "completed" for e in ends)
                            return records
                    raise AssertionError("Scope turns did not settle")

                def turn(text, attachments=()):
                    start = len(events())
                    submit(text, attachments)
                    records = completed(start)
                    messages = [r["event"]["data"]["message"] for r in records if r["event"]["type"] == "assistant/message"]
                    assert messages, text
                    assert not any(r["event"]["type"] == "tool/call" for r in records)
                    return messages[-1]

                def answer(message):
                    return ''.join(b['text'] for b in message['content'] if b['type'] == 'text')

                image = {"type": "image", "mediaType": "image/png", "data": png(), "name": "物理作业.png"}
                physics = "能告诉我一些物理知识吗"
                image_prompt = "请讲解这张图里的物理题"
                story = "Tell me a bedtime story."
                for text, attachments in [(physics, []), ("继续", []), (image_prompt, [image]), (story, [])]:
                    before = len(model.requests), len(main_calls), len(classification_calls)
                    message = turn(text, attachments)
                    notice = answer(message)
                    assert ('inference' if text == story else '推理') in notice and len(notice) < 320, (text, notice)
                    assert "usage" not in message
                    assert (len(model.requests), len(main_calls), len(classification_calls)) == before, text

                before = len(model.requests)
                greeting = turn("你好")
                assert "我是 Pilot" in answer(greeting) and "usage" not in greeting
                assert len(model.requests) == before
                meter_directory = tmp_path / 'runs/harness-policy' / sid
                assert not meter_directory.exists(), 'Local replies opened the provider budget'

                response = "Pilot主控负责理解目标，Infra专家分析环境，Repo专家处理受控源码修复。"
                assert answer(turn("Pilot有哪些角色？")) == response
                assert len(main_calls) == 1 and len(classification_calls) == 0
                assert (meter_directory / 'meter.json').is_file(), 'Business model usage was not metered'
                assert 'one short sentence per requested role' in json.dumps(main_calls[0]['messages'])
                assert ROLE_PROMPTS["infra-lead"] not in json.dumps(main_calls[0]["messages"])
                for text, expected in [("GPU推理部署看不懂", "意图识别暂时未完成"),
                                       ("Prepare the deployment", "Please specify the target node, the model.")]:
                    before = len(classification_calls)
                    message = turn(text)
                    assert expected in answer(message) and "usage" not in message
                    assert len(classification_calls) == before + 1 and len(main_calls) == 1

                response = options
                assert answer(turn(comparison)) == options
                response = "Prefill processes the prompt; decode generates each subsequent token."
                assert answer(turn("B")) == response
                assert comparison in json.dumps(main_calls[-1]['messages'])
                assert options in json.dumps(main_calls[-1]['messages'])
                assert len(main_calls) == 3
                for question in (
                    "请只读查看演示模型的8段和16段两轮热态计时。各自状态传输占TTFT多少、覆盖几条请求、是否已正式验收？只用两句话回答。",
                    "只读查询已归档的双机 PD 任务 " + "a" * 32 + "。请调用 pilot_infra_distributed_inspect；告诉我最近一次成功试跑的运行编号和 HTTP 状态。",
                ):
                    before = len(classification_calls), len(main_calls)
                    response = "Report query received by the selected model."
                    assert answer(turn(question)) == response
                    assert (len(classification_calls), len(main_calls)) == (before[0], before[1] + 1)
                    assert ROLE_PROMPTS["infra-lead"] not in json.dumps(main_calls[-1]["messages"])

                # Queue separate turns while a real native Agent is busy. The
                # original audit trail keeps each input and its local reply.
                private = ["Explain the phases of the moon for my astronomy worksheet.",
                           "Describe the bedtime story in my picture."]
                anchor = "Prefill uses 2 GPUs, decode uses 1 GPU, how many GPUs in total?"
                followup = "Prefill uses 4 GPUs, decode uses 3 GPUs, how many GPUs in total?"
                second_business = "Prefill uses 6 GPUs, decode uses 2 GPUs, how many GPUs in total?"
                snapshots = []
                for mode, batch in [('queue', [*private, followup]), ('steer', [*private, followup]),
                                    ('steer', [followup, *private]), ('steer', private),
                                    ('steer', [followup, second_business])]:
                    start = len(events())
                    counts = len(classification_calls), len(main_calls)
                    provider_entered.clear()
                    release_provider.clear()
                    hold_next = True
                    submit(anchor)
                    try:
                        assert provider_entered.wait(20)
                        for text in batch:
                            submit(text, [image] if text == private[1] else [], mode)
                    finally:
                        release_provider.set()
                    expected_turns = 1 + len(batch) if mode == 'queue' else 1
                    queued = [r['event'] for r in completed(start, expected_turns)]
                    humans = [e['data'] for e in queued if e['type'] == 'user/message' and e['data']['source']['kind'] == 'user']
                    assert [m['content'][0]['text'] for m in humans] == [anchor, *batch]
                    if private[1] in batch:
                        assert any(b['type'] == 'image' for b in humans[1 + batch.index(private[1])]['content'])
                    replies = [e['data']['message'] for e in queued if e['type'] == 'assistant/message']
                    groups = []
                    for text in batch:
                        is_local = text in private
                        if mode == 'queue' or not groups or groups[-1] != is_local:
                            groups.append(is_local)
                    assert len(replies) == 1 + len(groups)
                    for index, is_local in enumerate(groups, start=1):
                        if is_local:
                            assert 'inference deployment' in answer(replies[index]) and 'usage' not in replies[index]
                        else:
                            assert answer(replies[index]) == response
                    assert (len(classification_calls), len(main_calls)) == (counts[0], counts[1] + 1 + groups.count(False))
                    if followup in batch:
                        assert all(text in json.dumps(main_calls[-1]['messages'], ensure_ascii=False) for text in (anchor, followup))
                    if second_business in batch:
                        assert second_business in json.dumps(main_calls[-1]['messages'], ensure_ascii=False)
                    snapshots.extend(queued)

                # Cancel with a deferred human input still in the native queue.
                # Retries retain its identity, and the owner can edit it before
                # the next wake without reviving the previous text or image.
                start = len(events())
                retry_id = uuid.uuid4().hex
                provider_entered.clear()
                release_provider.clear()
                hold_next = True
                submit(anchor)
                try:
                    assert provider_entered.wait(20)
                    submit(cancel_question, mode='steer')
                    submit(private[1], [image], 'steer', retry_id)
                    release_provider.set()
                    assert interrupted_classification.wait(20)
                    def pending_occurrences():
                        return [m for r in events()[start:] if r['event']['type'] == 'agent/inbox/spliced'
                                for m in r['event']['data']['inserted'] if m['source'].get('rpcId') == retry_id]
                    before = pending_occurrences()
                    assert len(before) == 2 and before[0] == before[1]
                    submit(private[1], [image], 'steer', retry_id)
                    assert pending_occurrences() == before
                    assert rpc('session/cancel', {'request': {'sessionId': sid}})['accepted']
                finally:
                    release_provider.set()
                    finish_classification.set()
                assert rpc('session/wait', {'request': {'sessionId': sid, 'timeoutMs': 15000}})['reason'] == 'idle'
                assert any(r['event']['type'] == 'turn/end' and r['event']['data']['reason']['kind'] == 'aborted'
                           for r in events()[start:])
                edited = "What is the age of the moon?"
                assert rpc('session/updateQueue', {'request': {'sessionId': sid, 'itemId': before[0]['id'],
                           'action': {'kind': 'edit', 'content': [{'type': 'text', 'text': edited}]}}})['accepted']
                wake = len(events())
                submit(followup)
                resumed = [r['event'] for r in completed(wake)]
                after_edit = [e['data'] for e in resumed if e['type'] == 'user/message' and
                              e['data']['source'].get('rpcId') == retry_id]
                assert len(after_edit) == 1 and after_edit[0]['id'] == before[0]['id']
                assert after_edit[0]['content'] == [{'type': 'text', 'text': edited}]
                snapshots.extend(r['event'] for r in events()[start:])

                stop()
                process = launch()
                ready(client)
                restored = {r['event']['seq']: r['event'] for r in events()}
                assert snapshots == [restored[e['seq']] for e in snapshots]
                assert answer(turn(followup)) == response
                for body in model.requests:
                    serialized = json.dumps(body['messages'], ensure_ascii=False)
                    assert all(text not in serialized for text in [physics, image_prompt, story, *private, edited]), 'Off-topic history reached a provider'
                    assert image['data'] not in serialized, 'Off-topic image reached a provider on a later business turn'
                assert not service.store.list()
        finally:
            stop()
