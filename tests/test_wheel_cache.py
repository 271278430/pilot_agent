"""Owner wheel acquisition verifies the exact release, local content and private receipt."""

import hashlib
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx
import pytest

from pilot_host.asset_cli import main
from pilot_infra import wheel_cache

SELECT = ("Example_Pkg", "1.2.3", "cp310", "cp310", "manylinux_2_35_x86_64")
DATA = b"wheel payload fixture; never installed"
HASH = hashlib.sha256(DATA).hexdigest()
NAME = "example_pkg-1.2.3-cp310-cp310-manylinux_2_35_x86_64.whl"
FILE_URL = "https://files.pythonhosted.org/packages/ab/cd/" + NAME
METADATA = "https://pypi.org/pypi/example-pkg/1.2.3/json"


@pytest.fixture
def registry(monkeypatch):
    row = {"packagetype": "bdist_wheel", "filename": NAME, "yanked": False, "size": len(DATA),
           "url": FILE_URL, "digests": {"sha256": HASH}}
    state = {"release": {"info": {"name": "example-pkg", "version": "1.2.3"}, "urls": [row]},
             "payload": DATA, "calls": [], "status": 200, "row": row}

    def serve(request):
        url = str(request.url)
        state["calls"].append(url)
        if url == METADATA:
            return httpx.Response(200, json=state["release"])
        assert url == FILE_URL
        return httpx.Response(state["status"], content=state["payload"], headers={"Location": "https://example.org/redirect"})

    client = httpx.Client
    monkeypatch.setattr(wheel_cache.httpx, "Client", lambda **kw: client(transport=httpx.MockTransport(serve), **kw))
    return state


def test_cli_verifies_payload_and_serves_second_request_offline(tmp_path, registry, capsys):
    cli = ["--root", str(tmp_path), "fetch-wheel", *SELECT[:2], "--python-tag", SELECT[2], "--abi-tag", SELECT[3],
           "--platform-tag", SELECT[4], "--sha256", HASH]
    main(cli)
    first = json.loads(capsys.readouterr().out)
    assert first["source"] == "pypi" and first["sha256"] == HASH and first["size"] == len(DATA)
    path = Path(first["path"])
    assert path == tmp_path / ".local/resources/wheels/sha256" / HASH / NAME and path.read_bytes() == DATA
    receipt = json.loads(Path(first["receipt_path"]).read_text())
    assert receipt["url"] == FILE_URL and receipt["metadata_url"] == METADATA and receipt["verified_at"]
    assert registry["calls"] == [METADATA, FILE_URL]
    registry["calls"].clear()
    main(cli)
    assert json.loads(capsys.readouterr().out)["source"] == "verified_cache" and not registry["calls"]
    path.write_bytes(b"!" * len(DATA))
    main(cli)
    assert json.loads(capsys.readouterr().out)["source"] == "pypi" and path.read_bytes() == DATA


def test_concurrent_owners_publish_one_verified_object(tmp_path, registry):
    gate = threading.Barrier(4, timeout=10)

    def fetch(_):
        gate.wait()
        return wheel_cache.fetch_wheel(tmp_path, *SELECT)

    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(fetch, range(4)))
    assert [r["source"] for r in results].count("pypi") == 1
    assert len({r["path"] for r in results}) == len({r["receipt_path"] for r in results}) == 1
    assert registry["calls"] == [METADATA, FILE_URL]
    assert not list(tmp_path.rglob("*.partial"))


def test_retry_after_interrupted_download_recovers_only_owned_partial(tmp_path, registry):
    registry["payload"] = DATA[:-1]
    with pytest.raises(ValueError, match="size or SHA-256"):
        wheel_cache.fetch_wheel(tmp_path, *SELECT)
    request_dir = next((tmp_path / ".local/resources/wheels/requests").iterdir())
    (request_dir / "payload.partial").write_bytes(b"left by a terminated owner process")
    other = tmp_path / "unrelated.partial"
    other.write_bytes(b"keep")
    registry["payload"] = DATA
    result = wheel_cache.fetch_wheel(tmp_path, *SELECT)
    assert Path(result["path"]).read_bytes() == DATA and not (request_dir / "payload.partial").exists()
    assert other.read_bytes() == b"keep"


def test_wheel_with_multiple_platform_tags_can_match_one_exact_target():
    selector = wheel_cache._request(*SELECT)
    assert wheel_cache._matches(selector, NAME.replace("manylinux_2_35_x86_64", "manylinux_2_35_x86_64.manylinux_2_34_x86_64"))
    assert not wheel_cache._matches(selector, NAME.replace("x86_64", "aarch64"))


@pytest.mark.parametrize("change", ["wrong_pin", "wrong_release", "wrong_tag", "yanked", "ambiguous", "oversized",
                                    "off_host", "userinfo", "traversal", "truncated", "wrong_bytes", "surplus", "redirect"])
def test_invalid_source_or_payload_never_publishes(tmp_path, registry, change):
    row = registry["row"]
    if change == "wrong_release":
        registry["release"]["info"]["version"] = "1.2.4"
    elif change == "wrong_tag":
        row["filename"] = NAME.replace("cp310", "cp312")
    elif change == "yanked":
        row["yanked"] = True
    elif change == "ambiguous":
        registry["release"]["urls"].append(row.copy())
    elif change == "oversized":
        row["size"] = wheel_cache.MAX_WHEEL + 1
    elif change in {"off_host", "userinfo", "traversal"}:
        row["url"] = {"off_host": FILE_URL.replace("files.pythonhosted.org", "example.org"),
                      "userinfo": FILE_URL.replace("files.", "user@files."),
                      "traversal": FILE_URL.replace("/ab/", "/%2e%2e/")}[change]
    elif change in {"truncated", "wrong_bytes", "surplus"}:
        registry["payload"] = {"truncated": DATA[:-1], "wrong_bytes": b"!" * len(DATA), "surplus": DATA + b"x"}[change]
    elif change == "redirect":
        registry["status"] = 302
    with pytest.raises((ValueError, httpx.HTTPStatusError)):
        wheel_cache.fetch_wheel(tmp_path, *SELECT, sha256="0" * 64 if change == "wrong_pin" else None)
    assert not list(tmp_path.rglob("*.whl")) and not list(tmp_path.rglob("receipt.json")) and not list(tmp_path.rglob("*.partial"))
    if change not in {"truncated", "wrong_bytes", "surplus", "redirect"}:
        assert registry["calls"] == [METADATA]


def test_receipt_cannot_redirect_offline_cache_to_a_different_file(tmp_path, registry):
    first = wheel_cache.fetch_wheel(tmp_path, *SELECT)
    receipt = Path(first["receipt_path"])
    record = json.loads(receipt.read_text())
    record["filename"] = "../../private.txt"
    receipt.write_text(json.dumps(record))
    with pytest.raises(ValueError, match="identity"):
        wheel_cache.fetch_wheel(tmp_path, *SELECT)
    assert registry["calls"] == [METADATA, FILE_URL]


def test_owner_import_reuses_cache_and_retains_evidence_without_network(tmp_path, registry, capsys):
    wheel = tmp_path / NAME
    metadata = tmp_path / "release.json"
    wheel.write_bytes(DATA)
    metadata.write_text(json.dumps(registry["release"]), encoding="utf-8-sig")
    cli = ["--root", str(tmp_path), "fetch-wheel", *SELECT[:2], "--python-tag", SELECT[2], "--abi-tag", SELECT[3],
           "--platform-tag", SELECT[4], "--wheel-file", str(wheel), "--release-metadata", str(metadata), "--sha256", HASH]
    main(cli)
    imported = json.loads(capsys.readouterr().out)
    assert imported["source"] == imported["provenance"] == "owner_import"
    assert imported["owner_pinned_sha256"] == HASH
    assert imported["release_metadata_sha256"] == hashlib.sha256(metadata.read_bytes()).hexdigest()
    assert Path(imported["path"]).read_bytes() == DATA
    cached = wheel_cache.fetch_wheel(tmp_path, *SELECT, sha256=HASH)
    assert cached["source"] == "verified_cache" and cached["provenance"] == "owner_import"
    assert cached["path"] == imported["path"] and registry["calls"] == []
    wheel.write_bytes(b"!" * len(DATA))
    with pytest.raises(ValueError, match="Owner wheel"):
        main(cli)
    assert Path(cached["path"]).read_bytes() == DATA and not registry["calls"]


@pytest.mark.parametrize("change", ["no_pin", "no_wheel", "no_metadata", "wrong_pin", "wrong_tag", "bad_hash", "wrong_size", "untrusted_host"])
def test_owner_import_checks_all_three_inputs_before_publishing(tmp_path, registry, change):
    wheel = tmp_path / NAME
    metadata = tmp_path / "release.json"
    if change == "wrong_tag":
        registry["row"]["filename"] = NAME.replace("cp310", "cp312")
    if change == "untrusted_host":
        registry["row"]["url"] = FILE_URL.replace("files.pythonhosted.org", "example.org")
    wheel.write_bytes({"bad_hash": b"!" * len(DATA), "wrong_size": DATA[:-1]}.get(change, DATA))
    metadata.write_text(json.dumps(registry["release"]))
    with pytest.raises(ValueError):
        wheel_cache.fetch_wheel(tmp_path, *SELECT, sha256={"no_pin": None, "wrong_pin": "0" * 64}.get(change, HASH),
                                wheel_file=None if change == "no_wheel" else wheel,
                                release_metadata=None if change == "no_metadata" else metadata)
    assert not list((tmp_path / ".local").rglob("*.whl")) and not list(tmp_path.rglob("receipt.json"))
    assert not list(tmp_path.rglob("*.partial")) and not registry["calls"]
