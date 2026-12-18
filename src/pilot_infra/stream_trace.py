import gzip
import hashlib
import io
import json
import re
import zlib
from decimal import Decimal

from .operator_trace import (
    KERNEL_CHECK,
    MAX_TRACE_BYTES,
    TraceEvidenceError,
    activity_counts,
    gpu_ranking,
    trace_bytes,
)

PROTOCOL = "pilot-gpu-duration-ranking-v1"
MAX_EXPANDED_BYTES = 256 << 20
MAX_STREAM_EVENTS = 1_000_000
MAX_STRING_BYTES = 128 << 10
MAX_DEPTH = 64
MAX_EVENT_TOKENS = 16_384
MAX_GROUP_NAME_BYTES = 2 << 20
CHUNK_BYTES = 32 << 10
TEXT_BOUNDARY = re.compile(rb'["\\]')
TOKEN = re.compile(rb'[^"{}\[\],: \n\t\r]+|[,: \n\t\r]+|.')


class TraceReader:
    def __init__(self, source, remaining):
        self.source = source
        self.remaining = remaining
        self.total = self.depth = self.atom_bytes = 0
        self.string_bytes = None
        self.escaped = False
        self.unicode_text = None

    def read(self, size):
        data = self.source.read(min(CHUNK_BYTES if size < 0 else size, CHUNK_BYTES, self.remaining - self.total + 1))
        self.total += len(data)
        if self.total > self.remaining:
            raise TraceEvidenceError("uncompressed_byte_limit", "Trace exceeds the expanded byte budget", MAX_EXPANDED_BYTES)
        offset = 0
        while offset < len(data):
            if self.string_bytes is not None:
                if self.escaped:
                    if data[offset] == ord("u") and self.unicode_text is None:
                        self.unicode_text = bytearray(b'"\\')
                    end = offset + 1
                    self.escaped = False
                    closed = False
                else:
                    match = TEXT_BOUNDARY.search(data, offset)
                    end = match.end() if match else len(data)
                    if match:
                        self.escaped = data[end - 1] == 92
                    closed = match is not None and not self.escaped
                self.string_bytes += end - offset - int(closed)
                if self.string_bytes > MAX_STRING_BYTES:
                    raise TraceEvidenceError("string_limit", "Trace string exceeds its byte limit", MAX_STRING_BYTES)
                if self.unicode_text is not None:
                    self.unicode_text.extend(data[offset:end])
                    if closed:
                        try:
                            json.loads(self.unicode_text).encode("utf-8")
                        except (UnicodeError, ValueError) as error:
                            raise TraceEvidenceError("invalid_json", "Invalid Unicode in trace string") from error
                        self.unicode_text = None
                if closed:
                    self.string_bytes = None
            else:
                end = TOKEN.match(data, offset).end()
                char = data[offset]
                if char == 34:
                    self.string_bytes = 0
                if char in b"{[":
                    self.depth += 1
                    if self.depth > MAX_DEPTH:
                        raise TraceEvidenceError("depth_limit", "Trace exceeds the JSON nesting limit", MAX_DEPTH)
                elif char in b"}]":
                    self.depth -= 1
                if char in b'{}[]",: \n\t\r':
                    self.atom_bytes = 0
                else:
                    self.atom_bytes += end - offset
                    if self.atom_bytes > 256:
                        raise TraceEvidenceError("number_limit", "Trace scalar exceeds its byte limit", 256)
            offset = end
        return data


def ranking_trace(source, remaining, top=10, *, activity=None):
    try:
        import ijson
    except ImportError as error:
        raise TraceEvidenceError("parser_unavailable", "Install the locked ijson dependency on the controller") from error

    reader = TraceReader(source, remaining)
    count = 0

    def events():
        nonlocal count
        depth, seen, active, event_tokens = 0, False, False, 0
        root_key = field = event = None
        distribution = False
        rank_field = None
        rank_keys = set()
        for token, value in ijson.basic_parse(reader, buf_size=CHUNK_BYTES):
            if active and depth >= 3:
                event_tokens += 1
                if event_tokens > MAX_EVENT_TOKENS:
                    raise TraceEvidenceError("event_field_limit", "A trace event exceeds the token limit", MAX_EVENT_TOKENS)
            if depth == 0 and token != "start_map":
                raise TraceEvidenceError("missing_events", "Expected a Chrome trace object")
            if depth == 1 and token == "map_key":
                root_key = value
            elif activity is not None and depth == 1 and root_key == "distributedInfo":
                if "rank" in activity:
                    raise TraceEvidenceError("invalid_json", "Invalid distributed trace metadata")
                activity.update(rank=None, world_size=None)
                distribution = token == "start_map"
                root_key = None
            elif distribution and depth == 2:
                if token == "end_map":
                    distribution = False
                elif token == "map_key":
                    rank_field = value if value in {"rank", "world_size"} else None
                    if rank_field is not None:
                        if rank_field in rank_keys:
                            raise TraceEvidenceError("invalid_json", "Ambiguous distributed trace rank")
                        rank_keys.add(rank_field)
                elif rank_field:
                    activity[rank_field] = value if token == "number" and type(value) is int and 0 <= value <= 2**31 else None
                    rank_field = None
            elif depth == 1 and root_key == "traceEvents":
                if seen or token != "start_array":
                    raise TraceEvidenceError("invalid_json", "Trace must contain exactly one event array")
                seen = active = True
                root_key = None
            elif active and depth == 2:
                if token == "end_array":
                    active = False
                else:
                    count += 1
                    event_tokens = 0
                    if count > MAX_STREAM_EVENTS:
                        raise TraceEvidenceError("event_limit", "Trace exceeds the event limit", MAX_STREAM_EVENTS)
                    event = {} if token == "start_map" else None
            elif active and depth == 3 and event is not None:
                if token == "end_map":
                    yield event
                    event = field = None
                elif token == "map_key":
                    field = value if value in {"cat", "ph", "name", "dur"} else None
                    if field in event:
                        raise TraceEvidenceError("invalid_json", "Ambiguous GPU event fields")
                elif field is not None:
                    event[field] = float(value) if isinstance(value, Decimal) else value
                    field = None
            if token in {"start_map", "start_array"}:
                depth += 1
            elif token in {"end_map", "end_array"}:
                depth -= 1
        if not seen:
            raise TraceEvidenceError("missing_events", "Trace events are missing")

    try:
        summary = gpu_ranking(events(), top, name_limit=4096, group_name_bytes=MAX_GROUP_NAME_BYTES, activity=activity)
    except (ijson.JSONError, UnicodeError, OverflowError) as error:
        raise TraceEvidenceError("invalid_json", "Trace is not valid JSON") from error
    if summary["invalid_gpu_events"]:
        raise TraceEvidenceError("invalid_gpu_event", "Complete GPU ranking requires valid duration events")
    return {"analysis_scope": PROTOCOL, "expanded_bytes": reader.total, "event_count": count,
            "summary": summary, "observed_run_modules": [], **({"activity": activity} if activity is not None else {})}


def offline_ranking(path, top=10):
    if type(top) is not int or not 1 <= top <= 100:
        raise ValueError("top must be between 1 and 100")
    content = trace_bytes(path, MAX_TRACE_BYTES)
    data = io.BytesIO(content)
    try:
        with gzip.GzipFile(fileobj=data) if path.suffix.lower() == ".gz" else data as source:
            ranked = ranking_trace(source, MAX_EXPANDED_BYTES, top, activity=activity_counts())
            return {"sha256": hashlib.sha256(content).hexdigest(), "bytes": len(content), **ranked,
                    "compute_kernel_observed_in_file": ranked["summary"]["kernel_events"] > 0,
                    "service_qualification": "requires_approved_complete_rank_set",
                    **({"next_step": "profile_known_device_kernel", "next_action": KERNEL_CHECK} if not ranked["summary"]["kernel_events"] else {})}
    except (EOFError, gzip.BadGzipFile, zlib.error) as error:
        raise TraceEvidenceError("invalid_compression", "Invalid compressed service trace") from error
