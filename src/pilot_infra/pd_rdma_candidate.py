"""Export request-scoped SDT probes for the pinned classic Mooncake RDMA transport."""

import difflib
import hashlib
import inspect
import io
import json
import os
import re
import stat
import struct
import tarfile

from . import pd_rdma_peer_candidate as peer
from . import pd_rdma_targets as targets
from . import pd_site_aux as aux
from . import pd_site_decode as decode
from . import pd_site_prefill as prefill
from .native_build_sources import SOURCES
from .pd_rdma_events import EVENTS, OPERANDS
from .pd_site_candidates import _alias, _checked_directory, _local_path, _original, _publish_archive

TRANSPORT = "mooncake-transfer-engine/include/transport/transport.h"
PYBIND = "mooncake-integration/transfer_engine/transfer_engine_py.cpp"
RDMA = "mooncake-transfer-engine/src/transport/rdma_transport/"
SPLIT, POST, POLL = (RDMA + name + ".cpp" for name in ("rdma_transport", "rdma_endpoint", "worker_pool"))
CONTEXT = RDMA + "rdma_context.cpp"
CONTEXT_HEADER = "mooncake-transfer-engine/include/transport/rdma_transport/rdma_context.h"
PINS = {
    **peer.PINS,
    TRANSPORT: "978d949e60be88b02ba37db6837c61eee6833ad6d9a218334eb61dc5c0552daf",
    PYBIND: "e7d258c55bbc90227090b57d313c2dc4b19e54bfb9cb1c5dfe1f00da1daef536",
    SPLIT: "95e2cbc81b6cec156180eb43efc3bc71be937fab3dfafb0399ce48f03517a1b7",
    POST: "3f6bfd378d4230a137c0666fac6277d423c02e2ccfb691f24441e005ca2a7c0b",
    POLL: "c1c3db4725f5568a787ffd8f1abe7b6b701edf10efe8b7735c8c826558512323",
    CONTEXT: "9bbd7bd1e4c66f0773c3ccb7e6c49122132457774f7678e5465cb05e0b28f3f3",
    CONTEXT_HEADER: "9cd71a2e25dc76bc8424368f88501b88aed95efe2a205793f7ec6aa5a82c3918",
}


def _one(source, anchor, replacement):
    if source.count(anchor) != 1:
        raise ValueError("Pinned source does not contain exactly one expected call site")
    return source.replace(anchor, replacement, 1)


def _record_fixed_events(source):
    def record(match):
        indent, event, args = match.groups()
        if event in ("work", "completion", "retry"):
            target = "trace.pilot_sink, trace.pilot_call"
        elif event == "doorbell":
            target = "pilot_chain_sink, pilot_owner"
        else:
            target = "pilot_record, pilot_call"
        return match[0] + "\n" + indent + f'mooncake::pilot_emit({target}, "{event}", {args});'

    return re.sub(r"^([ \t]*)STAP_PROBE\d+\(pilot_rdma, (\w+), (.*?)\);", record, source, flags=re.M | re.S)


def native_candidate(originals):
    output = dict(originals)
    for name, expected in PINS.items():
        if hashlib.sha256(originals[name].encode()).hexdigest() != expected:
            raise ValueError("Mooncake source does not match the approved release")
    header = _one(originals[CONTEXT_HEADER], "    struct ibv_mr *mr;\n};", """    struct ibv_mr *mr;
    uint64_t pilot_generation = 0;
    bool pilot_remote_write = false;
};""")
    output[CONTEXT_HEADER] = _one(header, "    int registerMemoryRegion(void *addr, size_t length, int access);",
                                   """    int registerMemoryRegion(void *addr, size_t length, int access);
    bool pilotRegion(uint64_t addr, uint64_t bytes, uint32_t &key, uint64_t &generation);""")
    context = _one(originals[CONTEXT], "    memory_region_map_[reinterpret_cast<uintptr_t>(mrMeta.addr)] = mrMeta;",
                   """    static std::atomic<uint64_t> pilot_generation{1};
    if (mrMeta.mr && (access & IBV_ACCESS_REMOTE_WRITE)) {
        mrMeta.pilot_generation = pilot_generation.fetch_add(1, std::memory_order_relaxed);
        mrMeta.pilot_remote_write = true;
    }
    memory_region_map_[reinterpret_cast<uintptr_t>(mrMeta.addr)] = mrMeta;""")
    output[CONTEXT] = _one(context, "uint32_t RdmaContext::rkey(void *addr) {", """bool RdmaContext::pilotRegion(uint64_t addr, uint64_t bytes, uint32_t &key, uint64_t &generation) {
    if (!pd_ || !bytes) return false;
    RWSpinlock::ReadGuard guard(memory_regions_lock_);
    auto it = findMemoryRegionContaining(addr);
    if (it == memory_region_map_.end()) return false;
    const auto &region = it->second;
    const auto *mr = region.mr;
    auto base = reinterpret_cast<uintptr_t>(region.addr);
    if (!region.pilot_remote_write || !region.pilot_generation || !mr || mr->pd != pd_ ||
        mr->context != pd_->context || !mr->rkey || reinterpret_cast<uintptr_t>(mr->addr) != base ||
        mr->length != region.length || addr < base || addr - base >= region.length ||
        bytes > region.length - (addr - base)) return false;
    key = mr->rkey;
    generation = region.pilot_generation;
    return true;
}

uint32_t RdmaContext::rkey(void *addr) {""")
    request = """        int nic_hint = -1;
    };"""
    header = _one(originals[TRANSPORT], "class RdmaEndPoint;", """using PilotSink = void (*)(uint64_t, const char*, const uint64_t*, size_t) noexcept;

template<class... T>
inline void pilot_emit(PilotSink sink, uint64_t call, const char* event, T... args) noexcept {
    if (sink && call) {
        const uint64_t values[]{static_cast<uint64_t>(args)...};
        sink(call, event, values, sizeof...(args));
    }
}

class RdmaEndPoint;""")
    output[TRANSPORT] = _one(header, request, """        int nic_hint = -1;
        PilotSink pilot_sink = nullptr;
        uint64_t pilot_call = 0;
        uint64_t pilot_entry = 0;
        uint64_t pilot_submission = 0;
    };""")
    output[TRANSPORT] = _one(output[TRANSPORT], "                int qp_index;\n            } rdma;", """                int qp_index;
                PilotSink pilot_sink;
                uint64_t pilot_call, pilot_submission, pilot_entry, pilot_offset;
                uint64_t pilot_chain, pilot_position;
            } rdma;""")
    setup = """#include <pybind11/stl.h>
#include <sys/sdt.h>
#include <atomic>
#include <array>
#include <map>
#include <stdexcept>
#include "transport/rdma_transport/rdma_context.h"
#include "transport/rdma_transport/rdma_transport.h"

#if defined(USE_TENT) || !defined(USE_MUSA) || !defined(__linux__) || !defined(__x86_64__)
#error Pilot RDMA probes require a Linux x86_64 classic MUSA build
#endif

namespace {
constexpr uint64_t pilot_bucket = 1UL << 24;
pybind11::object pilot_tag(uint64_t room, uint64_t rank, uint64_t addr, uint32_t key) {
    auto value = std::to_string(room) + "/" + std::to_string(rank) + "/" +
                 std::to_string(addr / pilot_bucket) + "/" + std::to_string(key);
    return pybind11::module_::import("hashlib").attr("sha256")(pybind11::bytes(value)).attr("hexdigest")();
}
thread_local uint64_t pilot_room = 0, pilot_rank = 0;
thread_local uint64_t pilot_call = 0;
thread_local uint64_t pilot_submission = 0;
std::atomic<uint64_t> pilot_next_call{1};
struct PilotRow {
    const char* event;
    size_t count;
    std::array<uint64_t, 10> args{};
};
struct PilotCapture {
    bool lost = false;
    std::vector<PilotRow> rows;
};
std::mutex pilot_mutex;
std::map<uint64_t, PilotCapture> pilot_captures;

void pilot_record(uint64_t id, const char* event, const uint64_t* args, size_t count) noexcept {
    std::lock_guard<std::mutex> lock(pilot_mutex);
    auto it = pilot_captures.find(id);
    if (it == pilot_captures.end()) return;
    auto& capture = it->second;
    if (capture.lost || capture.rows.size() >= 1024 || count > 10) {
        capture.lost = true;
        return;
    }
    PilotRow row{event, count, {}};
    std::copy_n(args, count, row.args.begin());
    try {
        capture.rows.push_back(row);
    } catch (...) {
        capture.lost = true;
    }
}
}
"""
    native = _one(originals[PYBIND], "#include <pybind11/stl.h>\n", setup)
    native = _one(native, "    auto adaptor_cls =\n", """    m.def("pilot_rdma_begin", [](uint64_t room, uint32_t rank, uint32_t component) {
        if (pilot_call || component > 2) throw std::invalid_argument("Invalid Pilot RDMA scope");
        const auto id = pilot_next_call.fetch_add(1, std::memory_order_relaxed);
        if (!id) throw std::overflow_error("Pilot RDMA call counter exhausted");
        {
            std::lock_guard<std::mutex> lock(pilot_mutex);
            if (pilot_captures.size() >= 16) throw std::runtime_error("Pilot capture budget reached");
            pilot_captures.emplace(id, PilotCapture{});
        }
        pilot_call = id;
        pilot_room = room;
        pilot_rank = rank;
        pilot_submission = 0;
        STAP_PROBE4(pilot_rdma, begin, pilot_call, room, rank, component);
    });
    m.def("pilot_rdma_end", [](int64_t status) {
        STAP_PROBE2(pilot_rdma, end, pilot_call, status);
        std::vector<PilotRow> rows;
        {
            std::lock_guard<std::mutex> lock(pilot_mutex);
            auto it = pilot_captures.find(pilot_call);
            if (it != pilot_captures.end()) {
                if (!it->second.lost) rows = std::move(it->second.rows);
                pilot_captures.erase(it);
            }
        }
        pilot_call = 0;
        py::list result;
        for (const auto& row : rows) {
            py::list record;
            record.append(row.event);
            if (std::string(row.event) == "target") {
                for (size_t i = 0; i < 3; ++i) record.append(py::int_(row.args[i]));
                record.append(pilot_tag(pilot_room, pilot_rank, row.args[3], row.args[4]));
                record.append(py::int_(row.args[3] % pilot_bucket));
                result.append(record);
                continue;
            }
            for (size_t i = 0; i < row.count; ++i) {
                const std::string name(row.event);
                if (PILOT_SIGNED_OPERAND) record.append(py::int_(static_cast<int64_t>(row.args[i])));
                else record.append(py::int_(row.args[i]));
            }
            result.append(record);
        }
        return result;
    });
    auto adaptor_cls =
""")
    signed = [f'(name == "{event}" && i == {index})' for event, widths in OPERANDS.items()
              for index, width in enumerate(widths) if width < 0]
    native = _one(native, "PILOT_SIGNED_OPERAND", " || ".join(signed))
    binding = '            .def("get_local_topology", &TransferEnginePy::getLocalTopology,'
    native = _one(native, binding, """            .def("pilot_receiver_regions", [](TransferEnginePy &owner, uint64_t room, uint32_t rank, py::list spans) {
                py::list result;
                if (!room || rank >= 8 || !spans.size() || spans.size() > 256 || !owner.getEngine()) return result;
                auto *rdma = dynamic_cast<RdmaTransport *>(owner.getEngine()->getTransport("rdma"));
                if (!rdma || rdma->getContextList().size() != 1 || !rdma->getContextList().front()) return result;
                auto ctx = rdma->getContextList().front();
                for (auto item : spans) {
                    auto span = py::cast<std::pair<uint64_t,uint64_t>>(item);
                    auto offset = span.first % pilot_bucket;
                    uint32_t key = 0;
                    uint64_t generation = 0;
                    if (!span.second || span.second > pilot_bucket - offset ||
                        !ctx->pilotRegion(span.first, span.second, key, generation)) return py::list();
                    result.append(py::make_tuple(pilot_tag(room, rank, span.first, key), offset, span.second, generation));
                }
                return result;
            })
""" + binding)
    anchor = "        auto batch_id = engine_->allocateBatchID(batch_size);\n        Status s =\n"
    output[PYBIND] = _one(native, anchor, """        auto batch_id = engine_->allocateBatchID(batch_size);
        if (pilot_call) {
            const uint64_t submission = ++pilot_submission;
            STAP_PROBE4(pilot_rdma, batch, pilot_call, submission, batch_size, retry);
            for (size_t i = 0; i < batch_size; ++i) {
                auto& entry = entries[i];
                entry.pilot_sink = pilot_record;
                entry.pilot_call = pilot_call;
                entry.pilot_entry = i;
                entry.pilot_submission = submission;
                const uint32_t write = entry.opcode == TransferRequest::WRITE;
                STAP_PROBE5(pilot_rdma, entry, pilot_call, submission, i, entry.length, write);
            }
        }
        Status s =
""")
    split = "            slice->source_addr = (char *)request.source + offset;\n"
    output[SPLIT] = _one(originals[SPLIT], split, split + """            slice->rdma.pilot_sink = request.pilot_sink;
            slice->rdma.pilot_call = request.pilot_call;
            slice->rdma.pilot_entry = request.pilot_entry;
            slice->rdma.pilot_submission = request.pilot_submission;
            slice->rdma.pilot_offset = offset;
            slice->rdma.pilot_chain = 0;
            slice->rdma.pilot_position = 0;
""")
    post = _one(originals[POST], '#include "transport/rdma_transport/rdma_endpoint.h"', """#include "transport/rdma_transport/rdma_endpoint.h"
#include <sys/sdt.h>
#include <atomic>
#include <cerrno>
#include <fcntl.h>
#include <linux/kcmp.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/sysmacros.h>
#include <unistd.h>

namespace {
std::atomic<uint64_t> pilot_next_chain{1};

struct PilotQueuePath {
    int original = -1;
    int held = -1;
    uint64_t major_id = 0, minor_id = 0, ns_dev = 0, ns_ino = 0;

    bool sample(ibv_qp *qp, ibv_context *ctx, ibv_pd *pd, ibv_cq *cq, void *endpoint,
                uint32_t local, uint32_t peer, uint8_t port) {
        if (!qp || !ctx || !pd || !cq || !port || !peer || !local || qp->qp_num != local || qp->qp_context != endpoint ||
            qp->context != ctx || qp->pd != pd || pd->context != ctx || cq->context != ctx ||
            qp->send_cq != cq || qp->recv_cq != cq || qp->qp_type != IBV_QPT_RC ||
            ctx->cmd_fd < 0 || ctx->cmd_fd == ctx->async_fd) return false;
        bool first = held < 0;
        if (first) {
            original = ctx->cmd_fd;
            held = fcntl(original, F_DUPFD_CLOEXEC, 3);
        }
        if (held < 0 || original != ctx->cmd_fd) return false;
#ifdef F_DUPFD_QUERY
        constexpr int dupfd_query = F_DUPFD_QUERY;
#else
        constexpr int dupfd_query = 1027;
#endif
        int same = fcntl(original, dupfd_query, held);
        if (same == 0 || (same != 1 && syscall(SYS_kcmp, getpid(), getpid(), KCMP_FILE, original, held) != 0)) return false;
        struct stat device{}, ns{};
        if (fstat(held, &device) || !S_ISCHR(device.st_mode) ||
            stat("/proc/thread-self/ns/net", &ns) || !ns.st_dev || !ns.st_ino) return false;
        ibv_device_attr caps{};
        ibv_qp_attr attr{};
        ibv_qp_init_attr init{};
        const int mask = IBV_QP_STATE | IBV_QP_DEST_QPN | IBV_QP_PORT | IBV_QP_AV;
        if (ibv_query_device(ctx, &caps) || (caps.device_cap_flags & IBV_DEVICE_AUTO_PATH_MIG) ||
            ibv_query_qp(qp, &attr, mask, &init) || attr.qp_state != IBV_QPS_RTS ||
            attr.dest_qp_num != peer || attr.port_num != port || attr.ah_attr.port_num != port ||
            init.qp_type != IBV_QPT_RC || init.send_cq != cq || init.recv_cq != cq) return false;
        if (!first) return major_id == major(device.st_rdev) && minor_id == minor(device.st_rdev) &&
                           ns_dev == ns.st_dev && ns_ino == ns.st_ino;
        major_id = major(device.st_rdev);
        minor_id = minor(device.st_rdev);
        ns_dev = ns.st_dev;
        ns_ino = ns.st_ino;
        return true;
    }

    ~PilotQueuePath() {
        if (held >= 0) {
            const int saved = errno;
            close(held);
            errno = saved;
        }
    }
};
}""")
    stamp = "        const int64_t post_ts = getCurrentTimeInNano();"
    post = _one(post, stamp, stamp + """
        bool pilot_observed = false;
        const auto pilot_owner = slice_list[start]->rdma.pilot_call;
        auto pilot_chain_sink = slice_list[start]->rdma.pilot_sink;
        const uint64_t pilot_chain = pilot_next_chain.fetch_add(1, std::memory_order_relaxed);
        const uint32_t pilot_qp = qp_list_[qp_index]->qp_num;
        const uint32_t pilot_peer_qp = qp_index < peer_qp_num_list_.size() ? peer_qp_num_list_[qp_index] : 0;""")
    position = "            slice->rdma.qp_index = static_cast<int>(qp_index);"
    post = _one(post, position, position + """
            auto& trace = slice->rdma;
            trace.pilot_chain = pilot_chain;
            trace.pilot_position = static_cast<uint64_t>(i);
            if (trace.pilot_call != pilot_owner) pilot_chain_sink = nullptr;
            if (trace.pilot_call) {
                pilot_observed = true;
                const uint32_t write = wr.opcode == IBV_WR_RDMA_WRITE;
                STAP_PROBE10(pilot_rdma, work, trace.pilot_call, trace.pilot_submission, trace.pilot_entry,
                             trace.pilot_offset, sge.length, trace.retry_cnt, pilot_chain, i,
                             static_cast<uint32_t>(signaled), write);
                if (write && wr.wr.rdma.rkey && sge.length <= (1UL << 24) - wr.wr.rdma.remote_addr % (1UL << 24))
                    mooncake::pilot_emit(trace.pilot_sink, trace.pilot_call, "target", trace.pilot_call,
                                         pilot_chain, i, wr.wr.rdma.remote_addr, wr.wr.rdma.rkey);
            }""")
    ring = "        int rc = ibv_post_send(qp_list_[qp_index], wr_list.data(), &bad_wr);"
    post = _one(post, ring, """        PilotQueuePath pilot_path;
        auto pilot_sample = [&] {
            const int saved = errno;
            bool ok = pilot_path.sample(qp_list_[qp_index], context_.context(), context_.pd(), cq_, this,
                                        pilot_qp, pilot_peer_qp, context_.portNum());
            errno = saved;
            return ok;
        };
        const bool pilot_before = pilot_chain_sink && pilot_owner && pilot_sample();
""" + ring + """
        const bool pilot_after = !rc && pilot_before && pilot_sample();
""")
    anchor = "        if (use_fifo && posted > 0) {"
    output[POST] = _one(post, anchor, """        if (pilot_observed) {
            if (pilot_after)
                mooncake::pilot_emit(pilot_chain_sink, pilot_owner, "queue_path", pilot_owner, pilot_chain,
                                     pilot_qp, pilot_peer_qp, pilot_path.original, context_.portNum(),
                                     pilot_path.major_id, pilot_path.minor_id, pilot_path.ns_dev, pilot_path.ns_ino);
            STAP_PROBE9(pilot_rdma, doorbell, pilot_chain, pilot_qp, pilot_peer_qp, qp_generation_,
                        qp_list_[qp_index]->context->cmd_fd, context_.portNum(), wr_count, posted, rc);
        }
""" + anchor)
    poll = _one(originals[POLL], '#include "transport/rdma_transport/worker_pool.h"',
                '#include "transport/rdma_transport/worker_pool.h"\n#include <sys/sdt.h>')
    expand = "            ibv_wc expanded = wc[i];"
    poll = _one(poll, expand, """            const auto& trace = drained[j]->rdma;
            if (trace.pilot_call) {
                const uint32_t direct = drained[j] == completed;
                const int opcode = wc[i].status == IBV_WC_SUCCESS ? static_cast<int>(wc[i].opcode) : -1;
                STAP_PROBE9(pilot_rdma, completion, trace.pilot_call, trace.pilot_chain, trace.pilot_position,
                            completed->rdma.pilot_chain, completed->rdma.pilot_position, wc[i].qp_num,
                            static_cast<int>(wc[i].status), opcode, direct);
            }
""" + expand)
    retry = "    slice->rdma.retry_cnt++;\n    return slice->rdma.retry_cnt < slice->rdma.max_retry_cnt;"
    output[POLL] = _one(poll, retry, """    slice->rdma.retry_cnt++;
    const auto& trace = slice->rdma;
    if (trace.pilot_call) {
        STAP_PROBE6(pilot_rdma, retry, trace.pilot_call, trace.pilot_submission, trace.pilot_entry,
                    trace.pilot_offset, trace.retry_cnt, trace.max_retry_cnt);
    }
    return slice->rdma.retry_cnt < slice->rdma.max_retry_cnt;""")
    for name in (PYBIND, POST, POLL):
        output[name] = _record_fixed_events(output[name])
    peer.instrument(output, _one, context=CONTEXT, header=CONTEXT_HEADER, post=POST, pybind=PYBIND)
    return output


def prefill_candidate(originals):
    output = prefill.build_site_prefill_sources(originals)
    anchor = """        ret = self.engine.batch_transfer_sync(
            mooncake_session_id, list(src_addrs), list(dst_addrs), list(lengths)
        )"""
    instrumented = """        context = _pilot_batch_scope.get() or _pilot_component_scope.get()
        traced = False
        if context is not None and context[0] is self:
            try:
                import os
                slot = _pilot_site_pages.get((os.getpid(), "rank-" + str(self.attn_tp_rank)))
                if slot is not None and slot[0][0] == 1:
                    from mooncake import engine as pilot_native
                    kind = 0 if _pilot_batch_scope.get() else 1 if context[2] == "state" else 2
                    pilot_native.pilot_rdma_begin(context[1].room, self.attn_tp_rank, kind)
                    traced = True
            except Exception:
                _pilot_emit_rank(self, None)
        pilot_status = -1
        try:
            ret = self.engine.batch_transfer_sync(
                mooncake_session_id, list(src_addrs), list(dst_addrs), list(lengths)
            )
            if type(ret) is int:
                pilot_status = ret
        finally:
            if traced:
                try:
                    rows = pilot_native.pilot_rdma_end(pilot_status)
                    if not isinstance(rows, list) or not 2 <= len(rows) <= 1024 or rows[0][0] != "begin":
                        raise ValueError
                    parts = (len(rows) + 7) // 8
                    for part in range(parts):
                        _pilot_worker_event(self, context[1], "native_writes", call=rows[0][1],
                                            part=part, parts=parts, rows=rows[part*8:part*8+8])
                except Exception:
                    _pilot_emit_rank(self, None)"""
    output[prefill.CONNECTOR] = _one(output[prefill.CONNECTOR], anchor, instrumented)
    compile(output[prefill.CONNECTOR], prefill.CONNECTOR, "exec")
    if {name: hashlib.sha256(src.encode()).hexdigest() for name, src in output.items()} != prefill.RDMA_SOURCES:
        raise ValueError("RDMA Prefill connector differs from its enrolled source pin")
    return output


def _read_release(path):
    release = SOURCES[0]
    _checked_directory(path.parent)
    info = path.lstat()
    if _alias(info) or not stat.S_ISREG(info.st_mode) or info.st_size != release["size_bytes"]:
        raise ValueError("Expected the exact approved Mooncake source archive")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_BINARY", 0)
    with os.fdopen(os.open(path, flags), "rb") as stream:
        if not os.path.samestat(info, os.fstat(stream.fileno())):
            raise ValueError("Mooncake source archive changed while opening")
        raw = stream.read(release["size_bytes"] + 1)
    if len(raw) != release["size_bytes"] or hashlib.sha256(raw).hexdigest() != release["sha256"]:
        raise ValueError("Mooncake source archive differs from the reviewed SHA-256")
    originals = {}
    with tarfile.open(fileobj=io.BytesIO(raw), mode="r|gz") as archive:
        for member in archive:
            name = member.name.removeprefix(release["root_directory"] + "/")
            if member.name == name or name not in PINS:
                continue
            if name in originals or not member.isfile() or not 0 < member.size <= 2_000_000:
                raise ValueError("Invalid member in reviewed Mooncake sources")
            originals[name] = archive.extractfile(member).read().decode("utf-8")
    if originals.keys() != PINS.keys():
        raise ValueError("Missing source file in reviewed Mooncake release")
    return originals


def decode_candidate(originals):
    output = decode.build_site_decode_sources(originals)
    source = output[decode.DECODE]
    for phase in ("before", "after"):
        event = '{**event, "kind": "receive_' + phase + '"'
        source = _one(source, event, event.replace("**event,", "**event, **_pilot_decode_mrs(queue, pages, prefix_len, slot, event),"))
    source += "\n\n" + inspect.getsource(targets._pilot_rdma_coverage) + "\n\n" + inspect.getsource(targets._pilot_decode_mrs)
    source += "\n\n" + inspect.getsource(targets._pilot_queue_inventory)
    source += "\n\n" + inspect.getsource(targets._pilot_pack_queues)
    source = _one(source, "        if len(raw) > 2048:", '''        if len(raw) > 2048 and "receiver_queues" in event:
            event = {**event, "receiver_queues": _pilot_pack_queues(event["receiver_queues"])}
            raw = json.dumps({"sequence": sequence, "event": event}, separators=(",", ":"), allow_nan=False).encode()
        if len(raw) > 2048 and "receiver_queues" in event:
            event = {k: v for k, v in event.items() if k != "receiver_queues"}
            raw = json.dumps({"sequence": sequence, "event": event}, separators=(",", ":"), allow_nan=False).encode()
        if len(raw) > 2048:''')
    compile(source, decode.DECODE, "exec")
    output[decode.DECODE] = source
    if any(hashlib.sha256(src.encode()).hexdigest() != decode.RDMA_STATE_SOURCES[name] for name, src in output.items()):
        raise ValueError("RDMA Decode connector differs from its enrolled source pin")
    return output


def _patch(originals, candidate):
    return "".join(line for name in sorted(candidate) for line in difflib.unified_diff(
        originals[name].splitlines(True), candidate[name].splitlines(True), "a/" + name, "b/" + name)).encode()


def export_candidate(archive, source_root, output):
    archive, root, target = map(_local_path, (archive, source_root, output))
    _checked_directory(target.parent)
    if target.suffix.lower() != ".zip" or os.path.lexists(target):
        raise ValueError("Choose a new .zip output file")
    native = _read_release(archive)
    originals = {name: _original(root, name, pin) for name, pin in prefill.PREFILL_ORIGINAL.items()}
    candidate, overlay = native_candidate(native), prefill_candidate(originals)
    entries = {"mooncake.patch": _patch(native, candidate), "sglang-prefill.patch": _patch(originals, overlay)}
    receiver = {}
    decode_originals = {}
    if os.path.lexists(root / decode.DECODE):
        decode_originals = {name: _original(root, name, pin) for name, pin in decode.ORIGINAL.items()}
        receiver = decode_candidate(decode_originals)
        connector = aux.CONNECTOR
        decode_originals[connector] = originals[connector]
        receiver[connector] = aux.build_receiver(originals[connector])
        entries["sglang-decode.patch"] = _patch(decode_originals, receiver)
    def sha(raw):
        return hashlib.sha256(raw).hexdigest()

    manifest = {
        "schema": 1, "artifact": "sglang_mooncake_rdma_source_candidate", "formal_acceptance": False,
        "source_commit": SOURCES[0]["commit"], "source_archive_sha256": SOURCES[0]["sha256"],
        "native_sources": {name: {"original": PINS[name], "candidate": sha(raw.encode())} for name, raw in candidate.items()},
        "sglang_sources": {name: {"original": prefill.PREFILL_ORIGINAL[name], "candidate": sha(raw.encode())}
                          for name, raw in overlay.items()}, "decode_sources": {name: {"original": sha(decode_originals[name].encode()), "candidate": sha(raw.encode())}
                          for name, raw in receiver.items()}, "decode_required_originals": {aux.CODEC: aux.ORIGINAL_CODEC} if receiver else {},
        "files": {name: sha(raw) for name, raw in entries.items()},
        "native_build": {"platform": "Linux x86_64", "accelerator": "MUSA 4", "python": "CPython 3.10",
                         "patch": "git apply mooncake.patch", "required_header": "sys/sdt.h",
                         "flags": ["-DWITH_TE=ON", "-DUSE_MUSA=ON", "-DUSE_TENT=OFF", "-DBUILD_SHARED_LIBS=OFF"],
                         "rebuild": "Clean-build the complete classic engine and its consumers against the modified transport header."},
        "probes": {"provider": "pilot_rdma", "arguments": EVENTS, "operand_bytes": OPERANDS,
                   "components": {"0": "direct_kv", "1": "state", "2": "aux"},
                   "doorbell": "Only positions below posted reached the queue. The context descriptor is process-local.",
                   "completion": "Only direct identifies the WR in the hardware CQE. A failed CQE cannot attest success.",
                   "retry": "Retries and repeated submissions must not count as additional successful payload."},
        "evidence_scope": "native_source_candidate" if receiver else "sender_native_source", "verified_elf": False, "observed_model_process": False,
        "application_capture": {"channel": "enrolled role rank sockets", "max_events_per_call": 1024,
                                "sender_queue_path": "Each successful captured post can bracket one RC/RTS QP, its original command file description, primary port and worker namespace on devices without automatic path migration.",
                                "peer_scope": "One classic endpoint, up to eight global RC queue pairs and one VF per role. The first connection must be established exactly once or the original queues must span the request. Queue tags bind each GID and QPN to this room and rank.",
                                "max_active_calls_per_process": 16, "receiver_mr_observed": False,
                                "receiver_scope": "one classic RDMA context, direct KV and one active Mamba slot, at most 256 advertised segments" if receiver else None,
                                "decode_source_sha256": decode.RDMA_STATE_SOURCES[decode.DECODE] if receiver else None},
        "receiver_registration_verified": False,
    }
    entries["manifest.json"] = (json.dumps(manifest, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode()
    return {"artifact": manifest["artifact"], "archive_sha256": _publish_archive(target, entries, compressed=True),
            "manifest_sha256": sha(entries["manifest.json"]), "formal_acceptance": False}


def _probe_notes(data, executable):
    offset, counts, locations = 0, dict.fromkeys(EVENTS, 0), set()
    while offset < len(data):
        if offset + 12 > len(data):
            raise ValueError("Truncated SystemTap note")
        name_size, size, kind = struct.unpack_from("<III", data, offset)
        offset += 12
        name = data[offset:offset + name_size]
        offset += (name_size + 3) & ~3
        if offset + size > len(data):
            raise ValueError("Invalid SystemTap note bounds")
        desc = data[offset:offset + size]
        offset += (size + 3) & ~3
        if name != b"stapsdt\0" or kind != 3:
            continue
        if len(desc) < 28:
            raise ValueError("Truncated SystemTap descriptor")
        pc, _, semaphore = struct.unpack_from("<QQQ", desc)
        fields = desc[24:].split(b"\0")
        if len(fields) != 4 or fields[-1]:
            raise ValueError("Invalid SystemTap descriptor")
        if fields[0] != b"pilot_rdma":
            continue
        event = fields[1].decode("ascii")
        arguments = fields[2].split()
        if (event not in EVENTS or pc in locations or not any(low <= pc < high for low, high in executable) or semaphore
                or len(arguments) != len(EVENTS[event]) or any(
                    not re.fullmatch(str(width).encode() + rb"@[^\s\x00]{1,100}", arg)
                    for width, arg in zip(OPERANDS[event], arguments, strict=True))):
            raise ValueError("Invalid native Pilot SDT probe location or signature")
        counts[event] += 1
        locations.add(pc)
    if offset != len(data):
        raise ValueError("Truncated SystemTap note alignment")
    return counts


def inspect_elf(path, checksum):
    from elftools.common.exceptions import ELFError
    from elftools.elf.elffile import ELFFile

    from .wheel_abi import elf_requirements

    path = _local_path(path)
    _checked_directory(path.parent)
    info = path.lstat()
    if (not re.fullmatch("[a-f0-9]{64}", checksum or "") or _alias(info) or not stat.S_ISREG(info.st_mode)
            or not 0 < info.st_size <= 256 * 1024**2):
        raise ValueError("Expected a bounded native ELF and its approved SHA-256")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_BINARY", 0)
    with os.fdopen(os.open(path, flags), "rb") as stream:
        if not os.path.samestat(os.fstat(stream.fileno()), info):
            raise ValueError("ELF file changed while opening")
        raw = stream.read(info.st_size + 1)
    if len(raw) != info.st_size or hashlib.sha256(raw).hexdigest() != checksum:
        raise ValueError("Native ELF differs from the approved digest")
    machine, needed = elf_requirements(raw)
    try:
        elf = ELFFile(io.BytesIO(raw))
        if (elf.elfclass != 64 or not elf.little_endian or elf.header.e_type != "ET_DYN" or machine != "EM_X86_64"
                or not 0 < elf.header.e_shnum <= 8192 or not 0 < elf.header.e_phnum <= 4096
                or not {"libibverbs.so.1", "libmusa.so.1", "libmusart.so.4"} <= set(needed)):
            raise ValueError("Expected a Linux x86_64 MUSA 4 verbs extension")
        loads = [s.header for s in elf.iter_segments() if s.header.p_type == "PT_LOAD" and s.header.p_flags & 1
                 and s.header.p_filesz <= s.header.p_memsz and s.header.p_offset + s.header.p_filesz <= len(raw)]
        code = {}
        for index, section in enumerate(elf.iter_sections()):
            h = section.header
            if (h.sh_type == "SHT_PROGBITS" and h.sh_flags & 6 == 6 and h.sh_size and any(
                    p.p_offset <= h.sh_offset and h.sh_offset + h.sh_size <= p.p_offset + p.p_filesz
                    and h.sh_offset - p.p_offset == h.sh_addr - p.p_vaddr for p in loads)):
                code[index] = (h.sh_addr, h.sh_addr + h.sh_size)
        symbols = elf.get_section_by_name(".dynsym")
        if (symbols is None or symbols.header.sh_type != "SHT_DYNSYM"
                or symbols.header.sh_entsize != elf.structs.Elf_Sym.sizeof() or not 1 <= symbols.num_symbols() <= 300000
                or not any(
                    s.name == "PyInit_engine" and s.entry.st_info.type == "STT_FUNC" and
                    s.entry.st_info.bind in {"STB_GLOBAL", "STB_WEAK"} and
                    s.entry.st_other.visibility in {"STV_DEFAULT", "STV_PROTECTED"} and
                    s.entry.st_shndx in code and code[s.entry.st_shndx][0] <= s.entry.st_value and
                    s.entry.st_value + max(1, s.entry.st_size) <= code[s.entry.st_shndx][1]
                    for s in symbols.iter_symbols())):
            raise ValueError("Missing CPython engine module initializer")
        sections = [s for s in elf.iter_sections() if s.name == ".note.stapsdt"]
        if len(sections) > 1 or sections and (
                sections[0].header.sh_type != "SHT_NOTE" or sections[0].compressed or sections[0].data_size > 1048576
                or sections[0].header.sh_offset + sections[0].header.sh_size > len(raw)):
            raise ValueError("Invalid native SystemTap notes section")
        counts = _probe_notes(sections[0].data() if sections else b"", code.values())
    except (ELFError, struct.error, UnicodeError) as error:
        raise ValueError("Invalid native ELF or SystemTap metadata") from error
    return {"sha256": checksum, "probe_locations": counts, "probe_abi_present": all(counts.values()),
            "evidence_scope": "offline_elf", "observed_model_process": False, "request_transport_verified": False}
