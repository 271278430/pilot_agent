"""Observe the original endpoints, connections and registration context of a classic RC route."""

PREFIX = "mooncake-transfer-engine/include/transport/rdma_transport/"
ENDPOINT = PREFIX + "rdma_endpoint.h"
STORE = PREFIX + "endpoint_store.h"
PINS = {ENDPOINT: "a0bedc2c66e0bb1f927341612f4424b4331ae12e209bed64f611fcb542ccb743",
        STORE: "13ca249b0c7c95e9076bbc0f9b8710838067eb147321eb97cb90694a936eb8e5"}


def instrument(out, one, *, context, header, post, pybind):
    def insert(name, anchor, addition):
        out[name] = one(out[name], anchor, addition + anchor)

    insert(header, "    size_t getTotalQPNumber() const;", "    std::shared_ptr<RdmaEndPoint> pilotOnlyEndpoint();\n")
    insert(context, "std::shared_ptr<RdmaEndPoint> RdmaContext::findEndpoint(", """std::shared_ptr<RdmaEndPoint> RdmaContext::pilotOnlyEndpoint() {
    return endpoint_store_ ? endpoint_store_->pilotOnly() : nullptr;
}

""")
    insert(STORE, "    virtual size_t getTotalQPNumber() = 0;", "    virtual std::shared_ptr<RdmaEndPoint> pilotOnly() { return nullptr; }\n")
    for name, value in (("FIFO", "second"), ("SIEVE", "second.first")):
        insert(STORE, "    " + name + "EndpointStore(size_t", """    std::shared_ptr<RdmaEndPoint> pilotOnly() override {
        RWSpinlock::ReadGuard guard(endpoint_map_lock_);
        if (endpoint_map_.size() != 1 || !waiting_list_.empty()) return nullptr;
        return endpoint_map_.begin()->""" + value + """;
    }
""")
    insert(ENDPOINT, "#include <atomic>", "#include <array>\n")
    insert(ENDPOINT, "    size_t getQPNumber() const;", """    static bool pilotRoutesPristine();
    std::vector<std::array<uint64_t,12>> pilotReceiverQueues(RdmaContext *owner);
""")
    insert(ENDPOINT, "    uint64_t qp_generation_;", "    uint64_t pilot_route_generation_ = 0;\n")
    insert(post, "#include <linux/kcmp.h>", "#include <cstring>\n")
    insert(post, "std::atomic<uint64_t> pilot_next_chain", "std::atomic<uint64_t> pilot_next_route{1};\n")
    insert(post, "    auto &qp = qp_list_[qp_index];", """    pilot_route_generation_ = pilot_next_route.fetch_add(1, std::memory_order_relaxed);
""")
    insert(post, "    bool sample(ibv_qp *qp,", """    bool routed = false;
    std::array<uint64_t,4> gids{};

""")
    insert(post, "        if (!first) return major_id", """        ibv_gid local_gid{};
        std::array<uint64_t,4> route{};
        bool global = attr.ah_attr.is_global == 1 && !ibv_query_gid(ctx, port, attr.ah_attr.grh.sgid_index, &local_gid);
        if (global) {
            auto &dest = attr.ah_attr.grh.dgid;
            std::memcpy(route.data(), local_gid.raw, 16);
            std::memcpy(route.data() + 2, dest.raw, 16);
            global = (route[0] || route[1]) && (route[2] || route[3]) && (route[0] != route[2] || route[1] != route[3]) &&
                     local_gid.raw[0] != 255 && dest.raw[0] != 255;
        }
        routed = global && (first || (routed && route == gids));
        gids = route;
""")
    insert(post, "            STAP_PROBE9(pilot_rdma, doorbell,", """            if (pilot_after && pilot_path.routed && pilot_route_generation_)
                mooncake::pilot_emit(pilot_chain_sink, pilot_owner, "peer_route", pilot_owner, pilot_chain,
                                     pilot_path.gids[0], pilot_path.gids[1], pilot_qp, pilot_path.gids[2],
                                     pilot_path.gids[3], pilot_peer_qp, pilot_route_generation_);
""")
    insert(post, "size_t RdmaEndPoint::getQPNumber() const", """std::vector<std::array<uint64_t,12>> RdmaEndPoint::pilotReceiverQueues(RdmaContext *owner) {
    RWSpinlock::WriteGuard guard(lock_);
    std::vector<std::array<uint64_t,12>> rows;
    if (owner != &context_ || !pilot_route_generation_ || !active_.load(std::memory_order_acquire) ||
        status_.load(std::memory_order_relaxed) != CONNECTED || qp_list_.size() != peer_qp_num_list_.size() ||
        qp_list_.empty() || qp_list_.size() > 8) return rows;
    for (size_t i = 0; i < qp_list_.size(); ++i) {
        auto *qp = qp_list_[i];
        auto remote = peer_qp_num_list_[i];
        PilotQueuePath path;
        auto sample = [&] { return qp && path.sample(qp, owner->context(), owner->pd(), cq_, this, qp->qp_num, remote, owner->portNum()); };
        if (!sample() || !sample() || !path.routed) return {};
        rows.push_back({path.major_id, path.minor_id, owner->portNum(), path.ns_dev, path.ns_ino,
                        path.gids[0], path.gids[1], qp->qp_num, path.gids[2], path.gids[3], remote, pilot_route_generation_});
    }
    return rows;
}

""")
    insert(post, "std::vector<std::array<uint64_t,12>> RdmaEndPoint::pilotReceiverQueues", """bool RdmaEndPoint::pilotRoutesPristine() {
    return pilot_next_route.load(std::memory_order_acquire) == 1;
}

""")
    insert(pybind, '#include "transport/rdma_transport/rdma_context.h"', '#include "transport/rdma_transport/rdma_endpoint.h"\n')
    insert(pybind, "thread_local uint64_t pilot_room", """pybind11::object pilot_queue_tag(uint64_t room, uint64_t rank, uint64_t high, uint64_t low, uint64_t qp) {
    auto value = "queue/" + std::to_string(room) + "/" + std::to_string(rank) + "/" +
                 std::to_string(high) + "/" + std::to_string(low) + "/" + std::to_string(qp);
    return pybind11::module_::import("hashlib").attr("sha256")(pybind11::bytes(value)).attr("hexdigest")();
}
""")
    insert(pybind, '            if (std::string(row.event) == "target")', """            if (std::string(row.event) == "peer_route") {
                record.append(py::int_(row.args[0]));
                record.append(py::int_(row.args[1]));
                record.append(pilot_queue_tag(pilot_room, pilot_rank, row.args[2], row.args[3], row.args[4]));
                record.append(pilot_queue_tag(pilot_room, pilot_rank, row.args[5], row.args[6], row.args[7]));
                record.append(py::int_(row.args[8]));
                result.append(record);
                continue;
            }
""")
    out[pybind] = one(out[pybind], "uint32_t rank, py::list spans) {", "uint32_t rank, py::list spans, py::object queues) {")
    out[pybind] = one(out[pybind], '''                return result;
            })
            .def("get_local_topology"''', '''                if (py::isinstance<py::list>(queues)) {
                    auto links = queues.cast<py::list>();
                    if (RdmaEndPoint::pilotRoutesPristine()) links.append("pristine");
                    else if (auto endpoint = ctx->pilotOnlyEndpoint()) {
                        auto entries = endpoint->pilotReceiverQueues(ctx.get());
                        for (auto &v : entries) links.append(py::make_tuple(v[0], v[1], v[2], v[3], v[4],
                            pilot_queue_tag(room, rank, v[5], v[6], v[7]), pilot_queue_tag(room, rank, v[8], v[9], v[10]), v[11]));
                    }
                }
                return result;
            }, py::arg("room"), py::arg("rank"), py::arg("spans"), py::arg("queues") = py::none())
            .def("get_local_topology"''')
