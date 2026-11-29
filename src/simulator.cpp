#include "raft/simulator.hpp"

#include <algorithm>
#include <sstream>

namespace raft {

ClusterSimulator::ClusterSimulator(int cluster_size, std::uint32_t seed, NetworkConfig net)
    : prev_roles_(static_cast<std::size_t>(cluster_size), NodeRole::kFollower),
      prev_alive_(static_cast<std::size_t>(cluster_size), true),
      prev_commits_(static_cast<std::size_t>(cluster_size), 0),
      link_up_(static_cast<std::size_t>(cluster_size), std::vector<bool>(static_cast<std::size_t>(cluster_size), true)),
      net_(net),
      rng_(seed) {

    nodes_.reserve(static_cast<std::size_t>(cluster_size));
    for (int i = 0; i < cluster_size; ++i) {
        NodeConfig cfg;
        cfg.node_id = i;
        cfg.cluster_size = cluster_size;
        cfg.election_timeout_min = 12;
        cfg.election_timeout_max = 26;
        cfg.heartbeat_interval = 4;
        nodes_.emplace_back(cfg, seed + static_cast<std::uint32_t>(i * 7919U + 17U));
    }
}

bool ClusterSimulator::can_deliver(int from, int to) const {
    if (from < 0 || to < 0 || from >= cluster_size() || to >= cluster_size()) {
        return false;
    }
    return link_up_[static_cast<std::size_t>(from)][static_cast<std::size_t>(to)];
}

void ClusterSimulator::enqueue_rpcs(std::vector<RpcEnvelope>& outbound) {
    std::uniform_real_distribution<double> drop_dist(0.0, 1.0);
    const std::uint64_t lo = std::max<std::uint64_t>(1, net_.min_delay);
    const std::uint64_t hi = std::max(lo, net_.max_delay);
    std::uniform_int_distribution<std::uint64_t> delay_dist(lo, hi);

    for (auto& rpc : outbound) {
        ++rpcs_sent_;
        if (!can_deliver(rpc.from, rpc.to) || drop_dist(rng_) < net_.drop_probability) {
            ++rpcs_dropped_;
            continue;
        }
        rpc.deliver_tick = tick_ + delay_dist(rng_);
        in_flight_.push_back(std::move(rpc));
    }
    outbound.clear();
}

void ClusterSimulator::record_role_changes() {
    TickSnapshot snap;
    snap.tick = tick_;
    snap.nodes.reserve(nodes_.size());

    for (std::size_t i = 0; i < nodes_.size(); ++i) {
        const auto& n = nodes_[i];
        if (n.is_alive() != prev_alive_[i]) {
            trace_.push_back(TraceEvent{
                tick_, n.id(), n.is_alive() ? "restart" : "crash",
                n.is_alive() ? "Node restarted" : "Node crashed", n.current_term()});
            prev_alive_[i] = n.is_alive();
        }
        if (n.is_alive() && n.role() != prev_roles_[i]) {
            trace_.push_back(TraceEvent{
                tick_, n.id(), "role",
                std::string("Became ") + role_name(n.role()), n.current_term()});
            prev_roles_[i] = n.role();
        }
        if (n.is_alive() && n.commit_index() > prev_commits_[i]) {
            trace_.push_back(TraceEvent{
                tick_, n.id(), "commit",
                "commitIndex=" + std::to_string(n.commit_index()), n.current_term()});
            prev_commits_[i] = n.commit_index();
        }
        snap.nodes.push_back(NodeTickSnapshot{
            n.id(), n.is_alive(), n.role(), n.current_term(), n.commit_index(), n.log().size()});
    }

    history_.push_back(std::move(snap));
}

void ClusterSimulator::step(std::uint64_t ticks) {
    for (std::uint64_t t = 0; t < ticks; ++t) {
        ++tick_;

        std::vector<RpcEnvelope> due;
        std::vector<RpcEnvelope> remaining;
        remaining.reserve(in_flight_.size());
        for (auto& rpc : in_flight_) {
            if (rpc.deliver_tick <= tick_) {
                due.push_back(std::move(rpc));
            } else {
                remaining.push_back(std::move(rpc));
            }
        }
        in_flight_ = std::move(remaining);

        std::vector<RpcEnvelope> outbound;
        for (const auto& rpc : due) {
            if (can_deliver(rpc.from, rpc.to)) {
                nodes_[static_cast<std::size_t>(rpc.to)].on_receive(rpc, outbound, tick_);
            }
        }
        enqueue_rpcs(outbound);

        for (auto& node : nodes_) {
            node.tick(outbound, tick_);
        }
        enqueue_rpcs(outbound);

        record_role_changes();
    }
}

bool ClusterSimulator::propose_to_leader(const std::string& command) {
    auto leader = current_leader();
    if (!leader.has_value()) {
        return false;
    }
    std::vector<RpcEnvelope> outbound;
    const bool ok = nodes_[static_cast<std::size_t>(*leader)].propose(command, outbound, tick_);
    enqueue_rpcs(outbound);
    return ok;
}

std::optional<int> ClusterSimulator::current_leader() const {
    int best_id = -1;
    std::uint64_t best_term = 0;
    for (const auto& node : nodes_) {
        if (node.is_alive() && node.role() == NodeRole::kLeader && node.current_term() >= best_term) {
            best_term = node.current_term();
            best_id = node.id();
        }
    }
    if (best_id == -1) {
        return std::nullopt;
    }
    return best_id;
}

void ClusterSimulator::partition_groups(const std::vector<int>& group_a, const std::vector<int>& group_b) {
    for (int a : group_a) {
        for (int b : group_b) {
            if (a >= 0 && a < cluster_size() && b >= 0 && b < cluster_size()) {
                link_up_[static_cast<std::size_t>(a)][static_cast<std::size_t>(b)] = false;
                link_up_[static_cast<std::size_t>(b)][static_cast<std::size_t>(a)] = false;
            }
        }
    }
    trace_.push_back(TraceEvent{tick_, -1, "partition", "Network partitioned", 0});
}

void ClusterSimulator::heal_partitions() {
    for (auto& row : link_up_) {
        std::fill(row.begin(), row.end(), true);
    }
    trace_.push_back(TraceEvent{tick_, -1, "heal", "Network healed", 0});
}

void ClusterSimulator::crash_node(int node_id) {
    if (node_id >= 0 && node_id < cluster_size()) {
        nodes_[static_cast<std::size_t>(node_id)].crash();
    }
}

void ClusterSimulator::restart_node(int node_id) {
    if (node_id >= 0 && node_id < cluster_size()) {
        nodes_[static_cast<std::size_t>(node_id)].restart();
        prev_commits_[static_cast<std::size_t>(node_id)] = 0;
    }
}

InvariantReport ClusterSimulator::check_invariants() {
    // 1. Election Safety: at most one leader per term across the entire run.
    for (const auto& node : nodes_) {
        if (node.is_alive() && node.role() == NodeRole::kLeader) {
            const std::uint64_t term = node.current_term();
            auto it = leaders_by_term_.find(term);
            if (it == leaders_by_term_.end()) {
                leaders_by_term_[term] = node.id();
            } else if (it->second != node.id()) {
                std::ostringstream oss;
                oss << "Election Safety violated in term " << term
                    << ": nodes " << it->second << " and " << node.id();
                return {false, oss.str()};
            }
        }
    }

    // 2. Log Matching Property across all pairs of alive nodes.
    for (std::size_t i = 0; i < nodes_.size(); ++i) {
        if (!nodes_[i].is_alive()) {
            continue;
        }
        for (std::size_t j = i + 1; j < nodes_.size(); ++j) {
            if (!nodes_[j].is_alive()) {
                continue;
            }
            const auto& la = nodes_[i].log();
            const auto& lb = nodes_[j].log();
            const std::size_t common = std::min(la.size(), lb.size());
            bool must_match = false;
            for (std::size_t k = common; k >= 1; --k) {
                const std::size_t idx = k - 1U;
                if (la[idx].term == lb[idx].term) {
                    must_match = true;
                    if (la[idx].command != lb[idx].command) {
                        return {false, "Log Matching command mismatch at index " + std::to_string(k)};
                    }
                } else if (must_match) {
                    return {false, "Log Matching prefix term mismatch at index " + std::to_string(k)};
                }
            }
        }
    }

    // 3. Committed Oracle + Leader Completeness.
    for (const auto& node : nodes_) {
        if (!node.is_alive()) {
            continue;
        }
        const std::uint64_t c_idx = node.commit_index();
        for (std::uint64_t idx = 1; idx <= c_idx; ++idx) {
            const auto& entry = node.log()[static_cast<std::size_t>(idx - 1U)];
            auto it = committed_oracle_.find(idx);
            if (it == committed_oracle_.end()) {
                committed_oracle_[idx] = entry;
            } else if (!(it->second == entry)) {
                return {false, "Committed entry mismatch at index " + std::to_string(idx)};
            }
        }
    }

    for (const auto& node : nodes_) {
        if (!node.is_alive() || node.role() != NodeRole::kLeader) {
            continue;
        }
        for (const auto& [idx, committed_entry] : committed_oracle_) {
            if (committed_entry.term <= node.current_term()) {
                if (idx > node.log().size() || !(node.log()[static_cast<std::size_t>(idx - 1U)] == committed_entry)) {
                    return {false, "Leader Completeness violated on leader " + std::to_string(node.id()) +
                                       " at index " + std::to_string(idx)};
                }
            }
        }
    }

    // 4. State Machine Safety across all alive nodes.
    for (std::size_t i = 0; i < nodes_.size(); ++i) {
        if (!nodes_[i].is_alive()) {
            continue;
        }
        for (std::size_t j = i + 1; j < nodes_.size(); ++j) {
            if (!nodes_[j].is_alive()) {
                continue;
            }
            const auto& ha = nodes_[i].state_machine().applied_history();
            const auto& hb = nodes_[j].state_machine().applied_history();
            const std::size_t common = std::min(ha.size(), hb.size());
            for (std::size_t k = 0; k < common; ++k) {
                if (ha[k] != hb[k]) {
                    return {false, "State Machine Safety violated at applied index " + std::to_string(k + 1U)};
                }
            }
        }
    }

    return {true, {}};
}

}  // namespace raft
