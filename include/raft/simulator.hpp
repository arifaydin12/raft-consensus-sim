#ifndef RAFT_SIMULATOR_HPP
#define RAFT_SIMULATOR_HPP

#include "raft/node.hpp"
#include "raft/types.hpp"

#include <cstdint>
#include <map>
#include <optional>
#include <random>
#include <string>
#include <vector>

namespace raft {

struct NetworkConfig {
    double drop_probability = 0.0;
    std::uint64_t min_delay = 1;
    std::uint64_t max_delay = 2;
};

struct NodeTickSnapshot {
    int node_id = 0;
    bool alive = true;
    NodeRole role = NodeRole::kFollower;
    std::uint64_t term = 0;
    std::uint64_t commit_index = 0;
    std::uint64_t log_size = 0;
};

struct TickSnapshot {
    std::uint64_t tick = 0;
    std::vector<NodeTickSnapshot> nodes;
};

struct InvariantReport {
    bool ok = true;
    std::string violation;
};

/**
 * Deterministic discrete-tick Raft cluster simulator with fault injection
 * (network partitions, packet drops, variable latency, node crashes/restarts)
 * and continuous verification of Raft's four core safety invariants.
 */
class ClusterSimulator {
public:
    ClusterSimulator(int cluster_size, std::uint32_t seed, NetworkConfig net = {});

    void step(std::uint64_t ticks = 1);
    bool propose_to_leader(const std::string& command);
    std::optional<int> current_leader() const;

    void set_network_config(NetworkConfig net) { net_ = net; }
    void partition_groups(const std::vector<int>& group_a, const std::vector<int>& group_b);
    void heal_partitions();
    void crash_node(int node_id);
    void restart_node(int node_id);

    InvariantReport check_invariants();

    std::uint64_t current_tick() const { return tick_; }
    int cluster_size() const { return static_cast<int>(nodes_.size()); }
    const RaftNode& node(int id) const { return nodes_.at(static_cast<std::size_t>(id)); }
    const std::vector<TraceEvent>& trace() const { return trace_; }
    const std::vector<TickSnapshot>& history() const { return history_; }
    std::uint64_t rpcs_sent() const { return rpcs_sent_; }
    std::uint64_t rpcs_dropped() const { return rpcs_dropped_; }

private:
    bool can_deliver(int from, int to) const;
    void enqueue_rpcs(std::vector<RpcEnvelope>& outbound);
    void record_role_changes();

    std::vector<RaftNode> nodes_;
    std::vector<NodeRole> prev_roles_;
    std::vector<bool> prev_alive_;
    std::vector<std::uint64_t> prev_commits_;

    std::vector<std::vector<bool>> link_up_;
    std::vector<RpcEnvelope> in_flight_;
    NetworkConfig net_;
    std::mt19937 rng_;
    std::uint64_t tick_ = 0;
    std::uint64_t rpcs_sent_ = 0;
    std::uint64_t rpcs_dropped_ = 0;

    // Historical safety tracking across all ticks.
    std::map<std::uint64_t, int> leaders_by_term_;
    std::map<std::uint64_t, LogEntry> committed_oracle_;
    std::vector<TraceEvent> trace_;
    std::vector<TickSnapshot> history_;
};

}  // namespace raft

#endif  // RAFT_SIMULATOR_HPP

