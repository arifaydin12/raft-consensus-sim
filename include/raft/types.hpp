#ifndef RAFT_TYPES_HPP
#define RAFT_TYPES_HPP

#include <cstdint>
#include <string>
#include <variant>
#include <vector>

namespace raft {

enum class NodeRole {
    kFollower,
    kCandidate,
    kLeader
};

inline const char* role_name(NodeRole role) {
    switch (role) {
        case NodeRole::kFollower: return "Follower";
        case NodeRole::kCandidate: return "Candidate";
        case NodeRole::kLeader: return "Leader";
    }
    return "Unknown";
}

struct LogEntry {
    std::uint64_t term = 0;
    std::string command;

    bool operator==(const LogEntry& other) const {
        return term == other.term && command == other.command;
    }
};

struct RequestVoteArgs {
    std::uint64_t term = 0;
    int candidate_id = -1;
    std::uint64_t last_log_index = 0;
    std::uint64_t last_log_term = 0;
};

struct RequestVoteReply {
    std::uint64_t term = 0;
    bool vote_granted = false;
};

struct AppendEntriesArgs {
    std::uint64_t term = 0;
    int leader_id = -1;
    std::uint64_t prev_log_index = 0;
    std::uint64_t prev_log_term = 0;
    std::vector<LogEntry> entries;
    std::uint64_t leader_commit = 0;
};

struct AppendEntriesReply {
    std::uint64_t term = 0;
    bool success = false;
    std::uint64_t match_index = 0;
    std::uint64_t conflict_index = 0;
    std::uint64_t conflict_term = 0;
};

using RpcPayload = std::variant<
    RequestVoteArgs,
    RequestVoteReply,
    AppendEntriesArgs,
    AppendEntriesReply>;

struct RpcEnvelope {
    int from = -1;
    int to = -1;
    std::uint64_t deliver_tick = 0;
    RpcPayload payload;
};

struct TraceEvent {
    std::uint64_t tick = 0;
    int node_id = -1;
    std::string kind;    // "role", "commit", "partition", "heal", "crash", "restart"
    std::string detail;
    std::uint64_t term = 0;
};

struct NodeConfig {
    int node_id = 0;
    int cluster_size = 3;
    std::uint64_t election_timeout_min = 12;
    std::uint64_t election_timeout_max = 24;
    std::uint64_t heartbeat_interval = 4;
};

}  // namespace raft

#endif  // RAFT_TYPES_HPP

