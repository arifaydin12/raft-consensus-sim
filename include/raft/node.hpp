#ifndef RAFT_NODE_HPP
#define RAFT_NODE_HPP

#include "raft/state_machine.hpp"
#include "raft/types.hpp"

#include <cstdint>
#include <random>
#include <string>
#include <vector>

namespace raft {

/**
 * Pure Raft consensus state machine for a single cluster node.
 * Produces outbound RPC envelopes without performing blocking I/O,
 * enabling deterministic fault-injection simulation and invariant checking.
 */
class RaftNode {
public:
    RaftNode(NodeConfig config, std::uint32_t rng_seed);

    void tick(std::vector<RpcEnvelope>& out_rpcs, std::uint64_t current_tick);
    void on_receive(const RpcEnvelope& msg, std::vector<RpcEnvelope>& out_rpcs, std::uint64_t current_tick);

    bool propose(std::string command, std::vector<RpcEnvelope>& out_rpcs, std::uint64_t current_tick);
    void crash();
    void restart();

    int id() const { return config_.node_id; }
    bool is_alive() const { return alive_; }
    NodeRole role() const { return role_; }
    std::uint64_t current_term() const { return current_term_; }
    int voted_for() const { return voted_for_; }
    std::uint64_t commit_index() const { return commit_index_; }
    std::uint64_t last_applied() const { return state_machine_.last_applied_index(); }
    const std::vector<LogEntry>& log() const { return log_; }
    const KVStateMachine& state_machine() const { return state_machine_; }
    std::uint64_t term_at(std::uint64_t index) const;

private:
    void become_follower(std::uint64_t new_term);
    void start_election(std::vector<RpcEnvelope>& out_rpcs, std::uint64_t current_tick);
    void broadcast_append_entries(std::vector<RpcEnvelope>& out_rpcs, std::uint64_t current_tick);
    void send_append_entries(int peer_id, std::vector<RpcEnvelope>& out_rpcs, std::uint64_t current_tick);
    void advance_commit_index();
    void apply_committed();
    void reset_election_deadline();

    void handle_request_vote(int from, const RequestVoteArgs& args, std::vector<RpcEnvelope>& out_rpcs, std::uint64_t current_tick);
    void handle_request_vote_reply(int from, const RequestVoteReply& reply, std::vector<RpcEnvelope>& out_rpcs, std::uint64_t current_tick);
    void handle_append_entries(int from, const AppendEntriesArgs& args, std::vector<RpcEnvelope>& out_rpcs, std::uint64_t current_tick);
    void handle_append_entries_reply(int from, const AppendEntriesReply& reply, std::vector<RpcEnvelope>& out_rpcs, std::uint64_t current_tick);

    NodeConfig config_;
    std::mt19937 rng_;

    // Persistent Raft state (preserved across crash/restart).
    std::uint64_t current_term_ = 0;
    int voted_for_ = -1;
    std::vector<LogEntry> log_;  // 1-indexed logically via term_at(index).

    // Volatile Raft state (reset on crash/restart).
    bool alive_ = true;
    NodeRole role_ = NodeRole::kFollower;
    std::uint64_t commit_index_ = 0;
    KVStateMachine state_machine_;

    std::uint64_t election_elapsed_ = 0;
    std::uint64_t election_deadline_ = 16;
    std::uint64_t heartbeat_elapsed_ = 0;
    std::vector<bool> votes_received_;

    // Leader-only volatile tracking.
    std::vector<std::uint64_t> next_index_;
    std::vector<std::uint64_t> match_index_;
};

}  // namespace raft

#endif  // RAFT_NODE_HPP

