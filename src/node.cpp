#include "raft/node.hpp"

#include <algorithm>
#include <type_traits>

namespace raft {

RaftNode::RaftNode(NodeConfig config, std::uint32_t rng_seed)
    : config_(config),
      rng_(rng_seed),
      votes_received_(static_cast<std::size_t>(config.cluster_size), false),
      next_index_(static_cast<std::size_t>(config.cluster_size), 1),
      match_index_(static_cast<std::size_t>(config.cluster_size), 0) {
    reset_election_deadline();
}

std::uint64_t RaftNode::term_at(std::uint64_t index) const {
    if (index == 0 || index > log_.size()) {
        return 0;
    }
    return log_[static_cast<std::size_t>(index - 1U)].term;
}

void RaftNode::reset_election_deadline() {
    election_elapsed_ = 0;
    std::uniform_int_distribution<std::uint64_t> dist(
        config_.election_timeout_min,
        config_.election_timeout_max);
    election_deadline_ = dist(rng_);
}

void RaftNode::become_follower(std::uint64_t new_term) {
    if (new_term > current_term_) {
        current_term_ = new_term;
        voted_for_ = -1;
    }
    role_ = NodeRole::kFollower;
    std::fill(votes_received_.begin(), votes_received_.end(), false);
    reset_election_deadline();
}

void RaftNode::crash() {
    alive_ = false;
    role_ = NodeRole::kFollower;
    std::fill(votes_received_.begin(), votes_received_.end(), false);
}

void RaftNode::restart() {
    alive_ = true;
    role_ = NodeRole::kFollower;
    commit_index_ = 0;
    state_machine_ = KVStateMachine{};
    std::fill(votes_received_.begin(), votes_received_.end(), false);
    std::fill(next_index_.begin(), next_index_.end(), 1);
    std::fill(match_index_.begin(), match_index_.end(), 0);
    reset_election_deadline();
}

void RaftNode::tick(std::vector<RpcEnvelope>& out_rpcs, std::uint64_t current_tick) {
    if (!alive_) {
        return;
    }

    if (role_ == NodeRole::kLeader) {
        ++heartbeat_elapsed_;
        if (heartbeat_elapsed_ >= config_.heartbeat_interval) {
            heartbeat_elapsed_ = 0;
            broadcast_append_entries(out_rpcs, current_tick);
        }
        return;
    }

    ++election_elapsed_;
    if (election_elapsed_ >= election_deadline_) {
        start_election(out_rpcs, current_tick);
    }
}

void RaftNode::start_election(std::vector<RpcEnvelope>& out_rpcs, std::uint64_t current_tick) {
    ++current_term_;
    role_ = NodeRole::kCandidate;
    voted_for_ = config_.node_id;
    std::fill(votes_received_.begin(), votes_received_.end(), false);
    votes_received_[static_cast<std::size_t>(config_.node_id)] = true;
    reset_election_deadline();

    if (config_.cluster_size == 1) {
        role_ = NodeRole::kLeader;
        heartbeat_elapsed_ = 0;
        log_.push_back(LogEntry{current_term_, "NOOP"});
        std::fill(next_index_.begin(), next_index_.end(), log_.size() + 1U);
        std::fill(match_index_.begin(), match_index_.end(), 0);
        match_index_[static_cast<std::size_t>(config_.node_id)] = log_.size();
        advance_commit_index();
        return;
    }

    const std::uint64_t last_idx = log_.size();
    const std::uint64_t last_term = term_at(last_idx);

    for (int peer = 0; peer < config_.cluster_size; ++peer) {
        if (peer == config_.node_id) {
            continue;
        }
        RpcEnvelope env;
        env.from = config_.node_id;
        env.to = peer;
        env.deliver_tick = current_tick;
        env.payload = RequestVoteArgs{current_term_, config_.node_id, last_idx, last_term};
        out_rpcs.push_back(std::move(env));
    }
}

void RaftNode::broadcast_append_entries(std::vector<RpcEnvelope>& out_rpcs, std::uint64_t current_tick) {
    for (int peer = 0; peer < config_.cluster_size; ++peer) {
        if (peer == config_.node_id) {
            continue;
        }
        send_append_entries(peer, out_rpcs, current_tick);
    }
}

void RaftNode::send_append_entries(int peer_id, std::vector<RpcEnvelope>& out_rpcs, std::uint64_t current_tick) {
    const auto idx = static_cast<std::size_t>(peer_id);
    const std::uint64_t next_idx = std::max<std::uint64_t>(1, next_index_[idx]);
    const std::uint64_t prev_idx = next_idx - 1U;
    const std::uint64_t prev_term = term_at(prev_idx);

    AppendEntriesArgs args;
    args.term = current_term_;
    args.leader_id = config_.node_id;
    args.prev_log_index = prev_idx;
    args.prev_log_term = prev_term;
    args.leader_commit = commit_index_;

    if (next_idx <= log_.size()) {
        args.entries.insert(
            args.entries.end(),
            log_.begin() + static_cast<std::ptrdiff_t>(next_idx - 1U),
            log_.end());
    }

    RpcEnvelope env;
    env.from = config_.node_id;
    env.to = peer_id;
    env.deliver_tick = current_tick;
    env.payload = std::move(args);
    out_rpcs.push_back(std::move(env));
}

bool RaftNode::propose(std::string command, std::vector<RpcEnvelope>& out_rpcs, std::uint64_t current_tick) {
    if (!alive_ || role_ != NodeRole::kLeader) {
        return false;
    }
    log_.push_back(LogEntry{current_term_, std::move(command)});
    match_index_[static_cast<std::size_t>(config_.node_id)] = log_.size();
    next_index_[static_cast<std::size_t>(config_.node_id)] = log_.size() + 1U;

    if (config_.cluster_size == 1) {
        advance_commit_index();
    } else {
        heartbeat_elapsed_ = 0;
        broadcast_append_entries(out_rpcs, current_tick);
    }
    return true;
}

void RaftNode::on_receive(const RpcEnvelope& msg, std::vector<RpcEnvelope>& out_rpcs, std::uint64_t current_tick) {
    if (!alive_) {
        return;
    }
    std::visit(
        [&](const auto& payload) {
            using T = std::decay_t<decltype(payload)>;
            if constexpr (std::is_same_v<T, RequestVoteArgs>) {
                handle_request_vote(msg.from, payload, out_rpcs, current_tick);
            } else if constexpr (std::is_same_v<T, RequestVoteReply>) {
                handle_request_vote_reply(msg.from, payload, out_rpcs, current_tick);
            } else if constexpr (std::is_same_v<T, AppendEntriesArgs>) {
                handle_append_entries(msg.from, payload, out_rpcs, current_tick);
            } else if constexpr (std::is_same_v<T, AppendEntriesReply>) {
                handle_append_entries_reply(msg.from, payload, out_rpcs, current_tick);
            }
        },
        msg.payload);
}

void RaftNode::handle_request_vote(
    int from,
    const RequestVoteArgs& args,
    std::vector<RpcEnvelope>& out_rpcs,
    std::uint64_t current_tick) {

    if (args.term > current_term_) {
        become_follower(args.term);
    }

    RequestVoteReply reply;
    reply.term = current_term_;
    reply.vote_granted = false;

    if (args.term == current_term_) {
        const std::uint64_t my_last_idx = log_.size();
        const std::uint64_t my_last_term = term_at(my_last_idx);
        const bool up_to_date =
            (args.last_log_term > my_last_term) ||
            (args.last_log_term == my_last_term && args.last_log_index >= my_last_idx);

        if ((voted_for_ == -1 || voted_for_ == args.candidate_id) && up_to_date) {
            voted_for_ = args.candidate_id;
            reply.vote_granted = true;
            reset_election_deadline();
        }
    }

    RpcEnvelope env;
    env.from = config_.node_id;
    env.to = from;
    env.deliver_tick = current_tick;
    env.payload = reply;
    out_rpcs.push_back(std::move(env));
}

void RaftNode::handle_request_vote_reply(
    int from,
    const RequestVoteReply& reply,
    std::vector<RpcEnvelope>& out_rpcs,
    std::uint64_t current_tick) {

    if (reply.term > current_term_) {
        become_follower(reply.term);
        return;
    }
    if (role_ != NodeRole::kCandidate || reply.term != current_term_ || !reply.vote_granted) {
        return;
    }

    votes_received_[static_cast<std::size_t>(from)] = true;
    int granted_count = 0;
    for (bool v : votes_received_) {
        if (v) {
            ++granted_count;
        }
    }

    if (granted_count > config_.cluster_size / 2) {
        role_ = NodeRole::kLeader;
        heartbeat_elapsed_ = 0;
        // Commit a NOOP in current term (Raft Section 5.4.2 / Section 8).
        log_.push_back(LogEntry{current_term_, "NOOP"});
        std::fill(next_index_.begin(), next_index_.end(), log_.size() + 1U);
        std::fill(match_index_.begin(), match_index_.end(), 0);
        match_index_[static_cast<std::size_t>(config_.node_id)] = log_.size();
        broadcast_append_entries(out_rpcs, current_tick);
    }
}

void RaftNode::handle_append_entries(
    int from,
    const AppendEntriesArgs& args,
    std::vector<RpcEnvelope>& out_rpcs,
    std::uint64_t current_tick) {

    if (args.term > current_term_) {
        become_follower(args.term);
    }

    AppendEntriesReply reply;
    reply.term = current_term_;
    reply.success = false;

    if (args.term < current_term_) {
        RpcEnvelope env{config_.node_id, from, current_tick, reply};
        out_rpcs.push_back(std::move(env));
        return;
    }

    if (role_ != NodeRole::kFollower) {
        become_follower(args.term);
    } else {
        reset_election_deadline();
    }

    if (args.prev_log_index > log_.size()) {
        reply.conflict_index = log_.size() + 1U;
        reply.conflict_term = 0;
        out_rpcs.push_back(RpcEnvelope{config_.node_id, from, current_tick, reply});
        return;
    }

    if (args.prev_log_index > 0 && term_at(args.prev_log_index) != args.prev_log_term) {
        const std::uint64_t c_term = term_at(args.prev_log_index);
        std::uint64_t first_idx = args.prev_log_index;
        while (first_idx > 1 && term_at(first_idx - 1U) == c_term) {
            --first_idx;
        }
        reply.conflict_term = c_term;
        reply.conflict_index = first_idx;
        out_rpcs.push_back(RpcEnvelope{config_.node_id, from, current_tick, reply});
        return;
    }

    for (std::size_t i = 0; i < args.entries.size(); ++i) {
        const std::uint64_t target_idx_1 = args.prev_log_index + i + 1U;
        if (target_idx_1 <= log_.size()) {
            if (log_[target_idx_1 - 1U].term != args.entries[i].term) {
                log_.resize(target_idx_1 - 1U);
                for (std::size_t j = i; j < args.entries.size(); ++j) {
                    log_.push_back(args.entries[j]);
                }
                break;
            }
        } else {
            log_.push_back(args.entries[i]);
        }
    }

    const std::uint64_t last_verified = args.prev_log_index + args.entries.size();
    if (args.leader_commit > commit_index_) {
        commit_index_ = std::min(args.leader_commit, last_verified);
        apply_committed();
    }

    reply.success = true;
    reply.match_index = last_verified;
    out_rpcs.push_back(RpcEnvelope{config_.node_id, from, current_tick, reply});
}

void RaftNode::handle_append_entries_reply(
    int from,
    const AppendEntriesReply& reply,
    std::vector<RpcEnvelope>& out_rpcs,
    std::uint64_t current_tick) {

    if (reply.term > current_term_) {
        become_follower(reply.term);
        return;
    }
    if (role_ != NodeRole::kLeader || reply.term != current_term_) {
        return;
    }

    const auto idx = static_cast<std::size_t>(from);
    if (reply.success) {
        match_index_[idx] = std::max(match_index_[idx], reply.match_index);
        next_index_[idx] = match_index_[idx] + 1U;
        advance_commit_index();
        return;
    }

    if (reply.conflict_term != 0) {
        std::uint64_t found_last = 0;
        for (std::uint64_t k = log_.size(); k >= 1; --k) {
            if (log_[static_cast<std::size_t>(k - 1U)].term == reply.conflict_term) {
                found_last = k;
                break;
            }
        }
        next_index_[idx] = (found_last > 0) ? (found_last + 1U) : std::max<std::uint64_t>(1, reply.conflict_index);
    } else {
        next_index_[idx] = std::max<std::uint64_t>(1, reply.conflict_index);
    }

    send_append_entries(from, out_rpcs, current_tick);
}

void RaftNode::advance_commit_index() {
    for (std::uint64_t n = log_.size(); n > commit_index_; --n) {
        if (log_[static_cast<std::size_t>(n - 1U)].term != current_term_) {
            continue;
        }
        int replicated = 0;
        for (int peer = 0; peer < config_.cluster_size; ++peer) {
            if (match_index_[static_cast<std::size_t>(peer)] >= n) {
                ++replicated;
            }
        }
        if (replicated > config_.cluster_size / 2) {
            commit_index_ = n;
            apply_committed();
            break;
        }
    }
}

void RaftNode::apply_committed() {
    while (state_machine_.last_applied_index() < commit_index_) {
        const std::uint64_t next_apply = state_machine_.last_applied_index() + 1U;
        state_machine_.apply(next_apply, log_[static_cast<std::size_t>(next_apply - 1U)].command);
    }
}

}  // namespace raft

