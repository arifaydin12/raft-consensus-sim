#include "raft/simulator.hpp"
#include "raft/svg_trace.hpp"

#include <cassert>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>
#include <vector>

namespace {

void step_with_invariants(raft::ClusterSimulator& sim, std::uint64_t ticks) {
    for (std::uint64_t t = 0; t < ticks; ++t) {
        sim.step(1);
        const auto rep = sim.check_invariants();
        if (!rep.ok) {
            std::cerr << "Invariant violation at tick " << sim.current_tick()
                      << ": " << rep.violation << '\n';
            for (int i = 0; i < sim.cluster_size(); ++i) {
                const auto& n = sim.node(i);
                std::cerr << "  Node " << i << " role=" << raft::role_name(n.role())
                          << " term=" << n.current_term()
                          << " commit=" << n.commit_index()
                          << " log=[";
                for (const auto& e : n.log()) {
                    std::cerr << "(" << e.term << ":" << e.command << ") ";
                }
                std::cerr << "]\n";
            }
        }
        assert(rep.ok);
    }
}

void test_initial_election_and_single_leader_safety() {
    raft::ClusterSimulator sim(5, 101U);
    step_with_invariants(sim, 60);

    auto leader = sim.current_leader();
    assert(leader.has_value());

    int leader_count = 0;
    for (int i = 0; i < 5; ++i) {
        if (sim.node(i).role() == raft::NodeRole::kLeader) {
            ++leader_count;
        }
    }
    assert(leader_count == 1);
    assert(sim.node(*leader).current_term() >= 1);
}

void test_log_replication_and_kv_convergence() {
    raft::ClusterSimulator sim(5, 202U);
    step_with_invariants(sim, 50);

    assert(sim.propose_to_leader("SET alpha 10"));
    assert(sim.propose_to_leader("SET beta 20"));
    assert(sim.propose_to_leader("SET alpha 99"));
    assert(sim.propose_to_leader("DEL beta"));
    step_with_invariants(sim, 40);

    for (int i = 0; i < 5; ++i) {
        const auto& sm = sim.node(i).state_machine();
        assert(sm.get("alpha").has_value() && *sm.get("alpha") == "99");
        assert(!sm.get("beta").has_value());
    }
}

void test_split_brain_partition_and_majority_progress() {
    raft::ClusterSimulator sim(5, 303U);
    step_with_invariants(sim, 50);

    const auto old_leader = sim.current_leader();
    assert(old_leader.has_value());
    assert(sim.propose_to_leader("SET baseline committed"));
    step_with_invariants(sim, 25);

    std::vector<int> minority{*old_leader};
    std::vector<int> majority;
    for (int i = 0; i < 5; ++i) {
        if (i == *old_leader) continue;
        if (minority.size() < 2) {
            minority.push_back(i);
        } else {
            majority.push_back(i);
        }
    }

    sim.partition_groups(minority, majority);

    // Propose a write to the isolated old leader in the minority; it MUST NOT commit.
    assert(sim.node(*old_leader).role() == raft::NodeRole::kLeader);
    assert(sim.propose_to_leader("SET stale_key should_be_overwritten"));
    step_with_invariants(sim, 70);

    // Majority side should have elected a new leader with a higher term.
    int majority_leader = -1;
    for (int id : majority) {
        if (sim.node(id).role() == raft::NodeRole::kLeader) {
            majority_leader = id;
        }
    }
    assert(majority_leader != -1);
    assert(sim.node(majority_leader).current_term() > sim.node(*old_leader).current_term());

    // Minority nodes must never have committed stale_key.
    for (int id : minority) {
        assert(!sim.node(id).state_machine().get("stale_key").has_value());
    }

    // Majority commits new authoritative values.
    std::vector<raft::RpcEnvelope> dummy_rpcs;
    sim.propose_to_leader("SET epoch 2");
    step_with_invariants(sim, 30);

    // Heal partition and verify old leader steps down, discards uncommitted stale_key, and converges.
    sim.heal_partitions();
    step_with_invariants(sim, 60);

    for (int i = 0; i < 5; ++i) {
        const auto& sm = sim.node(i).state_machine();
        assert(sm.get("baseline").has_value() && *sm.get("baseline") == "committed");
        assert(sm.get("epoch").has_value() && *sm.get("epoch") == "2");
        assert(!sm.get("stale_key").has_value());
    }
}

void test_leader_crash_and_restart_catchup() {
    raft::ClusterSimulator sim(5, 404U);
    step_with_invariants(sim, 50);

    const auto first_leader = sim.current_leader();
    assert(first_leader.has_value());
    assert(sim.propose_to_leader("SET x 1"));
    step_with_invariants(sim, 25);

    sim.crash_node(*first_leader);
    step_with_invariants(sim, 60);

    const auto second_leader = sim.current_leader();
    assert(second_leader.has_value() && *second_leader != *first_leader);
    assert(sim.propose_to_leader("SET x 2"));
    assert(sim.propose_to_leader("SET y 42"));
    step_with_invariants(sim, 30);

    sim.restart_node(*first_leader);
    step_with_invariants(sim, 40);

    for (int i = 0; i < 5; ++i) {
        const auto& sm = sim.node(i).state_machine();
        assert(sm.get("x").has_value() && *sm.get("x") == "2");
        assert(sm.get("y").has_value() && *sm.get("y") == "42");
    }
}

void test_stale_candidate_rejected_by_up_to_date_log_rule() {
    raft::NodeConfig cfg;
    cfg.node_id = 1;
    cfg.cluster_size = 3;
    raft::RaftNode voter(cfg, 77U);

    // Give voter a committed/appended entry in term 2 via AppendEntries.
    std::vector<raft::RpcEnvelope> out;
    raft::AppendEntriesArgs ae;
    ae.term = 2;
    ae.leader_id = 0;
    ae.prev_log_index = 0;
    ae.prev_log_term = 0;
    ae.entries.push_back(raft::LogEntry{2, "SET k v"});
    ae.leader_commit = 1;
    voter.on_receive(raft::RpcEnvelope{0, 1, 1, ae}, out, 1);
    out.clear();

    // Candidate 2 with older log term (1 < 2) asks for vote in term 3 -> must be rejected!
    raft::RequestVoteArgs stale_rv{3, 2, 5, 1};
    voter.on_receive(raft::RpcEnvelope{2, 1, 2, stale_rv}, out, 2);
    assert(out.size() == 1);
    const auto& reply = std::get<raft::RequestVoteReply>(out[0].payload);
    assert(!reply.vote_granted);
    assert(reply.term == 3);
}

void test_packet_loss_and_chaos_fuzz_invariants() {
    for (std::uint32_t seed = 1000U; seed < 1010U; ++seed) {
        raft::NetworkConfig net;
        net.drop_probability = 0.15;
        net.min_delay = 1;
        net.max_delay = 4;

        raft::ClusterSimulator sim(5, seed, net);
        step_with_invariants(sim, 60);

        for (int round = 0; round < 6; ++round) {
            sim.propose_to_leader("SET k_" + std::to_string(round) + " " + std::to_string(seed + round));
            step_with_invariants(sim, 20);

            if (round == 2) {
                sim.partition_groups({0, 1}, {2, 3, 4});
                step_with_invariants(sim, 45);
                sim.propose_to_leader("SET during_part yes");
                step_with_invariants(sim, 25);
                sim.heal_partitions();
            } else if (round == 4) {
                if (auto ldr = sim.current_leader(); ldr.has_value()) {
                    sim.crash_node(*ldr);
                    step_with_invariants(sim, 45);
                    sim.restart_node(*ldr);
                }
            }
        }

        // Let cluster stabilize with reliable links and verify full convergence.
        sim.set_network_config(raft::NetworkConfig{0.0, 1, 2});
        step_with_invariants(sim, 60);

        const auto& ref_store = sim.node(0).state_machine().snapshot();
        for (int i = 1; i < 5; ++i) {
            assert(sim.node(i).state_machine().snapshot() == ref_store);
        }
    }
}

void test_svg_timeline_export() {
    raft::ClusterSimulator sim(5, 20261129U);
    step_with_invariants(sim, 40);
    auto ldr = sim.current_leader();
    assert(ldr.has_value());
    sim.partition_groups({*ldr}, {(*ldr + 1) % 5, (*ldr + 2) % 5, (*ldr + 3) % 5, (*ldr + 4) % 5});
    step_with_invariants(sim, 40);
    sim.heal_partitions();
    step_with_invariants(sim, 30);

    const auto svg_path = std::filesystem::temp_directory_path() / "raft_test_timeline.svg";
    std::filesystem::remove(svg_path);
    assert(raft::write_cluster_timeline_svg(sim, svg_path, "Test Timeline", "Sub"));

    std::ifstream in(svg_path);
    std::string content((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
    assert(content.find("<svg") != std::string::npos);
    assert(content.find("PARTITION") != std::string::npos);
    assert(content.find("HEAL") != std::string::npos);
    std::filesystem::remove(svg_path);
}

}  // namespace

int main() {
    test_initial_election_and_single_leader_safety();
    test_log_replication_and_kv_convergence();
    test_split_brain_partition_and_majority_progress();
    test_leader_crash_and_restart_catchup();
    test_stale_candidate_rejected_by_up_to_date_log_rule();
    test_packet_loss_and_chaos_fuzz_invariants();
    test_svg_timeline_export();
    std::cout << "All 7 Raft consensus & chaos invariant test suites passed.\n";
    return 0;
}
