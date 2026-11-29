#include "raft/simulator.hpp"
#include "raft/svg_trace.hpp"

#include <iostream>
#include <string>
#include <vector>

namespace {

void print_usage() {
    std::cout
        << "raft_sim — Deterministic Raft Consensus & Fault-Injection Simulator\n"
        << "Usage:\n"
        << "  raft_sim [--scenario split-brain|leader-crash|packet-loss] [--nodes N] [--seed S] [--svg path]\n";
}

bool step_and_check(raft::ClusterSimulator& sim, std::uint64_t ticks) {
    for (std::uint64_t t = 0; t < ticks; ++t) {
        sim.step(1);
        const auto inv = sim.check_invariants();
        if (!inv.ok) {
            std::cerr << "SAFETY VIOLATION at tick " << sim.current_tick() << ": " << inv.violation << '\n';
            return false;
        }
    }
    return true;
}

}  // namespace

int main(int argc, char** argv) {
    std::string scenario = "split-brain";
    int nodes = 5;
    std::uint32_t seed = 20261129U;
    std::string svg_path;

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        if (arg == "--help" || arg == "-h") {
            print_usage();
            return 0;
        }
        if (arg == "--scenario" && i + 1 < argc) {
            scenario = argv[++i];
        } else if (arg == "--nodes" && i + 1 < argc) {
            nodes = std::stoi(argv[++i]);
        } else if (arg == "--seed" && i + 1 < argc) {
            seed = static_cast<std::uint32_t>(std::stoul(argv[++i]));
        } else if (arg == "--svg" && i + 1 < argc) {
            svg_path = argv[++i];
        }
    }

    raft::NetworkConfig net;
    if (scenario == "packet-loss") {
        net.drop_probability = 0.20;
        net.min_delay = 1;
        net.max_delay = 3;
    }

    raft::ClusterSimulator sim(nodes, seed, net);
    if (!step_and_check(sim, 45)) return 1;

    const auto initial_leader = sim.current_leader();
    if (!initial_leader.has_value()) {
        std::cerr << "Failed to elect initial leader.\n";
        return 1;
    }
    sim.propose_to_leader("SET cluster_status healthy");
    sim.propose_to_leader("SET epoch 1");
    if (!step_and_check(sim, 25)) return 1;

    if (scenario == "split-brain") {
        std::vector<int> minority{*initial_leader};
        std::vector<int> majority;
        for (int i = 0; i < nodes; ++i) {
            if (i == *initial_leader) continue;
            if (static_cast<int>(minority.size()) < nodes / 2) {
                minority.push_back(i);
            } else {
                majority.push_back(i);
            }
        }
        sim.partition_groups(minority, majority);
        // Propose conflicting write to partitioned minority (must NOT commit).
        sim.propose_to_leader("SET split_brain stale_minority");
        if (!step_and_check(sim, 55)) return 1;

        // Propose authoritative writes to the majority's newly elected leader.
        sim.propose_to_leader("SET epoch 2");
        sim.propose_to_leader("SET recovered true");
        if (!step_and_check(sim, 35)) return 1;

        sim.heal_partitions();
        if (!step_and_check(sim, 45)) return 1;
    } else if (scenario == "leader-crash") {
        sim.crash_node(*initial_leader);
        if (!step_and_check(sim, 45)) return 1;
        sim.propose_to_leader("SET failover ok");
        if (!step_and_check(sim, 25)) return 1;
        sim.restart_node(*initial_leader);
        if (!step_and_check(sim, 35)) return 1;
    } else if (scenario == "packet-loss") {
        for (int k = 0; k < 6; ++k) {
            sim.propose_to_leader("SET pkt_" + std::to_string(k) + " v" + std::to_string(k));
            if (!step_and_check(sim, 15)) return 1;
        }
        sim.set_network_config(raft::NetworkConfig{0.0, 1, 2});
        if (!step_and_check(sim, 35)) return 1;
    } else {
        std::cerr << "Unknown scenario: " << scenario << '\n';
        return 1;
    }

    std::cout << "Scenario '" << scenario << "' completed (" << sim.current_tick()
              << " ticks, " << sim.rpcs_sent() << " RPCs sent, "
              << sim.rpcs_dropped() << " dropped). All 4 Raft invariants verified.\n";

    for (int i = 0; i < nodes; ++i) {
        const auto& n = sim.node(i);
        std::cout << "  Node " << i << ": " << (n.is_alive() ? raft::role_name(n.role()) : "Crashed")
                  << " term=" << n.current_term()
                  << " log=" << n.log().size()
                  << " commit=" << n.commit_index()
                  << " applied=" << n.last_applied() << '\n';
    }

    if (!svg_path.empty()) {
        const std::string title = "raft-consensus-sim — 5-Node Split-Brain Partition & Recovery Trace";
        const std::string sub = "Generated directly by ClusterSimulator (" + scenario +
                                ", seed=" + std::to_string(seed) + ") with per-tick invariant checking";
        if (!raft::write_cluster_timeline_svg(sim, svg_path, title, sub)) {
            std::cerr << "Failed to write SVG to " << svg_path << '\n';
            return 1;
        }
        std::cout << "Exported timeline SVG to " << svg_path << '\n';
    }

    return 0;
}

