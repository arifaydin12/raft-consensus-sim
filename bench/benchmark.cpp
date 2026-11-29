#include "raft/simulator.hpp"

#include <chrono>
#include <iomanip>
#include <iostream>
#include <numeric>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

void run_cluster_bench(int nodes, double drop_rate) {
    raft::NetworkConfig net{drop_rate, 1, 2};
    raft::ClusterSimulator sim(nodes, 777U + static_cast<std::uint32_t>(nodes), net);

    const auto t0 = Clock::now();
    std::uint64_t election_ticks = 0;
    while (!sim.current_leader().has_value() && election_ticks < 200) {
        sim.step(1);
        ++election_ticks;
    }

    constexpr int kProposals = 200;
    int proposed = 0;
    for (int i = 0; i < kProposals; ++i) {
        if (sim.propose_to_leader("SET k_" + std::to_string(i) + " v_" + std::to_string(i))) {
            ++proposed;
        }
        sim.step(2);
    }
    sim.step(40);
    const auto t1 = Clock::now();

    const double elapsed_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    const auto inv = sim.check_invariants();
    const int ldr = sim.current_leader().value_or(0);
    const std::uint64_t committed = sim.node(ldr).commit_index();

    std::cout << std::left << std::setw(2) << nodes << "-node | drop="
              << std::setw(4) << std::fixed << std::setprecision(0) << (drop_rate * 100.0) << "% | "
              << "election=" << std::setw(3) << election_ticks << " ticks | "
              << "committed=" << std::setw(3) << committed << "/" << proposed << " | "
              << "rpcs=" << std::setw(5) << sim.rpcs_sent() << " | "
              << "sim_wall=" << std::setw(6) << std::setprecision(2) << elapsed_ms << " ms | "
              << "safety=" << (inv.ok ? "OK" : "FAIL") << '\n';
}

}  // namespace

int main() {
    std::cout << "=== raft-consensus-sim Benchmark ===\n";
    run_cluster_bench(3, 0.00);
    run_cluster_bench(5, 0.00);
    run_cluster_bench(7, 0.00);
    run_cluster_bench(5, 0.10);
    run_cluster_bench(5, 0.25);
    return 0;
}

