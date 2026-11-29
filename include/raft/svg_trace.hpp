#ifndef RAFT_SVG_TRACE_HPP
#define RAFT_SVG_TRACE_HPP

#include "raft/simulator.hpp"

#include <filesystem>
#include <string>

namespace raft {

/**
 * Renders a cluster timeline SVG directly from observed ClusterSimulator history
 * showing node roles (Follower, Candidate, Leader, Crashed), term changes,
 * commit progress, and partition/recovery events.
 */
bool write_cluster_timeline_svg(
    const ClusterSimulator& sim,
    const std::filesystem::path& output_path,
    const std::string& title,
    const std::string& subtitle);

}  // namespace raft

#endif  // RAFT_SVG_TRACE_HPP

