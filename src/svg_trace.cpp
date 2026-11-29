#include "raft/svg_trace.hpp"

#include <algorithm>
#include <fstream>
#include <iomanip>
#include <sstream>

namespace raft {

namespace {

std::string escape_xml(const std::string& s) {
    std::string out;
    out.reserve(s.size());
    for (char ch : s) {
        if (ch == '&') out += "&amp;";
        else if (ch == '<') out += "&lt;";
        else if (ch == '>') out += "&gt;";
        else if (ch == '"') out += "&quot;";
        else out += ch;
    }
    return out;
}

const char* state_fill_color(const NodeTickSnapshot& n) {
    if (!n.alive) return "#f85149";
    switch (n.role) {
        case NodeRole::kLeader: return "#3fb950";
        case NodeRole::kCandidate: return "#d29922";
        case NodeRole::kFollower: return "#30363d";
    }
    return "#30363d";
}

}  // namespace

bool write_cluster_timeline_svg(
    const ClusterSimulator& sim,
    const std::filesystem::path& output_path,
    const std::string& title,
    const std::string& subtitle) {

    const auto& history = sim.history();
    if (history.empty()) {
        return false;
    }

    std::error_code ec;
    if (output_path.has_parent_path()) {
        std::filesystem::create_directories(output_path.parent_path(), ec);
    }

    std::ofstream out(output_path, std::ios::trunc);
    if (!out.is_open()) {
        return false;
    }

    const int n_nodes = sim.cluster_size();
    const int width = 960;
    const int left_pad = 120;
    const int right_pad = 36;
    const int plot_w = width - left_pad - right_pad;
    const int row_h = 44;
    const int top_pad = 98;
    const int height = top_pad + n_nodes * row_h + 110;
    const std::size_t total_ticks = history.size();
    const double px_per_tick = static_cast<double>(plot_w) / static_cast<double>(total_ticks);

    out << "<svg xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 " << width << " " << height
        << "\" width=\"" << width << "\" height=\"" << height << "\" role=\"img\">\n";
    out << "  <rect x=\"0\" y=\"0\" width=\"" << width << "\" height=\"" << height
        << "\" rx=\"14\" fill=\"#0d1117\" stroke=\"#30363d\" stroke-width=\"1.5\"/>\n";
    out << "  <text x=\"36\" y=\"40\" fill=\"#f0f6fc\" font-family=\"-apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif\" font-size=\"20\" font-weight=\"700\">"
        << escape_xml(title) << "</text>\n";
    out << "  <text x=\"36\" y=\"63\" fill=\"#8b949e\" font-family=\"-apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif\" font-size=\"13\">"
        << escape_xml(subtitle) << "</text>\n";

    // Tick grid & axis labels.
    const int grid_bottom = top_pad + n_nodes * row_h;
    for (int step = 0; step <= 5; ++step) {
        const std::size_t tick_val = (total_ticks * static_cast<std::size_t>(step)) / 5U;
        const double x = left_pad + (static_cast<double>(plot_w) * step) / 5.0;
        out << "  <line x1=\"" << std::fixed << std::setprecision(1) << x << "\" y1=\"" << (top_pad - 12)
            << "\" x2=\"" << x << "\" y2=\"" << grid_bottom << "\" stroke=\"#21262d\" stroke-width=\"1\"/>\n";
        out << "  <text x=\"" << x << "\" y=\"" << (grid_bottom + 20)
            << "\" text-anchor=\"middle\" fill=\"#8b949e\" font-family=\"'SFMono-Regular', Consolas, monospace\" font-size=\"11\">t="
            << tick_val << "</text>\n";
    }

    // Node timeline strips (merge contiguous identical role+alive segments for crisp SVG).
    for (int node_id = 0; node_id < n_nodes; ++node_id) {
        const int y = top_pad + node_id * row_h;
        out << "  <text x=\"36\" y=\"" << (y + 21)
            << "\" fill=\"#e6edf3\" font-family=\"'SFMono-Regular', Consolas, monospace\" font-size=\"13\" font-weight=\"700\">Node "
            << node_id << "</text>\n";

        std::size_t seg_start = 0;
        while (seg_start < total_ticks) {
            const auto& first = history[seg_start].nodes[static_cast<std::size_t>(node_id)];
            std::size_t seg_end = seg_start + 1U;
            while (seg_end < total_ticks) {
                const auto& cur = history[seg_end].nodes[static_cast<std::size_t>(node_id)];
                if (cur.alive != first.alive || cur.role != first.role || cur.term != first.term) {
                    break;
                }
                ++seg_end;
            }
            const double x = left_pad + static_cast<double>(seg_start) * px_per_tick;
            const double w = std::max(1.5, static_cast<double>(seg_end - seg_start) * px_per_tick);
            out << "  <rect x=\"" << std::fixed << std::setprecision(2) << x << "\" y=\"" << (y + 4)
                << "\" width=\"" << w << "\" height=\"24\" rx=\"3\" fill=\"" << state_fill_color(first) << "\"/>\n";
            if (first.alive && first.role == NodeRole::kLeader && w > 38.0) {
                out << "  <text x=\"" << (x + w / 2.0) << "\" y=\"" << (y + 20)
                    << "\" text-anchor=\"middle\" fill=\"#0d1117\" font-family=\"'SFMono-Regular', Consolas, monospace\" font-size=\"10.5\" font-weight=\"700\">T"
                    << first.term << "</text>\n";
            }
            seg_start = seg_end;
        }
    }

    // Partition / Heal vertical markers from trace events.
    for (const auto& ev : sim.trace()) {
        if (ev.kind != "partition" && ev.kind != "heal") {
            continue;
        }
        const double x = left_pad + static_cast<double>(ev.tick) * px_per_tick;
        const char* color = (ev.kind == "partition") ? "#f85149" : "#58a6ff";
        const char* label = (ev.kind == "partition") ? "PARTITION" : "HEAL";
        out << "  <line x1=\"" << std::fixed << std::setprecision(1) << x << "\" y1=\"" << (top_pad - 14)
            << "\" x2=\"" << x << "\" y2=\"" << grid_bottom << "\" stroke=\"" << color
            << "\" stroke-width=\"2\" stroke-dasharray=\"4,3\"/>\n";
        out << "  <text x=\"" << (x + 4.0) << "\" y=\"" << (top_pad - 18) << "\" fill=\"" << color
            << "\" font-family=\"'SFMono-Regular', Consolas, monospace\" font-size=\"10.5\" font-weight=\"700\">"
            << label << "</text>\n";
    }

    // Legend & commit summary.
    const int leg_y = grid_bottom + 48;
    const struct { const char* color; const char* label; int x; } legend[] = {
        {"#3fb950", "Leader (with Term)", 36},
        {"#d29922", "Candidate", 200},
        {"#30363d", "Follower", 315},
        {"#f85149", "Crashed / Partition", 425},
    };
    for (const auto& item : legend) {
        out << "  <rect x=\"" << item.x << "\" y=\"" << leg_y << "\" width=\"14\" height=\"14\" rx=\"3\" fill=\"" << item.color << "\"/>\n";
        out << "  <text x=\"" << (item.x + 20) << "\" y=\"" << (leg_y + 11)
            << "\" fill=\"#c9d1d9\" font-family=\"-apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif\" font-size=\"12\">"
            << item.label << "</text>\n";
    }

    std::uint64_t max_commit = 0;
    for (int i = 0; i < n_nodes; ++i) {
        max_commit = std::max(max_commit, sim.node(i).commit_index());
    }
    out << "  <text x=\"924\" y=\"" << (leg_y + 11)
        << "\" text-anchor=\"end\" fill=\"#58a6ff\" font-family=\"'SFMono-Regular', Consolas, monospace\" font-size=\"12\" font-weight=\"700\">"
        << "committed=" << max_commit << " | rpcs=" << sim.rpcs_sent() << " (dropped=" << sim.rpcs_dropped() << ")</text>\n";

    out << "</svg>\n";
    return out.good();
}

}  // namespace raft

