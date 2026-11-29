#ifndef RAFT_STATE_MACHINE_HPP
#define RAFT_STATE_MACHINE_HPP

#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

namespace raft {

/**
 * Deterministic replicated Key-Value state machine.
 * Supported commands:
 *   SET <key> <value>
 *   DEL <key>
 *   NOOP
 */
class KVStateMachine {
public:
    void apply(std::uint64_t index, const std::string& command);

    std::optional<std::string> get(const std::string& key) const;
    std::uint64_t last_applied_index() const { return last_applied_; }
    const std::vector<std::string>& applied_history() const { return applied_history_; }
    const std::unordered_map<std::string, std::string>& snapshot() const { return store_; }

private:
    std::uint64_t last_applied_ = 0;
    std::unordered_map<std::string, std::string> store_;
    std::vector<std::string> applied_history_;
};

}  // namespace raft

#endif  // RAFT_STATE_MACHINE_HPP

