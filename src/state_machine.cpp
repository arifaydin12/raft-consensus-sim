#include "raft/state_machine.hpp"

#include <sstream>

namespace raft {

void KVStateMachine::apply(std::uint64_t index, const std::string& command) {
    if (index <= last_applied_) {
        return;
    }
    last_applied_ = index;
    applied_history_.push_back(command);

    std::istringstream iss(command);
    std::string op;
    if (!(iss >> op)) {
        return;
    }

    if (op == "SET") {
        std::string key;
        if (!(iss >> key)) {
            return;
        }
        std::string value;
        std::getline(iss, value);
        if (!value.empty() && value.front() == ' ') {
            value.erase(0, 1);
        }
        store_[std::move(key)] = std::move(value);
    } else if (op == "DEL") {
        std::string key;
        if (iss >> key) {
            store_.erase(key);
        }
    }
}

std::optional<std::string> KVStateMachine::get(const std::string& key) const {
    auto it = store_.find(key);
    if (it == store_.end()) {
        return std::nullopt;
    }
    return it->second;
}

}  // namespace raft

