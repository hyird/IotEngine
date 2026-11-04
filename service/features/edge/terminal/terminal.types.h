#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

namespace service::edge::terminal_state {

enum class InputAckStatus { Pending,
                            Acknowledged,
                            OwnershipLost };

struct ConnectionIdentity final {
    std::string nodeId;
    std::uint64_t epoch{};
    std::size_t workerIndex{};
};

} // namespace service::edge::terminal_state
