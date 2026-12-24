#pragma once

#include <array>
#include <span>
#include <string>
#include <string_view>

#include <ruvia/db_executor.h>
#include <ruvia/task.h>

#include "service/common/collector/protocol_task.h"
#include "service/common/types/uuid.h"

namespace service::command {

class ResultProjector final {
  public:
    static constexpr std::array<std::string_view, 2> kAcceptingStatuses{ "DISPATCHING", "AWAITING_RESULT" };
    [[nodiscard]] static std::string_view collectorState(bool success, std::string_view reason) noexcept;
    static ruvia::task<std::string> project(ruvia::db_executor database, common::UuidV7State& uuidState, std::span<const message::CommandResult> messages);
};

} // namespace service::command
