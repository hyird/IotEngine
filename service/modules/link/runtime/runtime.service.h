#pragma once

#include <optional>
#include <string_view>

#include "service/common/collector/collector.port.h"
#include "service/modules/link/link.types.h"

namespace service::link {

class LinkRuntimeService final {
  public:
    static RuntimeDto describe(const common::CollectorLink& runtime, std::optional<std::string_view> targetId = std::nullopt);
};

} // namespace service::link
