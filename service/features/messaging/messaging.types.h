#pragma once

#include <cstddef>
#include <span>
#include <string_view>

#include "service/common/messaging/envelope.h"

namespace service::messaging::stream {

struct StreamPublication {
    std::string_view stream;
    std::span<const service::message::StreamField> fields;
    std::size_t maxLength = 0;
};

} // namespace service::messaging::stream
