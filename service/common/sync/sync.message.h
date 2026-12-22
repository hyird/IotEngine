#pragma once

#include <string>
#include <string_view>

namespace service::message::sync {

inline std::string startupKey(std::string_view instance) {
    return "iot:v3:startup:sync:" + std::string(instance);
}

} // namespace service::message::sync
