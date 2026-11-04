#pragma once

#include <filesystem>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/web/dotenv.h>

#include "service/common/message.h"
#include "service/common/uuid.h"

namespace service::edge::config {

inline bool validPlatformId(std::string_view platformId) {
    std::uint8_t value[16]{};
    if (!service::common::uuidBytes(platformId, value)) {
        return false;
    }
    bool nonzero = false;
    for (const auto byte : value) {
        nonzero = nonzero || byte != 0;
    }
    if (!nonzero) {
        return false;
    }
    return true;
}

struct PlatformIdentity final {
    const std::string id;

    explicit PlatformIdentity(std::string value) : id(std::move(value)) {
        if (!validPlatformId(id)) {
            throw std::invalid_argument("EDGE_PLATFORM_ID is invalid");
        }
    }
};

struct Config final {
    std::string platformId;
    std::filesystem::path firmwareDirectory;

    static Config fromEnv(const ruvia::env& env) {
        Config config{
            std::string(env.get("EDGE_PLATFORM_ID").value_or(service::message::edge::kDefaultPlatformId)),
            std::filesystem::path(env.get("EDGE_FIRMWARE_DIR").value_or("firmware"))
        };
        if (!validPlatformId(config.platformId)) {
            throw std::invalid_argument("EDGE_PLATFORM_ID is invalid");
        }
        return config;
    }
};

} // namespace service::edge::config
