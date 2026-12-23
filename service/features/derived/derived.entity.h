#pragma once

#include <span>
#include <string>
#include <string_view>

#include "service/utils/crypto.h"

namespace service::derived {

// Dynamic device/configuration keys and a CAS transition are not expressible by
// Redis ORM. The stored value is the complete bounded calculation state.
struct StateRecord final {
    static std::string key(std::string_view deviceId, std::string_view configuration, std::span<const std::string_view> sources = {}, std::string_view snapshotDigest = {}) {
        // 时间基准升级后不复用按接收时间保存的输入；原状态保留原有 TTL 自动回收。
        std::string identity = "event-time-v1:";
        if (sources.empty()) {
            identity += configuration;
        } else {
            identity += "device-sources-v1:" + std::to_string(configuration.size()) + ':' + std::string(configuration);
            for (const auto source : sources) {
                identity += ':' + std::to_string(source.size()) + ':' + std::string(source);
            }
        }
        if (!snapshotDigest.empty()) {
            identity += ":snapshot:" + std::string(snapshotDigest);
        }
        return "iot:derived:state:" + std::string(deviceId) + ':' + utils::sha256Hex(identity);
    }
};

} // namespace service::derived
