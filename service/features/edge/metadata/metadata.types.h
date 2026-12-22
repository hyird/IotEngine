#pragma once

#include <cstdint>
#include <string>
#include <unordered_map>

namespace service::edge::metadata {

struct Device final {
    std::string linkId;
    std::string deviceCode;
    std::string protocol;
    std::string storagePolicy{ "report" };
    std::int64_t onlineWindowMs{ 300000 };
    std::int64_t storageIntervalSeconds{ 0 };
};

using NodeSnapshot = std::unordered_map<std::string, Device>;
using Catalog = std::unordered_map<std::string, NodeSnapshot>;

} // namespace service::edge::metadata
