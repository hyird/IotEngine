#pragma once

#include <chrono>
#include <cstddef>
#include <string>
#include <string_view>

namespace service::message::worker_metrics {

// One atomic, expiring entity per Worker; readers use the same wire columns.
inline constexpr char kSnapshotTable[] = "iot_worker_snapshot";
inline constexpr std::chrono::milliseconds kSnapshotTtl{ 15000 };

inline std::string snapshotId(std::size_t workerIndex, std::string_view instance) {
    return std::string(instance) + ":worker:" + std::to_string(workerIndex);
}

} // namespace service::message::worker_metrics
