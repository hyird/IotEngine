#pragma once

#include <cstdint>
#include <edge.pb.h>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include <ruvia/model_containers.h>
#include <ruvia/model_schema.h>

#include "service/features/configuration/configuration.types.h"

namespace service::edge {

RUVIA_MODEL(SnapshotCalculation, RUVIA_REQUIRED_FIELD(deviceId, ruvia::model_string), RUVIA_REQUIRED_FIELD(config, ruvia::model_string), RUVIA_REQUIRED_FIELD(sources, ruvia::model_array<ruvia::model_string>));
RUVIA_MODEL(SnapshotDocument, RUVIA_REQUIRED_FIELD(wires, ruvia::model_array<ruvia::model_string>), RUVIA_REQUIRED_FIELD(calculations, ruvia::model_array<SnapshotCalculation>), RUVIA_OPTIONAL_FIELD(references, ruvia::model_array<ruvia::model_string>));

// Events refer to immutable frames by revision and order retries by generation.
RUVIA_MODEL(
    SnapshotRequest,
    RUVIA_OPTIONAL_FIELD(actorId, ruvia::model_string),
    RUVIA_OPTIONAL_FIELD(manual, bool),
    RUVIA_OPTIONAL_FIELD(revision, std::uint64_t),
    RUVIA_OPTIONAL_FIELD(generation, std::int64_t),
    RUVIA_OPTIONAL_FIELD(covered, bool),
    RUVIA_OPTIONAL_FIELD(errorCode, std::int64_t)
);

// 样本入库需要的设备属性，随配置一起取得。
struct DeviceProfile final {
    std::string linkId;
    std::string deviceCode;
    std::string protocol;
    std::string storagePolicy{ "report" };
    std::int64_t onlineWindowMs{ 300000 };
    std::int64_t storageIntervalSeconds{ 0 };
};

// 节点某一时刻的业务配置。content 是业务内容的摘要，与版本号和生成时间无关，
// 内容相同的两份配置摘要相同。节点固件无法执行时 rejection 给出原因，content 和 items 为空。
struct NodeConfiguration final {
    std::string content;
    std::string rejection;
    std::vector<::iot::edge::v1::ConfigItem> items;
    std::map<std::string, service::configuration::DerivedConfiguration> calculations;
    std::map<std::string, DeviceProfile, std::less<>> devices;
    // 配置引用的设备、链路和协议模型。
    std::set<std::string, std::less<>> references;
};

// 发版判断始终使用数据库候选。候选不可用时，只有节点实际使用过的配置能恢复解码。
struct DecoderConfiguration final {
    NodeConfiguration candidate;
    std::optional<NodeConfiguration> applied{};
    bool declined{};

    [[nodiscard]] bool rejected() const noexcept { return declined || !candidate.rejection.empty(); }
};

// 已持久化的下发版本。wires 是逐字节重发的报文。
struct AcquisitionSnapshot final {
    std::uint64_t revision{};
    std::string digest;
    std::vector<std::string> wires;
    NodeConfiguration configuration;
};

} // namespace service::edge
