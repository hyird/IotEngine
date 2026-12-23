#pragma once

#include <cstdint>
#include <map>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/crypto.h>
#include <ruvia/json_value.h>

#include "service/features/edge/config_snapshot/config_snapshot.types.h"
#include "service/features/edge/edge.protocol.h"

namespace service::edge {

class ConfigSnapshotCodec final {
  public:
    using Snapshot = AcquisitionSnapshot;

    // 节点固件无法执行已保存的配置：整个配置被拒绝并记录原因，不降级下发。
    class UnsupportedConfiguration final : public std::runtime_error {
      public:
        using std::runtime_error::runtime_error;
    };

    // 组装节点当前的业务配置；无法编码或固件不支持时在 rejection 给出原因。
    // capability 是节点能力 JSON，channels 是透传配置的 HEX 报文。
    static NodeConfiguration configuration(std::string_view capability, std::span<const std::string> channels, const std::vector<service::configuration::DeviceModel>& devices);

    // Edge 保留停用对象，显式发送 enabled=false；所有协议参数均来自 configuration。
    // derivedFunctionLevel 为节点固件的公式函数级别（0 不支持派生点）；超出级别的派生点拒绝整个配置，不降级下发。
    static void appendConfiguredDevices(std::vector<pb::ConfigItem>& items, const std::vector<service::configuration::DeviceModel>& devices, unsigned derivedFunctionLevel, bool externalIoSupported = false, bool derivedOutputTypes = false);

    static std::string snapshotDocument(const Snapshot& snapshot);

    static Snapshot decodeSnapshot(std::string_view nodeId, std::uint64_t revision, std::string_view digest, std::string content, std::string_view payload);

    static bool encodeItem(const pb::ConfigItem& item, std::string& output);

    static ruvia::sha256_digest itemDigest(std::string_view canonical);

    static std::string encodeWire(const pb::Envelope& envelope);

    static std::int64_t onlineWindowMilliseconds(std::int64_t seconds) noexcept;

    // 缺省或无效为 0（不限），协议校验与数据库约束保证合法值。
    static std::int64_t storageIntervalSeconds(std::string_view field);
    static std::int64_t storageIntervalSeconds(const ruvia::json_value& config);

  private:
    static std::string contentDigest(const NodeConfiguration& configuration);
    static void requireSupport(std::string_view capability, const std::vector<pb::ConfigItem>& items);
    static std::map<std::string, DeviceProfile, std::less<>> deviceProfiles(const NodeConfiguration& configuration);
    static pb::Protocol protocolValue(std::string_view value);
    static bool setUuid(std::string* field, std::string_view text);
};

} // namespace service::edge
