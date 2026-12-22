#pragma once

#include <cstdint>
#include <map>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/crypto.h>

#include "service/features/edge/config_snapshot/config_snapshot.types.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/metadata/metadata.types.h"

namespace service::edge {

class ConfigSnapshotCodec final {
  public:
    using Snapshot = AcquisitionSnapshot;

    // 节点固件无法计算已配置的派生点（不支持派生点或公式函数级别不足）：整个配置被拒绝并记录原因，不降级下发。
    class DerivedFunctionsUnsupported final : public std::runtime_error {
      public:
        using std::runtime_error::runtime_error;
    };

    static bool snapshotMatches(const AcquisitionSnapshot& snapshot, const std::vector<pb::ConfigItem>& current, const std::map<std::string, service::configuration::DerivedConfiguration>& calculations);

    static metadata::NodeSnapshot snapshotCatalog(const AcquisitionSnapshot& snapshot);

    // Edge 保留停用对象，显式发送 enabled=false；所有协议参数均来自 configuration。
    // derivedFunctionLevel 为节点固件的公式函数级别（0 不支持派生点）；超出级别的派生点拒绝整个配置，不降级下发。
    static void appendConfiguredDevices(std::vector<pb::ConfigItem>& items, const std::vector<service::configuration::DeviceModel>& devices, unsigned derivedFunctionLevel, bool externalIoSupported = false, bool derivedOutputTypes = false);

    static std::string snapshotDocument(const Snapshot& snapshot);

    static Snapshot decodeSnapshot(std::string_view nodeId, std::uint64_t revision, std::string_view digest, std::string_view payload);

    static bool encodeItem(const pb::ConfigItem& item, std::string& output);

    static ruvia::sha256_digest itemDigest(std::string_view canonical);

    static void appendWire(std::vector<std::string>& output, const pb::Envelope& envelope);

  private:
    static pb::Protocol protocolValue(std::string_view value);
    static bool setUuid(std::string* field, std::string_view text);
};

} // namespace service::edge
