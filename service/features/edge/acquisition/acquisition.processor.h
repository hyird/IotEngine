#pragma once

#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/context.h>
#include <ruvia/function_ref.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/common/telemetry/parsed.message.h"
#include "service/features/collector/collector.types.h"
#include "service/features/edge/config_snapshot/config_snapshot.types.h"
#include "service/features/edge/edge.protocol.h"

namespace service::edge::acquisition {

// 记录内容本身无效，重传也不会成功。数据库和 Redis 故障不使用该类型。
class InvalidTelemetry final : public std::runtime_error {
  public:
    using std::runtime_error::runtime_error;
};

// 分片上传暂存在 Redis，全部到齐才合并成一条记录，记录提交后才回收。
class TelemetryUploads final {
  public:
    static std::string key(std::string_view nodeId, const pb::TelemetryRecord& record);
    // 分片未齐或已有终态回执时返回空。
    static ruvia::task<std::vector<pb::TelemetryRecord>> store(const ruvia::redis_executor& redis, std::string_view key, const pb::TelemetryRecord& record);
    static pb::TelemetryRecord assemble(const std::vector<pb::TelemetryRecord>& parts);

    enum class Outcome { Committed,
                         Discarded };
    static ruvia::task<void> finish(const ruvia::redis_executor& redis, std::string_view key, Outcome outcome);
};

// 按一份不可变配置解码样本。设备的解码定义、外部 IO 绑定和派生计划首次用到时编译，之后复用。
class SampleDecoder final {
  public:
    SampleDecoder(NodeConfiguration configuration, std::string digest);

    [[nodiscard]] const NodeConfiguration& configuration() const noexcept { return configuration_; }

    [[nodiscard]] const std::string& digest() const noexcept { return digest_; }

    // 配置不含该设备时返回空，记录与配置不符时抛出。
    [[nodiscard]] std::optional<message::ParsedDeviceMessage> decode(std::string_view nodeId, std::int64_t receivedAtMs, const pb::TelemetryRecord& record);

  private:
    struct ExternalIoPoint final {
        const pb::ExternalIoPointConfig& config;
        std::string unit;
    };

    struct ExternalIo final {
        std::string storagePolicy;
        std::int64_t storageIntervalSeconds{};
        std::map<std::string, ExternalIoPoint, std::less<>> points;
    };

    struct Compiled final {
        std::optional<collector::DeviceDefinition> definition;
        std::optional<ExternalIo> externalIo;
        std::optional<message::CalculationPlan> plan;
    };

    [[nodiscard]] ExternalIo compileExternalIo(const std::string& deviceId, const DeviceProfile& profile) const;
    [[nodiscard]] static message::ReportPtr externalIoValues(const ExternalIo& io, const pb::TelemetryRecord& record);

    NodeConfiguration configuration_;
    std::string digest_;
    std::map<std::string, Compiled, std::less<>> devices_;
};

// 一个节点会话的解码状态，只在接入 Worker 上随会话存在。样本按自带摘要的配置解码；
// 该配置与当前配置内容不同时只补历史。
class NodeAcquisition final {
  public:
    NodeAcquisition(std::string nodeId, std::uint64_t sessionEpoch) : nodeId_(std::move(nodeId)), sessionEpoch_(sessionEpoch) {}

    [[nodiscard]] const std::string& nodeId() const noexcept { return nodeId_; }

    [[nodiscard]] std::uint64_t sessionEpoch() const noexcept { return sessionEpoch_; }

    [[nodiscard]] bool hasDecoder() const noexcept { return current_.has_value(); }

    [[nodiscard]] const NodeConfiguration& configuration() const { return current_.value().configuration(); }

    [[nodiscard]] const NodeConfiguration& candidate() const { return rejected_ ? *rejected_ : configuration(); }

    using References = std::set<std::string, std::less<>>;
    [[nodiscard]] const References& references() const;

    // 下次使用前重新读取当前配置。
    void invalidate() noexcept { ++changes_; }

    // ids 是发生变化的对象，为空表示范围未知。新增设备不在已知引用中，由随后的配置下发触发重读。
    void invalidate(std::span<const std::string_view> ids);

    [[nodiscard]] bool stale() const noexcept { return (!current_ && !rejected_) || loaded_ != changes_; }

    [[nodiscard]] std::uint64_t changes() const noexcept { return changes_; }

    // 读前代次与目录中的引用同时有效，才能在接入 Worker 发布。
    void adopt(DecoderConfiguration update, std::uint64_t changes, ruvia::function_ref<bool(const References&)> index = {});
    void adopt(AcquisitionSnapshot snapshot);

    [[nodiscard]] SampleDecoder* snapshot(std::string_view digest);

    [[nodiscard]] std::optional<message::ParsedDeviceMessage> decode(std::int64_t receivedAtMs, const pb::TelemetryRecord& record);

  private:
    static constexpr std::size_t kSnapshots = 4;

    std::string nodeId_;
    std::uint64_t sessionEpoch_;
    std::optional<SampleDecoder> current_;
    std::optional<NodeConfiguration> rejected_;
    std::deque<SampleDecoder> snapshots_;
    std::uint64_t changes_{};
    std::uint64_t loaded_{};
};

// 按需读取 NodeAcquisition 缺少的配置。
class AcquisitionProcessor final {
  public:
    static ruvia::task<void> refresh(ruvia::upgraded_context& context, NodeAcquisition& node);
    // 当前配置中的设备；不存在时返回空指针。指针在下次读取配置前有效。
    static ruvia::task<const DeviceProfile*> device(ruvia::upgraded_context& context, NodeAcquisition& node, std::string_view deviceId);
    static ruvia::task<message::ParsedDeviceMessage> decode(ruvia::upgraded_context& context, NodeAcquisition& node, std::int64_t receivedAtMs, const pb::TelemetryRecord& record);
};

} // namespace service::edge::acquisition
