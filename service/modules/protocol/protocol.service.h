#pragma once

#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>

#include <ruvia/db_executor.h>
#include <ruvia/model_json.h>
#include <ruvia/task.h>

#include "service/common/collector/mqtt_report.h"
#include "service/common/telemetry/derived_point.h"
#include "service/middleware/request_context.h"
#include "service/modules/protocol/protocol.types.h"

namespace service::protocol {

class ProtocolService final {
  public:
    static constexpr std::string_view kStorageIntervalRetired = "配置不允许 storageInterval，请使用 storageIntervalSeconds";

    // 边缘链路设备的派生点超出所在节点固件公式函数级别（level 0：不支持派生点）的原因。
    struct EdgeDerivedGap {
        unsigned level;
        std::string message;
    };

    static void validateMqttDeviceValues(const common::MqttReportPort& mqtt, const ruvia::json_value& config, const ruvia::json_value& values);

    // 校验协议配置。complete 为 false 时是 PATCH 片段：只校验出现的字段，MQTT 在合并后整体校验。
    // 字段约束在 protocol.types.h 的各协议 Model；这里只保留 Model 无法声明的规则：需原文案的必填、
    // 已退役字段、json_value 数字字段（保留指数与字符串写法）以及跨字段规则。
    static void validateConfig(const common::MqttReportPort& mqtt, std::string_view protocol, const ruvia::json_value& config, bool complete);

    // 基础设置的采集、快读与存储时间字段：同一规则校验全部协议中出现的字段。
    // 适用范围由运行侧决定：设备自报协议（SL651、MQTT）不按 readInterval 轮询，快读只作用于轮询协议的写入回读。
    static void validateTiming(const ruvia::json_value& config);

    // 校验完整配置中的派生点与点位显示设置，返回是否配置了派生点。
    static bool validateDerivedPoints(const common::DerivedPointPort& derived, const ruvia::json_value& config, std::span<const ruvia::json_value> sources = {});

    // 设备全部派生点（设备型号、外部 IO 方案、设备级）对所在边缘节点的第一个超出级别原因；
    // 在设备写入后、提交前的同一事务内调用，非边缘链路设备为空。
    static ruvia::task<std::optional<EdgeDerivedGap>> deviceEdgeDerivedGap(const common::DerivedPointPort& derived, ruvia::db_transaction& transaction, std::string_view deviceId);

    static ruvia::task<void> requireExternalIoOutputs(
        ruvia::db_transaction& transaction,
        std::string_view nodeId,
        std::string_view deviceId,
        std::string_view schemeId,
        const ExternalIoConfig& model
    );

    static std::string_view externalIoModel(const ExternalIoConfig& config);

    // Historical IO schemes were authored for the sole supported ECM30 layout.
    // Expose that model explicitly while retaining unknown JSON fields and point IDs.
    static std::string externalIoConfigJson(std::string_view text);

    static ruvia::model_array<ExternalIoHardwareModel> externalIoModels();

    static void validateExternalIoCapability(const ExternalIoConfig& model, std::string_view nodeModel, const ruvia::json_value& capability);

    static ExpressionTestResult testExpression(const ExpressionTestBody& body);
    static ExpressionValidateResult validateExpression(const ExpressionValidateBody& body);
    static MqttPreviewResult previewMqtt(const common::MqttReportPort& mqtt, const common::DerivedPointPort& derived, const MqttPreviewBody& body);

    static ruvia::task<std::string> list(
        service::middleware::RequestContext& c,
        std::int64_t page,
        std::int64_t pageSize,
        std::optional<std::string_view> protocol
    );
    static ruvia::task<std::string> detail(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<std::string> options(service::middleware::RequestContext& c, std::string_view protocol, std::int64_t page, std::int64_t pageSize);
    static ruvia::task<void> create(service::middleware::RequestContext& c, const CreateProtocolBody& body);
    static ruvia::task<void> update(service::middleware::RequestContext& c, std::string_view id, const UpdateProtocolBody& body);
    static ruvia::task<void> createDlt645Point(service::middleware::RequestContext& c, std::string_view id, const CreateDlt645PointBody& body);
    static ruvia::task<void> remove(service::middleware::RequestContext& c, std::string_view id);
};

} // namespace service::protocol
