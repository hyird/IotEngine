#include "service/modules/protocol/validation/validation.service.h"

#include <optional>
#include <set>
#include <string_view>

#include "service/modules/protocol/external_io/external_io.service.h"
#include "service/modules/protocol/mqtt/report.internal.h"
#include "service/modules/protocol/protocol.types.h"
#include "service/modules/protocol/validation/model.internal.h"
#include "service/modules/protocol/validation/validation.internal.h"

namespace service::protocol {

namespace internal {

namespace {

constexpr std::string_view kStorageIntervalRetired = "配置不允许 storageInterval，请使用 storageIntervalSeconds";

RUVIA_MODEL(RetiredPointConversion, RUVIA_OPTIONAL_FIELD(scale, ruvia::json_value, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(offset, ruvia::json_value, RUVIA_NULLABLE));

// 非数组或非对象元素由所属协议判断；退役字段即使为 null 也不允许。
void validateNativePoints(const std::optional<ruvia::json_value>& points) {
    if (!points) {
        return;
    }
    (void)points->for_each_element([](const ruvia::json_value& point) {
        if (point.is_object()) {
            const auto fields = ruvia::from_json<RetiredPointConversion>(point);
            if (!fields || fields->is_present<"scale">() || fields->is_present<"offset">()) {
                fail("原生点位不支持倍率和偏移，请使用派生值表达式");
            }
        }
        return true;
    });
}

void validateDeviceParameterDefinitions(const ruvia::model_array<DeviceParameterDefinition>& definitions) {
    if (definitions.size() > 256) {
        fail("最多定义 256 个固有属性");
    }
    std::set<std::string_view> names;
    for (const auto& definition : definitions) {
        const auto name = definition.get<"name">().view(), type = definition.get<"dataType">().view();
        if (!isValidDeviceParameterName(name) || !names.emplace(name).second) {
            fail("固有属性名须唯一且为 1–100 字节，不能有首尾空格");
        }
        if (type != "STRING" && type != "DOUBLE" && type != "BOOL" && type != "JSON") {
            fail("固有属性类型无效");
        }
    }
}

// 基础设置的采集、快读与存储时间字段：同一规则校验全部协议中出现的字段。
// 适用范围由运行侧决定：设备自报协议（SL651、MQTT）不按 readInterval 轮询，快读只作用于轮询协议的写入回读。
void validateTiming(const ruvia::json_value& config) {
    constexpr std::string_view readInterval = "采集间隔 readInterval 须为 1-3600 秒整数";
    constexpr std::string_view fastReadDuration = "写入后快读时长 commandFastReadDuration 须为 0-3600 秒整数";
    constexpr std::string_view fastReadInterval = "快读间隔 commandFastReadInterval 须为 1-3600 秒整数";
    constexpr std::string_view storageInterval = "存储间隔 storageIntervalSeconds 须为 0-86400 秒整数";
    const auto typed = parseConfig<ProtocolTimingConfig>(config, { { "readInterval", readInterval }, { "commandFastReadDuration", fastReadDuration }, { "commandFastReadInterval", fastReadInterval }, { "storageIntervalSeconds", storageInterval } }, "config 必须是对象");
    if (!numberValid(typed.get<"readInterval">(), kReadInterval)) {
        fail(readInterval);
    }
    if (!numberValid(typed.get<"commandFastReadDuration">(), kCommandFastReadDuration)) {
        fail(fastReadDuration);
    }
    if (!numberValid(typed.get<"commandFastReadInterval">(), kCommandFastReadInterval)) {
        fail(fastReadInterval);
    }
    if (!numberValid(typed.get<"storageIntervalSeconds">(), kStorageIntervalSeconds)) {
        fail(storageInterval);
    }
}

} // namespace

void validateCommonFields(const ruvia::json_value& config, bool complete) {
    if (!config.is_object()) {
        fail("config 必须是对象");
    }
    const auto common = parseConfig<ProtocolConfigCommon>(config, { { "storageInterval", kStorageIntervalRetired }, { "storagePolicy", kStoragePolicyInvalid.view() }, { "deviceParameters", "固有属性请在设备管理中配置" } }, "config 必须是对象");
    validateNativePoints(common.get<"registers">());
    validateNativePoints(common.get<"areas">());
    validateNativePoints(common.get<"points">());
    if (common.is_present<"storageInterval">()) {
        fail(kStorageIntervalRetired);
    }
    if (complete && !common.get<"storagePolicy">()) {
        fail("配置的 storagePolicy 不能为空");
    }
    if (common.is_present<"deviceParameters">()) {
        fail("固有属性请在设备管理中配置");
    }
    validateTiming(config);
    const auto parameters = parseConfig<DeviceParameterConfiguration>(config, {}, "固有属性定义须为数组", false);

    if (const auto& definitions = parameters.get<"parameters">()) {
        validateDeviceParameterDefinitions(*definitions);
    }
}

} // namespace internal

void ProtocolValidationService::validateConfig(const common::MqttReportPort& mqtt, std::string_view protocol, const ruvia::json_value& config, bool complete) {
    internal::validateCommonFields(config, complete);
    if (protocol == "MQTT") {
        if (complete) {
            (void)internal::validateMqtt(mqtt, config);
        }
    } else if (protocol == "SL651") {
        internal::validateSl651(config, complete);
    } else if (protocol == "MC") {
        internal::validateMc(config);
    } else if (protocol == "FINS") {
        internal::validateFins(config);
    } else if (protocol == "DLT645") {
        internal::validateDlt645(config);
    } else if (protocol == "S7") {
        internal::validateS7(config, complete);
    } else if (protocol == "Modbus") {
        internal::validateModbus(config, complete);
    } else if (protocol == "ExternalIO") {
        ProtocolExternalIoService::validateConfig(config, complete);
    }
}

} // namespace service::protocol
