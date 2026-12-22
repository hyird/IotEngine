#include "service/modules/protocol/protocol.service.h"

#include <algorithm>
#include <array>
#include <cctype>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <initializer_list>
#include <limits>
#include <map>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/decimal_text.h>

#include "service/common/collector/mqtt_report.h"
#include "service/common/database/advisory_lock.h"
#include "service/common/database/expression.h"
#include "service/common/edge/edge.message.h"
#include "service/common/edge/edge.port.h"
#include "service/common/http/http.h"
#include "service/common/messaging/envelope.h"
#include "service/common/telemetry/derived_point.h"
#include "service/common/telemetry/telemetry.port.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/port.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/link/link.tables.entity.h"
#include "service/modules/protocol/protocol.entity.h"
#include "service/modules/protocol/protocol.error.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/modules/system/role/role.service.h"
#include "service/utils/expression.h"
#include "service/utils/json.h"
#include "service/utils/log.h"
#include "service/utils/mqtt.h"
#include "service/utils/payload.h"
#include "service/utils/uuid.h"

namespace service::protocol {

namespace {

struct ConfigField {
    std::string_view name;
    std::string_view message;
};

[[noreturn]] void fail(std::string_view message) {
    service::common::fail(16004, message, 400);
}

template <typename Message>
    requires requires(const Message& message) { message.view(); }
[[noreturn]] void fail(const Message& message) {
    fail(message.view());
}

bool numberValid(const std::optional<ruvia::json_value>& value, const auto& rule) {
    return !value || rule(*value);
}

template <typename Model>
Model configurationModel(std::string_view text) {
    auto parsed = ruvia::parse_json<Model>(text);
    if (!parsed.has_value()) {
        const auto& error = parsed.error();
        if (error.code() == ruvia::model_parse_error::code_type::validation_failed && !error.issues().empty()) {
            service::common::fail(16004, error.issues().front().message(), 400);
        }
        throw std::invalid_argument("invalid protocol configuration");
    }
    return std::move(parsed).value();
}

template <typename Model>
std::optional<Model> parseLastValue(const ruvia::json_value& config) {
    try {
        return configurationModel<Model>(config.view());
    } catch (const std::invalid_argument&) {
    }
    std::map<std::string_view, std::string_view> fields;
    bool duplicate = false;
    (void)config.for_each_field([&](std::string_view key, const ruvia::json_value& value) {
        const auto [field, inserted] = fields.try_emplace(key, value.view());
        if (!inserted) {
            duplicate = true;
            field->second = value.view();
        }
        return true;
    });
    if (!duplicate) {
        return std::nullopt;
    }
    std::string unique = "{";
    for (const auto& [key, value] : fields) {
        if (unique.size() > 1) {
            unique += ',';
        }
        unique += service::utils::jsonQuoted(key) + ':';
        unique += value;
    }
    unique += '}';
    try {
        return configurationModel<Model>(unique);
    } catch (const std::invalid_argument&) {
        return std::nullopt;
    }
}

template <typename Model>
std::string_view structureMessage(const ruvia::json_value& config, std::initializer_list<ConfigField> fields, std::string_view fallback) {
    for (const auto& [name, message] : fields) {
        const auto value = config.get<ruvia::json_value>(name).take_value();
        if (value) {
            const auto document = "{" + service::utils::jsonQuoted(name) + ":" + std::string(value->view()) + "}";
            const auto object = std::move(ruvia::json_value::parse(document)).value();
            if (!object.template get<Model>()) {
                return message;
            }
        }
    }
    return fallback;
}

template <typename Model>
Model parseConfig(const ruvia::json_value& config, std::initializer_list<ConfigField> fields, std::string_view fallback, bool lastValue = true) {
    try {
        std::optional<Model> parsed = lastValue ? parseLastValue<Model>(config) : std::optional<Model>{ configurationModel<Model>(config.view()) };
        if (!parsed) {
            service::common::fail(16004, structureMessage<Model>(config, fields, fallback), 400);
        }
        return std::move(*parsed);
    } catch (const std::invalid_argument&) {
        service::common::fail(16004, structureMessage<Model>(config, fields, fallback), 400);
    }
}

template <typename Config>
Config parseIndustrial(const ruvia::json_value& config) {
    constexpr std::string_view invalid = "协议连接或点位配置无效";
    auto typed = parseConfig<Config>(config, {}, invalid);
    if (!typed.template get<"connection">() || !typed.template get<"points">()) {
        fail(invalid);
    }
    return typed;
}

template <typename Point>
void requireIndustrialPoint(const Point& point, std::set<std::string, std::less<>>& ids) {
    const auto& id = point.template get<"id">();
    if (!id || !ids.emplace(id->view()).second || !point.template get<"name">() || !point.template get<"dataType">()) {
        fail(kIndustrialPointInvalid);
    }
}

void validateMqttTopicProperties(std::string_view topic, const ruvia::model_array<DeviceParameterDefinition>& properties, bool controlPoints = false);
void validateProtocol(std::string_view protocol);
void validateExternalIo(const ruvia::json_value& config, bool complete);
void validateName(std::string_view name);
std::optional<common::MqttReportLayout> validateMqtt(const common::MqttReportPort& mqtt, const ruvia::json_value& config, const MqttPreviewBody* preview = nullptr);
std::string validateMqttMessage(const common::MqttReportPort& mqtt, const MqttConfig& typed);
void validateSl651(const ruvia::json_value& config, bool complete);
bool sl651ElementValid(const Sl651Element& element);
std::int64_t industrialWidth(std::string_view type);
void validateMc(const ruvia::json_value& config);
void validateFins(const ruvia::json_value& config);
void validateDlt645(const ruvia::json_value& config);
void validateS7(const ruvia::json_value& config, bool complete);
void validateModbus(const ruvia::json_value& config, bool complete);
void validateDerivedPoint(const common::DerivedPointPort& derived, const DerivedPointDefinition& point, std::set<std::string, std::less<>>& ids);
ruvia::task<void> validateMqttDeviceProperties(const common::MqttReportPort& mqtt, ruvia::db_transaction& transaction, std::string_view configId, const ruvia::json_value& config);
ruvia::task<void> validateDeviceDerivedConfigurations(const common::DerivedPointPort& derived, ruvia::db_transaction& transaction, std::string_view configId, const ruvia::json_value& replacement);
ruvia::task<ruvia::entity_rows<entities::EdgeDerivedDevice>> edgeDerivedDevices(ruvia::db_transaction& transaction, std::string_view deviceId, std::string_view configId);
std::optional<ProtocolService::EdgeDerivedGap> edgeDerivedGap(const common::DerivedPointPort& derived, const entities::EdgeDerivedDevice& row, const std::vector<service::common::DerivedPoint>& points);
ruvia::task<void> requireEdgeDerivedFunctions(const common::DerivedPointPort& derived, ruvia::db_transaction& transaction, std::string_view configId, const ruvia::json_value& config);
void logPostUpdateFailure(std::string_view stage, std::string_view configId, std::string_view message);
std::string itemJson(const entities::ProtocolConfigEntity& row);

template <typename Database>
auto edgeNodeReferences(Database&& database, std::string_view configId) {
    const auto edgeNodeId =
        service::link::entities::LinkEntity::column<"edge_node_id">("l").to_expr().cast(ruvia::db_data_type::text);
    auto queryBuilder = database.template repository<service::device::entities::DeviceEntity>().query_builder("d");
    queryBuilder.select({ { "value0", edgeNodeId } }).template join<service::link::entities::LinkEntity>(ruvia::db_join_type::inner, "l", service::link::entities::LinkEntity::column<"id">("l") == service::device::entities::DeviceEntity::column<"link_id">("d")).template join<service::device::entities::ExternalIoSourceEntity>(ruvia::db_join_type::left, "io", service::device::entities::ExternalIoSourceEntity::column<"device_id">("io") == service::device::entities::DeviceEntity::column<"id">("d")).where((service::device::entities::DeviceEntity::column<"protocol_config_id">("d").to_expr() == ruvia::db_expr::value(configId).cast(ruvia::db_data_type::uuid)) || (service::device::entities::ExternalIoSourceEntity::column<"protocol_config_id">("io").to_expr() == ruvia::db_expr::value(configId).cast(ruvia::db_data_type::uuid))).and_where(service::device::entities::DeviceEntity::column<"deleted_at">("d").is_null()).and_where(service::link::entities::LinkEntity::column<"execution">("l").to_expr() == "edge").and_where(service::link::entities::LinkEntity::column<"deleted_at">("l").is_null()).and_where(service::link::entities::LinkEntity::column<"edge_node_id">("l").is_not_null()).distinct().order_by(edgeNodeId);
    return queryBuilder;
}

template <typename Database>
auto protocolSelect(Database&& database) {
    using Config = entities::ProtocolConfigEntity;
    auto queryBuilder = database.template repository<entities::ProtocolConfigEntity>().query_builder();
    queryBuilder.select({ { "id", ruvia::db_expr::column(Config::column_name<"id">()).cast(ruvia::db_data_type::text) }, Config::column<"protocol">().select(), Config::column<"name">().select(), Config::column<"enabled">().select(), Config::column<"config">().select(), Config::column<"remark">().coalesce_text(), { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(Config::column_name<"created_at">()) }).cast(ruvia::db_data_type::text) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(Config::column_name<"updated_at">()) }).cast(ruvia::db_data_type::text) } }).where(entities::ProtocolConfigEntity::column<"deleted_at">().is_null());
    return queryBuilder;
}

ruvia::task<std::vector<std::string>> stageEdgeNodes(service::middleware::RequestContext& c, ruvia::db_transaction& transaction, std::vector<std::string> nodeIds) {
    for (auto& nodeId : nodeIds) {
        nodeId = co_await service::common::stageEdgeSnapshot(c, transaction, nodeId, c.userId);
    }
    co_return nodeIds;
}

ruvia::task<void> syncEdgeNodes(service::middleware::RequestContext& c, std::string_view configId, const std::vector<std::string>& events) {
    for (const auto& eventId : events) {
        try {
            (void)co_await service::common::queueEdgeSnapshot(c, eventId);
        } catch (const std::exception& error) {
            LOG_WARN << "protocol edge config sync failed: event=" << eventId
                     << " config=" << configId << " error=" << error.what();
        }
    }
}

ruvia::task<void> ensureNameAvailable(service::middleware::RequestContext& c, std::string_view name, std::optional<std::string_view> excludedId) {
    ruvia::db_find_options options;
    options.where_ = entities::ProtocolConfigEntity::column<"deleted_at">().is_null() &&
        entities::ProtocolConfigEntity::column<"name">() == name;
    if (excludedId) {
        options.where_ = std::move(options.where_) && entities::ProtocolConfigEntity::column<"id">() != *excludedId;
    }
    if (co_await db(c).repository<entities::ProtocolConfigEntity>().exists(options)) {
        service::common::fail(16005, "配置名称已存在", 409);
    }
}

template <typename Database>
ruvia::task<void> requireOwner(Database&& database, std::string_view userId, std::string_view ownerId) {
    if (userId == ownerId) {
        co_return;
    }
    if (!(co_await service::role::RoleService::authority(database, userId)).superadmin) {
        service::common::fail(16007, "只能修改或删除自己创建的协议配置", 403);
    }
}

} // namespace

void ProtocolService::validateMqttDeviceValues(const common::MqttReportPort& mqtt, const ruvia::json_value& config, const ruvia::json_value& values) {
    const auto typed = std::move(ruvia::parse_json<MqttConfig>(config.view())).value();
    (void)mqtt.deviceIdentifier(typed.get<"identityProperty">().view(), values);
    if (const auto& properties = typed.get<"parameters">()) {
        for (const auto& property : *properties) {
            const auto value = values.get<ruvia::json_value>(property.get<"name">().view()).take_value();
            if (value && !deviceParameterValueMatches(property.get<"dataType">().view(), *value)) {
                throw std::invalid_argument("固有属性类型不匹配: " + std::string(property.get<"name">().view()));
            }
        }
    }
    const auto reports = mqtt.reports(config);
    if (reports.empty()) {
        if (const auto& topic = typed.get<"topic">()) {
            (void)mqtt.propertyTopic(topic->view(), values, false);
        }
    } else {
        std::set<std::string, std::less<>> pointIds;
        for (const auto& point : *typed.get<"points">()) {
            pointIds.emplace(point.get<"id">().view());
        }
        for (const auto& report : reports) {
            (void)mqtt.fields(report, pointIds);
            (void)mqtt.propertyTopic(report.get<"topic">().view(), values, false);
        }
    }
    if (const auto& topic = typed.get<"commandTopic">(); topic && !topic->view().empty()) {
        (void)mqtt.propertyTopic(topic->view(), values, false);
    }
    if (const auto& commands = typed.get<"commands">()) {
        for (const auto& command : *commands) {
            (void)mqtt.propertyTopic(command.get<"topic">().view(), values, true);
            if (const auto& response = command.get<"response">()) {
                (void)mqtt.propertyTopic(response->get<"topic">().view(), values, false);
            }
        }
    }
}

namespace {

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

void validateCommonFields(const ruvia::json_value& config, bool complete) {
    if (!config.is_object()) {
        service::common::fail(16004, "config 必须是对象", 400);
    }
    for (const auto field : { "registers", "areas", "points" }) {
        if (const auto points = config.get<ruvia::json_value>(field).take_value(); points && !nativePointsWithoutConversion(*points)) {
            service::common::fail(16004, "原生点位不支持倍率和偏移，请使用派生值表达式", 400);
        }
    }
    const auto common = parseConfig<ProtocolConfigCommon>(config, { { "storageInterval", ProtocolService::kStorageIntervalRetired }, { "storagePolicy", kStoragePolicyInvalid.view() }, { "deviceParameters", "固有属性请在设备管理中配置" } }, "config 必须是对象");
    if (common.is_present<"storageInterval">()) {
        service::common::fail(16004, ProtocolService::kStorageIntervalRetired, 400);
    }
    if (complete && !common.get<"storagePolicy">()) {
        service::common::fail(16004, "配置的 storagePolicy 不能为空", 400);
    }
    if (common.is_present<"deviceParameters">()) {
        service::common::fail(16004, "固有属性请在设备管理中配置", 400);
    }
    ProtocolService::validateTiming(config);
    const auto parameters = parseConfig<DeviceParameterConfiguration>(config, {}, "固有属性定义须为数组", false);

    if (const auto& definitions = parameters.get<"parameters">()) {
        validateDeviceParameterDefinitions(*definitions);
    }
}

} // namespace

void ProtocolService::validateConfig(const common::MqttReportPort& mqtt, std::string_view protocol, const ruvia::json_value& config, bool complete) {
    validateCommonFields(config, complete);
    if (protocol == "MQTT") {
        if (complete) {
            (void)validateMqtt(mqtt, config);
        }
    } else if (protocol == "SL651") {
        validateSl651(config, complete);
    } else if (protocol == "MC") {
        validateMc(config);
    } else if (protocol == "FINS") {
        validateFins(config);
    } else if (protocol == "DLT645") {
        validateDlt645(config);
    } else if (protocol == "S7") {
        validateS7(config, complete);
    } else if (protocol == "Modbus") {
        validateModbus(config, complete);
    } else if (protocol == "ExternalIO") {
        validateExternalIo(config, complete);
    }
}

void ProtocolService::validateTiming(const ruvia::json_value& config) {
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

bool ProtocolService::validateDerivedPoints(const common::DerivedPointPort& derived, const ruvia::json_value& config, std::span<const ruvia::json_value> sources) {
    const auto parsed = parseLastValue<DerivedPointsConfig>(config);
    if (!parsed) {
        const auto points = config.get<ruvia::json_value>("derivedPoints").take_value();
        if (points && !points->is_array()) {
            service::common::fail(16004, "derivedPoints 必须是数组", 400);
        }
        bool objects = true;
        if (points) {
            (void)points->for_each_element([&](const ruvia::json_value& point) {
                objects = point.is_object();
                return objects;
            });
        }
        if (!objects) {
            fail(kDerivedPointsLimit);
        }
        service::common::fail(16004, structureMessage<DerivedPointsConfig>(config, { { "pointVisibility", "点位显示设置必须是标识到布尔值的映射" } }, "派生点字段无效"), 400);
    }
    const auto& points = parsed->get<"derivedPoints">();
    if (points) {
        std::set<std::string, std::less<>> ids;
        for (const auto& point : *points) {
            validateDerivedPoint(derived, point, ids);
        }
    }
    bool hasDerivedPoints = false;
    try {
        const auto ordered = derived.order(config, sources);
        if (ordered.size() > 32) {
            fail(kDerivedPointsLimit);
        }
        hasDerivedPoints = !ordered.empty();
    } catch (const service::common::DerivedPointError& error) {
        switch (error.code()) {
            case service::common::DerivedPointErrorCode::malformed:
                service::common::fail(16004, "派生点字段无效", 400);
            case service::common::DerivedPointErrorCode::duplicateId:
                service::common::fail(16004, "派生点标识无效或重复", 400);
            case service::common::DerivedPointErrorCode::physicalIdConflict:
                service::common::fail(16004, "派生点标识不能与采集点重复", 400);
            case service::common::DerivedPointErrorCode::sourceIdConflict:
                service::common::fail(16004, "不同采集来源的点位标识不能重复", 400);
            case service::common::DerivedPointErrorCode::unknownInput:
                service::common::fail(16004, "派生点引用的采集点不存在或不是上行点", 400);
            case service::common::DerivedPointErrorCode::cycle:
                service::common::fail(16004, "派生点存在循环依赖", 400);
        }
        throw;
    }
    if (const auto& visibility = parsed->get<"pointVisibility">(); visibility && !pointVisibilityValid(*visibility)) {
        service::common::fail(16004, "点位显示设置必须是标识到布尔值的映射", 400);
    }
    return hasDerivedPoints;
}

namespace {

void validateMqttTopicProperties(std::string_view topic, const ruvia::model_array<DeviceParameterDefinition>& properties, bool controlPoints) {
    for (const auto level : utils::splitPayload(topic, "/")) {
        if (level.starts_with("{param:") && level.ends_with('}')) {
            const auto name = level.substr(7, level.size() - 8);
            if (std::none_of(properties.begin(), properties.end(), [name](const auto& property) {
                    return property.template get<"name">().view() == name && property.template get<"dataType">().view() != "JSON";
                })) {
                throw std::invalid_argument("Topic 引用了未定义或非标量的固有属性: " + std::string(name));
            }
        } else if (level.find_first_of("{}") != std::string_view::npos && !(controlPoints && level.starts_with("{point:") && level.ends_with('}'))) {
            throw std::invalid_argument("Topic 只能引用当前消息可用的用户属性，且须独占一层");
        }
    }
}

void validateProtocol(std::string_view protocol) {
    if (protocol != "SL651" && protocol != "Modbus" && protocol != "S7" &&
        protocol != "MC" && protocol != "FINS" && protocol != "DLT645" && protocol != "MQTT" && protocol != "ExternalIO") {
        service::common::fail(16003, "不支持的协议类型", 400);
    }
}

} // namespace

ruvia::task<std::optional<ProtocolService::EdgeDerivedGap>> ProtocolService::deviceEdgeDerivedGap(const common::DerivedPointPort& derived, ruvia::db_transaction& transaction, std::string_view deviceId) {
    const auto rows = co_await edgeDerivedDevices(transaction, deviceId, {});
    for (const auto& row : rows) {
        auto points = derived.decode(std::move(ruvia::json_value::parse(row.get<"primary_config">())).value());
        const auto append = [&](std::string_view config) {
            auto more = derived.decode(std::move(ruvia::json_value::parse(config)).value());
            points.insert(points.end(), std::make_move_iterator(more.begin()), std::make_move_iterator(more.end()));
        };
        if (!row.is_null<"io_id">() && row.get<"io_id">() != row.get<"primary_id">() && !row.is_null<"io_config">()) {
            append(row.get<"io_config">());
        }
        if (!row.is_null<"derived">()) {
            append(row.get<"derived">());
        }
        if (auto gap = edgeDerivedGap(derived, row, points)) {
            co_return gap;
        }
    }
    co_return std::nullopt;
}

std::string_view ProtocolService::externalIoModel(const ExternalIoConfig& config) {
    const auto& model = config.get<"edgeNodeModel">();
    return model ? model->view() : kLegacyExternalIoModel;
}

std::string ProtocolService::externalIoConfigJson(std::string_view text) {
    const auto config = std::move(ruvia::json_value::parse(text)).value();
    if (config.get<ruvia::model_string>("edgeNodeModel").take_value()) {
        return std::string(text);
    }
    std::string result = "{\"edgeNodeModel\":" + service::utils::jsonQuoted(kLegacyExternalIoModel);
    (void)config.for_each_field([&](std::string_view key, const ruvia::json_value& value) {
        if (key == "edgeNodeModel") {
            return true;
        }
        result += ',' + service::utils::jsonQuoted(key) + ':' + std::string(value.view());
        return true;
    });
    return result + '}';
}

ruvia::model_array<ExternalIoHardwareModel> ProtocolService::externalIoModels() {
    ruvia::model_array<ExternalIoHardwareModel> result{};
    ruvia::model_array<ExternalIoHardwareChannel> channels{};
    for (const auto& range : kEcm30IoChannels) {
        for (int index = 0; index < range.count; ++index) {
            channels.emplace_back().set<"channel">(std::string(range.prefix) + std::to_string(index)).set<"kind">(range.kind).set<"controllable">(range.kind == "DO");
        }
    }
    result.emplace_back().set<"model">(kLegacyExternalIoModel).set<"channels">(std::move(channels));
    return result;
}

void ProtocolService::validateExternalIoCapability(const ExternalIoConfig& model, std::string_view nodeModel, const ruvia::json_value& capability) {
    if (externalIoModel(model) != nodeModel) {
        service::common::fail(16010, "外部 IO 方案的边缘节点型号不匹配", 400);
    }
    const auto io = capability.get<ruvia::json_value>("externalIo").take_value();
    const auto channels = io ? io->get<ruvia::json_value>("channels").take_value() : std::nullopt;
    const auto& points = model.get<"points">();
    if (!io || !static_cast<bool>(io->get<bool>("supported").take_value().value_or(false)) || !channels || !points || points->empty()) {
        service::common::fail(16010, "节点不支持该外部 IO 方案，请检查固件能力和方案点位", 400);
    }
    for (const auto& point : *points) {
        bool supported = false;
        (void)channels->for_each_element([&](const ruvia::json_value& channel) {
            const auto name = channel.get<ruvia::model_string>("channel").take_value();
            const auto kind = channel.get<ruvia::model_string>("kind").take_value();
            if (name && kind && name->view() == point.get<"channel">().view() && kind->view() == point.get<"kind">().view()) {
                supported = kind->view() != "DO" || static_cast<bool>(channel.get<bool>("controllable").take_value().value_or(false));
            }
            return true;
        });
        if (!supported) {
            service::common::fail(16010, "节点不支持方案中的 IO 通道或输出控制能力", 400);
        }
    }
}

namespace {

void validateExternalIo(const ruvia::json_value& config, bool complete) {
    const auto model = parseConfig<ExternalIoConfig>(config, { { "points", "外部 IO 点位配置无效" } }, "外部 IO 配置无效");
    if (ProtocolService::externalIoModel(model) != kLegacyExternalIoModel) {
        fail("不支持该边缘节点型号的外部 IO");
    }
    const auto& points = model.get<"points">();
    if (complete && !points) {
        fail("外部 IO 点位配置无效");
    }
    if (!points) {
        return;
    }
    std::set<std::string, std::less<>> ids, channels;
    for (const auto& point : *points) {
        std::string id(point.get<"id">().view());
        std::ranges::transform(id, id.begin(), [](unsigned char value) {
            return static_cast<char>(std::tolower(value));
        });
        if (id != point.get<"id">().view()) {
            fail("外部 IO 点位标识必须使用小写 UUID");
        }
        if (!ids.insert(std::move(id)).second) {
            fail("外部 IO 点位标识重复");
        }
        const auto kind = point.get<"kind">().view();
        const auto channel = point.get<"channel">().view();
        const auto prefix = kind == "AI" ? "AI" : kind == "DO" ? "do"
                                                               : "di";
        if (!channel.starts_with(prefix) || channel.size() <= 2 ||
            !std::ranges::all_of(channel.substr(2), [](char value) {
                return value >= '0' && value <= '9';
            })) {
            fail("外部 IO 通道与点位类型不匹配");
        }
        if (!channels.emplace(channel).second) {
            fail("外部 IO 通道重复");
        }
        const auto range = std::ranges::find(kEcm30IoChannels, kind, &ExternalIoChannelRange::kind);
        const auto number = ruvia::parse_integer<int>(channel.substr(2));
        if (range == kEcm30IoChannels.end() || !number || *number < 0 || *number >= range->count || channel != std::string(range->prefix) + std::to_string(*number)) {
            fail("该边缘节点型号不支持所选 IO 通道");
        }
        if (const auto& unit = point.get<"unit">(); unit && !unit->view().empty() &&
            (point.get<"kind">().view() != "AI" || (unit->view() != "uA" && unit->view() != "mA"))) {
            fail("AI 单位须为 mA 或旧版 uA，DI 和 DO 不设置单位");
        }
    }
}

void validateName(std::string_view name) {
    if (name.empty() || name.size() > 64) {
        service::common::fail(16002, "配置名称长度必须在 1 - 64 之间", 400);
    }
}

// 预览只知道示例设备标识，其余固有属性占位符匹配任意单层。
bool matchesMqttExample(const MqttConfig& config, const MqttPreviewBody& example) {
    const auto filter = config.get<"topic">()->view();
    const auto& code = example.get<"deviceCode">();
    const auto identity = config.get<"identityProperty">().view();
    std::string expanded;
    expanded.reserve(filter.size());
    bool first = true;
    for (const auto level : utils::splitPayload(filter, "/")) {
        if (!first) {
            expanded += '/';
        }
        first = false;
        if (level.starts_with("{param:") && level.ends_with('}')) {
            expanded += code && !code->view().empty() && level.substr(7, level.size() - 8) == identity ? code->view() : "+";
        } else {
            expanded += level;
        }
    }
    return utils::mqtt::topicMatches(expanded, example.get<"topic">().view());
}

// 管理层将多消息逐条映射到与单消息相同的字段约束。只保留预览命中的模型，仍须校验其余消息。
std::optional<common::MqttReportLayout> validateMqtt(const common::MqttReportPort& mqtt, const ruvia::json_value& config, const MqttPreviewBody* preview) {
    std::optional<common::MqttReportLayout> selected;
    const auto validate = [&](std::string_view message) {
        try {
            auto typed = configurationModel<MqttConfig>(message);
            auto timeField = validateMqttMessage(mqtt, typed);
            if (preview && !selected && matchesMqttExample(typed, *preview)) {
                selected.emplace(mqtt.layout({ .recordsPath = typed.get<"recordsPath">(), .deviceCodeField = typed.get<"deviceCodeField">(), .identitySource = typed.get<"identitySource">(), .timeFormat = typed.get<"timeFormat">(), .topicDeviceSegment = typed.get<"topicDeviceSegment">(), .payloadFormat = typed.get<"payloadFormat">(), .delimiter = typed.get<"delimiter">(), .recordDelimiter = typed.get<"recordDelimiter">(), .recordLength = typed.get<"recordLength">() }, *typed.get<"points">(), std::move(timeField)));
            }
        } catch (const std::invalid_argument&) {
            fail("MQTT 配置字段类型无效");
        }
    };
    try {
        const auto reports = mqtt.reports(config);
        if (reports.empty()) {
            validate(config.view());
            return selected;
        }
        std::string base = "{";
        (void)config.for_each_field([&](std::string_view name, const ruvia::json_value& value) {
            if (name == "identityProperty" || name == "parameters" || name == "storagePolicy" ||
                name == "commandTopic" || name == "commandTemplate" || name == "commands") {
                base += utils::jsonQuoted(name) + ':';
                base.append(value.view());
                base += ',';
            }
            return true;
        });
        std::set<std::string, std::less<>> pointIds;
        std::vector<std::pair<std::string_view, std::string>> points;
        const auto rawPoints = config.get<ruvia::json_value>("points").take_value();
        (void)rawPoints->for_each_element([&](const ruvia::json_value& point) {
            const auto id = point.get<ruvia::model_string>("id").take_value();
            if (!id) {
                throw std::invalid_argument("设备属性标识无效");
            }
            const auto entry = pointIds.emplace(id->view()).first;
            auto& prefix = points.emplace_back(*entry, "{").second;
            (void)point.for_each_field([&](std::string_view name, const ruvia::json_value& value) {
                if (name != "field") {
                    prefix += utils::jsonQuoted(name) + ':';
                    prefix.append(value.view());
                    prefix += ',';
                }
                return true;
            });
            prefix += "\"field\":";
            return true;
        });
        std::string wire;
        for (const auto& report : reports) {
            const auto fields = mqtt.fields(report, pointIds);
            wire = base;
            const ruvia::json_value header(report);
            (void)header.for_each_field([&](std::string_view name, const ruvia::json_value& value) {
                if (name != "id" && name != "name" && name != "pointFields") {
                    wire += utils::jsonQuoted(name) + ':';
                    wire.append(value.view());
                    wire += ',';
                }
                return true;
            });
            wire += "\"payloadFormat\":\"json\",\"points\":[";
            for (const auto& [id, prefix] : points) {
                if (wire.back() != '[') {
                    wire += ',';
                }
                wire += prefix;
                const auto field = fields.find(id);
                wire += field == fields.end() ? "\"\"" : utils::jsonQuoted(field->second);
                wire += '}';
            }
            wire += "]}";
            validate(wire);
        }
    } catch (const std::invalid_argument& error) {
        fail(error.what());
    }
    return selected;
}

std::string validateMqttMessage(const common::MqttReportPort& mqtt, const MqttConfig& typed) {
    const auto& definitions = typed.get<"parameters">();
    const auto identityProperty = typed.get<"identityProperty">().view();
    if (!definitions || std::none_of(definitions->begin(), definitions->end(), [&](const auto& property) {
            return property.template get<"name">().view() == identityProperty && property.template get<"dataType">().view() == "STRING";
        })) {
        service::common::fail(16004, "请选择文本类型的固有属性作为设备标识符", 400);
    }
    const auto& topic = typed.get<"topic">();
    if (!topic) {
        service::common::fail(16004, "MQTT Topic 过滤器无效", 400);
    }
    const auto& commandTopic = typed.get<"commandTopic">();
    const auto& commands = typed.get<"commands">();
    if (commands && ((commandTopic && !commandTopic->view().empty()) || (typed.get<"commandTemplate">() && !typed.get<"commandTemplate">()->view().empty()))) {
        service::common::fail(16004, "控制消息最多 32 条，且不能与旧版单条控制配置同时使用", 400);
    }
    const auto& codeField = typed.get<"deviceCodeField">();
    const auto& recordsPath = typed.get<"recordsPath">();
    const auto format = typed.get<"payloadFormat">() ? typed.get<"payloadFormat">()->view() : std::string_view("json");
    const auto identity = typed.get<"identitySource">() ? typed.get<"identitySource">()->view() : (codeField && !codeField->view().empty() ? std::string_view("payload") : std::string_view("bound"));
    if (identity == "payload" && (!codeField || codeField->view().empty())) {
        service::common::fail(16004, "负载识别需要设备标识字段", 400);
    }
    if (identity == "bound" && topic->view().find_first_of("+#") != std::string_view::npos) {
        service::common::fail(16004, "通配 Topic 需要从 Topic 或负载识别设备", 400);
    }
    const auto recordLength = typed.get<"recordLength">().value_or(0);
    const auto validateSelector = [&](std::string_view selector) {
        if (selector.size() > 256) {
            throw std::invalid_argument("字段路径过长");
        }
        if (format == "json") {
            (void)service::utils::jsonFieldSegments(selector);
        } else if (format == "text") {
            if (service::utils::payloadIndex(selector) > 4096) {
                throw std::invalid_argument("文本列号超出范围");
            }
        } else {
            const service::utils::BinaryPayloadField field(selector);
            if (recordLength && field.offset + field.length > static_cast<std::size_t>(recordLength)) {
                throw std::invalid_argument("二进制字段超出记录长度");
            }
        }
    };
    try {
        if (identity == "payload") {
            validateSelector(codeField->view());
        }
        if (recordsPath && !recordsPath->view().empty()) {
            if (format != "json") {
                throw std::invalid_argument("记录路径仅用于 JSON");
            }
            (void)service::utils::jsonFieldSegments(recordsPath->view());
        }
        if (const auto& timeField = typed.get<"timeField">(); timeField && !timeField->view().empty()) {
            validateSelector(timeField->view());
        }
    } catch (const std::invalid_argument& error) {
        service::common::fail(16004, error.what(), 400);
    }
    const auto& points = typed.get<"points">();
    if (!points) {
        service::common::fail(16004, "MQTT 点位配置无效", 400);
    }
    std::set<std::string> ids, fields;
    std::map<std::string, bool, std::less<>> templatePoints;
    for (const auto& point : *points) {
        const auto name = point.get<"name">().view(), field = point.get<"field">().view();
        if (!ids.emplace(point.get<"id">().view()).second ||
            (field.empty() && (format != "json" || !typed.get<"reportTemplate">())) ||
            (!field.empty() && (!fields.emplace(field).second || (codeField && codeField->view() == field)))) {
            fail(common::kMqttPointInvalid);
        }
        if (!templatePoints.emplace(std::string(name), point.get<"writable">().value_or(false)).second) {
            service::common::fail(16004, "MQTT 点位名称重复", 400);
        }
        try {
            if (!field.empty()) {
                validateSelector(field);
            }
        } catch (const std::invalid_argument& error) {
            service::common::fail(16004, error.what(), 400);
        }
        if (const auto& enums = point.get<"enumValues">(); enums) {
            std::set<std::string> inputs, outputs;
            for (const auto& value : *enums) {
                const auto input = value.get<"input">().view(), output = value.get<"output">().view();
                const auto converted = service::utils::convertPayloadValue(service::utils::PayloadScalar{ std::string(output) }, point.get<"dataType">().view());
                if (!inputs.emplace(input).second || !converted || !outputs.emplace(service::utils::payloadScalarJson(*converted)).second) {
                    fail(common::kMqttEnumInvalid);
                }
            }
        }
        if (point.get<"writable">().value_or(false) &&
            !commands && (!commandTopic || commandTopic->view().empty())) {
            service::common::fail(16004, "可写 MQTT 点位需要指令 Topic", 400);
        }
    }
    try {
        validateMqttTopicProperties(topic->view(), *definitions);
        if (commandTopic) {
            validateMqttTopicProperties(commandTopic->view(), *definitions);
        }
        const auto validateTemplate = [&](std::string_view input, bool report = false) {
            service::utils::JsonValueTemplate::Tokens allowed, sparse;
            if (report) {
                allowed.insert("$time");
            }
            for (const auto& property : *definitions) {
                allowed.insert("$param:" + std::string(property.get<"name">().view()));
            }
            for (const auto& [name, writable] : templatePoints) {
                const auto token = "$point:" + name;
                allowed.insert(token);
                sparse.insert(token);
            }
            const service::utils::JsonValueTemplate parsed(input, allowed, sparse, report, 16384, 32);
            for (const auto& [name, writable] : templatePoints) {
                if (!parsed.references("$point:" + name)) {
                    continue;
                }
                if (!report && !writable) {
                    throw std::invalid_argument("指令模板引用不可写点位: " + name);
                }
            }
            return parsed;
        };
        if (commands) {
            if (format != "json") {
                throw std::invalid_argument("多条控制消息仅用于 JSON");
            }
            std::set<std::string, std::less<>> messageIds, messageNames, writableIds;
            for (const auto& message : *commands) {
                if (!messageIds.emplace(message.get<"id">().view()).second || !messageNames.emplace(message.get<"name">().view()).second) {
                    fail(kMqttCommandInvalid);
                }
                validateMqttTopicProperties(message.get<"topic">().view(), *definitions, true);
                const auto parsed = validateTemplate(message.get<"templateText">().view());
                std::set<std::string, std::less<>> referenced, topicNames, requiredIds;
                for (const auto level : utils::splitPayload(message.get<"topic">().view(), "/")) {
                    if (level.starts_with("{param:") && level.ends_with('}')) {
                        continue;
                    }
                    if (level.starts_with("{point:") && level.ends_with('}')) {
                        const auto pointName = level.substr(7, level.size() - 8);
                        const auto point = templatePoints.find(pointName);
                        if (point == templatePoints.end() || !point->second) {
                            throw std::invalid_argument("控制 Topic 引用了未知或不可写属性");
                        }
                        topicNames.emplace(pointName);
                    } else if (level.find_first_of("{}") != std::string_view::npos) {
                        throw std::invalid_argument("控制 Topic 占位符须独占一层");
                    }
                }
                for (const auto& point : *points) {
                    if (parsed.references("$point:" + std::string(point.get<"name">().view())) || topicNames.contains(point.get<"name">().view())) {
                        referenced.emplace(point.get<"id">().view());
                    }
                }
                if (referenced.empty()) {
                    throw std::invalid_argument("控制消息至少需要引用一个属性");
                }
                if (const auto& response = message.get<"response">(); response) {
                    validateMqttTopicProperties(response->get<"topic">().view(), *definitions);
                    std::set<std::string> selectors;
                    bool matchesId = false;
                    const utils::PayloadRecord source(message.get<"templateText">().view(), "json", ",");
                    for (const auto& field : response->get<"matchFields">()) {
                        (void)utils::jsonFieldSegments(field.view());
                        if (field.view().empty() || field.view().size() > 256 || !selectors.emplace(field.view()).second) {
                            throw std::invalid_argument("回执关联字段无效或重复");
                        }
                        const auto value = source.field(field.view());
                        if (!value) {
                            throw std::invalid_argument("回执关联字段须出现在指令模板中");
                        }
                        if (const auto* text = std::get_if<std::string>(&*value); text && text->starts_with("$point:")) {
                            for (const auto& point : *points) {
                                if (point.template get<"name">().view() == std::string_view(*text).substr(7)) {
                                    matchesId = std::any_of(message.get<"requiredPointIds">().begin(), message.get<"requiredPointIds">().end(), [&](const auto& id) {
                                                    return id.view() == point.template get<"id">().view();
                                                }) ||
                                        matchesId;
                                }
                            }
                        }
                    }
                    if (!matchesId) {
                        throw std::invalid_argument("回执关联字段须包含用户定义的必填控制属性路径");
                    }
                    (void)utils::jsonFieldSegments(response->get<"codeField">().view());
                }
                utils::JsonValueTemplate::Values requiredValues;
                for (const auto& token : parsed.references()) {
                    if (token.starts_with("$param:")) {
                        requiredValues.emplace(token, "null");
                    }
                }
                for (const auto& id : message.get<"requiredPointIds">()) {
                    if (!referenced.contains(id.view()) || !requiredIds.emplace(id.view()).second) {
                        throw std::invalid_argument("必填控制点必须属于当前消息且不能重复");
                    }
                    for (const auto& point : *points) {
                        if (point.get<"id">().view() == id.view()) {
                            requiredValues.emplace("$point:" + std::string(point.get<"name">().view()), "null");
                        }
                    }
                }
                for (const auto& point : *points) {
                    if (topicNames.contains(point.get<"name">().view()) && !requiredIds.contains(point.get<"id">().view())) {
                        throw std::invalid_argument("控制 Topic 中的属性必须设为必填");
                    }
                }
                // 数组不能省略下标；对象字段可以省略，且不补造值。
                (void)parsed.render(requiredValues);
                writableIds.insert(referenced.begin(), referenced.end());
            }
            for (const auto& point : *points) {
                if (point.get<"writable">().value_or(false) != writableIds.contains(point.get<"id">().view())) {
                    throw std::invalid_argument("属性可写状态与控制消息引用不一致");
                }
            }
        }
        if (const auto& value = typed.get<"commandTemplate">(); value && !value->view().empty()) {
            if (format != "json") {
                throw std::invalid_argument("指令模板仅用于 JSON");
            }
            validateTemplate(value->view());
        }
        if (const auto& value = typed.get<"reportTemplate">(); value) {
            if (format != "json") {
                throw std::invalid_argument("上报模板仅用于 JSON");
            }
            validateTemplate(value->view(), true);
        }
        const auto& text = typed.get<"reportTemplate">();
        return mqtt.timeField(typed.get<"timeSource">(), typed.get<"timeField">(), text ? &*text : nullptr);
    } catch (const std::invalid_argument& error) {
        service::common::fail(16004, error.what(), 400);
    }
}

void validateSl651(const ruvia::json_value& config, bool complete) {
    const auto typed = parseConfig<Sl651Config>(config, {}, kSl651Invalid.view());
    const auto& funcs = typed.get<"funcs">();
    if (complete && (!typed.get<"responseMode">() || !funcs)) {
        fail(kSl651Invalid);
    }
    if (!funcs) {
        return;
    }
    for (const auto& function : *funcs) {
        if (!function.get<"funcCode">()) {
            fail(kSl651DefinitionInvalid);
        }
        for (const auto* elements : { &function.get<"elements">(), &function.get<"responseElements">() }) {
            if (!*elements) {
                continue;
            }
            for (const auto& element : **elements) {
                if (!sl651ElementValid(element)) {
                    fail(kSl651DefinitionInvalid);
                }
            }
        }
    }
}

bool sl651ElementValid(const Sl651Element& element) {
    if (element.is_present<"guideHex">() || element.is_present<"byteOffset">()) {
        return false;
    }
    const auto& lengthValue = element.get<"length">();
    const auto& digitsValue = element.get<"digits">();
    const auto& encoding = element.get<"encode">();
    const auto length = lengthValue ? kSl651Length.value(*lengthValue) : std::nullopt;
    const auto digits = digitsValue ? kSl651Digits.value(*digitsValue) : std::nullopt;
    if (!encoding || !length || !digits) {
        return false;
    }
    const auto& position = element.get<"position">();
    if (element.get<"positionMode">() && element.get<"positionMode">()->view() == "OFFSET") {
        const auto offset = position ? kSl651ByteOffset.value(*position) : std::nullopt;
        return offset && *length >= 1 && *offset + *length <= 8388608;
    }
    const auto guide = position ? position->get<ruvia::model_string>() : std::nullopt;
    if (!guide || !(HexText{ .minimum = 4, .maximum = 4 }(*guide) || HexText{ .minimum = 6, .maximum = 6 }(*guide))) {
        return false;
    }
    const auto hexByte = [](std::string_view text) {
        unsigned value = 0;
        (void)std::from_chars(text.data(), text.data() + text.size(), value, 16);
        return value;
    };
    const auto guideText = guide->view();
    const auto lead = hexByte(guideText.substr(0, 2));
    if ((lead == 0xFF) != (guideText.size() == 6)) {
        return false;
    }
    const auto definition = hexByte(guideText.substr(guideText.size() - 2));
    if (lead < 0xF0 || lead == 0xFF) {
        return *length > 0 && *length == (definition >> 3) && (encoding->view() != "BCD" || *digits == (definition & 7));
    }
    if (definition != lead) {
        return false;
    }
    if (lead == 0xF0) {
        return *length == 5;
    }
    if (lead == 0xF1) {
        return *length == 6;
    }
    return lead == 0xF2 || lead == 0xF3 || *length > 0;
}

std::int64_t industrialWidth(std::string_view type) {
    if (type == "BOOL" || type == "INT16" || type == "UINT16") {
        return 1;
    }
    return type == "INT64" || type == "UINT64" || type == "DOUBLE" ? 4 : 2;
}

void validateMc(const ruvia::json_value& config) {
    const auto typed = parseIndustrial<McConfig>(config);
    const auto& connection = *typed.get<"connection">();
    if (!numberValid(connection.get<"network">(), kMcByte) || !numberValid(connection.get<"station">(), kMcByte) ||
        !numberValid(connection.get<"moduleIo">(), kMcModuleIo) || !numberValid(connection.get<"multidrop">(), kMcByte) ||
        !numberValid(connection.get<"monitoringTimer">(), kMcMonitoringTimer)) {
        fail(kMcConnectionInvalid);
    }
    std::set<std::string, std::less<>> ids;
    for (const auto& point : *typed.get<"points">()) {
        requireIndustrialPoint(point, ids);
        const auto& area = point.get<"area">();
        const auto address = point.get<"address">() ? kMcAddress.value(*point.get<"address">()) : std::nullopt;
        if (!area || !numberValid(point.get<"decimals">(), kPointDecimals) || !address) {
            fail(kIndustrialPointInvalid);
        }
        const auto type = point.get<"dataType">()->view();
        const bool bits = type == "BOOL";
        const auto areaName = area->view();
        const bool bitArea = areaName == "M" || areaName == "X" || areaName == "Y" || areaName == "B" || areaName == "L" ||
            areaName == "F" || areaName == "V" || areaName == "S" || areaName == "TS" || areaName == "CS";
        if ((bits && !bitArea) || *address + industrialWidth(type) * (bitArea && !bits ? 16 : 1) - 1 > kMcAddress.maximum) {
            fail(kIndustrialPointInvalid);
        }
    }
}

void validateFins(const ruvia::json_value& config) {
    const auto typed = parseIndustrial<FinsConfig>(config);
    const auto& connection = *typed.get<"connection">();
    if (!numberValid(connection.get<"destinationNetwork">(), kFinsNetwork) || !numberValid(connection.get<"sourceNetwork">(), kFinsNetwork) ||
        !numberValid(connection.get<"destinationNode">(), kFinsNode) || !numberValid(connection.get<"sourceNode">(), kFinsNode) ||
        !numberValid(connection.get<"destinationUnit">(), kFinsUnit) || !numberValid(connection.get<"sourceUnit">(), kFinsUnit)) {
        fail("FINS 路由参数无效");
    }
    std::set<std::string, std::less<>> ids;
    for (const auto& point : *typed.get<"points">()) {
        requireIndustrialPoint(point, ids);
        const auto address = point.get<"address">() ? kFinsAddress.value(*point.get<"address">()) : std::nullopt;
        const auto bit = point.get<"bit">() ? kFinsBit.value(*point.get<"bit">()) : std::nullopt;
        if (!point.get<"area">() || !numberValid(point.get<"decimals">(), kPointDecimals) || !address || (point.get<"bit">() && !bit)) {
            fail(kIndustrialPointInvalid);
        }
        const auto type = point.get<"dataType">()->view();
        const bool bits = type == "BOOL";
        if ((!bits && bit && *bit != 0) || *address + (bits ? 0 : industrialWidth(type) - 1) > kFinsAddress.maximum) {
            fail(kIndustrialPointInvalid);
        }
    }
}

void validateDlt645(const ruvia::json_value& config) {
    const auto typed = parseIndustrial<Dlt645Config>(config);
    const auto& connection = *typed.get<"connection">();
    if (!numberValid(connection.get<"wakeupBytes">(), kDlt645WakeupBytes)) {
        fail(kDlt645ConnectionInvalid);
    }
    const auto text = [](const std::optional<ruvia::model_string>& value, std::string_view fallback = {}) {
        return value ? value->view() : fallback;
    };
    const auto version = text(connection.get<"version">(), "2007");
    std::set<std::string, std::less<>> ids;
    for (const auto& point : *typed.get<"points">()) {
        requireIndustrialPoint(point, ids);
        const auto& identifier = point.get<"identifier">();
        const auto length = point.get<"length">() ? kDlt645Length.value(*point.get<"length">()) : std::nullopt;
        if (!identifier || identifier->view().size() != (version == "1997" ? 4u : 8u) || !length ||
            (point.get<"dataType">()->view() != "HEX" && *length > 8) || !numberValid(point.get<"digits">(), kDlt645Digits)) {
            fail(kIndustrialPointInvalid);
        }
        if (point.get<"writable">() && static_cast<bool>(*point.get<"writable">()) &&
            (text(connection.get<"writePassword">()).size() != 8 ||
             (version == "2007" && text(connection.get<"operatorCode">()).size() != 8) ||
             *length > (version == "2007" ? 38 : 44))) {
            fail(kIndustrialPointInvalid);
        }
    }
}

void validateS7(const ruvia::json_value& config, bool complete) {
    constexpr std::string_view pollInterval = "S7 配置不允许 pollInterval，请使用 readInterval";
    const auto typed = parseConfig<S7Config>(config, { { "pollInterval", pollInterval } }, kS7Invalid.view());
    const auto& connection = typed.get<"connection">();
    const auto& areas = typed.get<"areas">();
    if ((complete && (!typed.get<"plcModel">() || !connection || !areas)) ||
        (connection && (!numberValid(connection->get<"handshakeTimeout">(), kS7ProbeTimeout) || !numberValid(connection->get<"directProbeTimeout">(), kS7ProbeTimeout)))) {
        fail(kS7Invalid);
    }
    if (typed.is_present<"pollInterval">()) {
        fail(pollInterval);
    }
    if (!areas) {
        return;
    }
    for (const auto& area : *areas) {
        const auto& start = area.get<"start">();
        const auto& size = area.get<"size">();
        if (!area.get<"id">() || !area.get<"name">() || !area.get<"area">() || !start || !kS7Start(*start) || !size || !kS7Size(*size) ||
            !numberValid(area.get<"startBit">(), kS7StartBit) || !numberValid(area.get<"decimals">(), kPointDecimals)) {
            fail(kS7AreaInvalid);
        }
        if (area.get<"area">()->view() == "DB" && (!area.get<"dbNumber">() || !kS7DbNumber(*area.get<"dbNumber">()))) {
            fail(kS7AreaInvalid);
        }
    }
}

void validateModbus(const ruvia::json_value& config, bool complete) {
    constexpr std::string_view registersInvalid = "Modbus 配置的 registers 必须是数组";
    constexpr std::string_view pollInterval = "Modbus 配置不允许 pollInterval，请使用 readInterval";
    const auto typed = parseConfig<ModbusConfig>(config, { { "byteOrder", kModbusByteOrderInvalid.view() }, { "registers", registersInvalid }, { "packet", "Modbus 配置的 packet 必须是对象" }, { "pollInterval", pollInterval } }, registersInvalid);
    if (complete && !typed.get<"byteOrder">()) {
        fail(kModbusByteOrderInvalid);
    }
    const auto& registers = typed.get<"registers">();
    if (complete && !registers) {
        fail(registersInvalid);
    }
    if (const auto& packet = typed.get<"packet">()) {
        if (!numberValid(packet->get<"mergeGap">(), kModbusMergeGap)) {
            fail("Modbus 配置的 packet.mergeGap 无效");
        }
        if (!numberValid(packet->get<"maxQuantity">(), kModbusMaxQuantity)) {
            fail("Modbus 配置的 packet.maxQuantity 无效");
        }
    }
    if (typed.is_present<"pollInterval">()) {
        fail(pollInterval);
    }
    if (!registers) {
        return;
    }
    for (const auto& entry : *registers) {
        const auto& address = entry.get<"address">();
        const auto& quantity = entry.get<"quantity">();
        if (!entry.get<"id">() || !entry.get<"name">() || !entry.get<"registerType">() || !entry.get<"dataType">() ||
            !address || !kModbusAddress(*address) || !quantity || !kModbusQuantity(*quantity)) {
            fail(kModbusRegisterInvalid);
        }
        if (!numberValid(entry.get<"decimals">(), kModbusDecimals)) {
            fail("Modbus 寄存器 decimals 无效");
        }
    }
}

void validateDerivedPoint(const common::DerivedPointPort& derived, const DerivedPointDefinition& point, std::set<std::string, std::less<>>& ids) {
    const auto& id = point.get<"id">();
    if (!id) {
        fail(kDerivedIdInvalid);
    }
    if (!ids.emplace(id->view()).second) {
        service::common::fail(16004, "派生点标识无效或重复", 400);
    }
    if (!point.get<"name">()) {
        service::common::fail(16004, "派生点字段无效: name", 400);
    }
    const auto& kind = point.get<"kind">();
    if (!kind) {
        service::common::fail(16004, "派生点字段无效: kind", 400);
    }
    const auto& valueType = point.get<"valueType">();
    if (!valueType) {
        service::common::fail(16004, "派生点字段无效: valueType", 400);
    }
    const auto& dataType = point.get<"dataType">();
    if (dataType && (dataType->view() == "BOOL") != (valueType->view() == "boolean")) {
        service::common::fail(16004, "派生点数据类型与结果类型不一致", 400);
    }
    if (point.get<"rounding">() && (!dataType || !derived.integerType(dataType->view()))) {
        service::common::fail(16004, "只有整数派生点可以设置四舍五入或截断", 400);
    }
    const bool formula = kind->view() == "expression";
    const auto& expression = point.get<"expression">();
    if (formula && (!expression || expression->view().empty())) {
        service::common::fail(16004, "派生点字段无效: expression", 400);
    }
    if (!formula && (point.get<"windowSeconds">().value_or(0) == 0 || valueType->view() != "number")) {
        service::common::fail(16004, "窗口派生点需要时间窗口和数值结果类型", 400);
    }
    const auto& inputs = point.get<"inputs">();
    if (!inputs) {
        service::common::fail(16004, "派生点必须绑定输入点", 400);
    }
    std::set<std::string, std::less<>> names;
    try {
        for (const auto& input : *inputs) {
            const auto& alias = input.get<"alias">();
            if (!alias) {
                service::common::fail(16004, "派生点字段无效: alias", 400);
            }
            if (!input.get<"pointId">()) {
                service::common::fail(16004, "派生点字段无效: pointId", 400);
            }
            const std::string name(alias->view());
            if (utils::Expression::reservedName(name)) {
                service::common::fail(16004, "派生点输入变量名不能使用公式保留名: " + name, 400);
            }
            const utils::Expression variable(name);
            if (variable.variables() != std::vector<std::string>{ name } || !names.insert(name).second) {
                service::common::fail(16004, "派生点输入绑定无效", 400);
            }
        }
        if (formula) {
            const utils::Expression compiled(expression->view());
            for (const auto& name : compiled.variables()) {
                if (!names.contains(name)) {
                    service::common::fail(16004, "公式包含未绑定变量: " + name, 400);
                }
            }
        } else {
            const auto& source = point.get<"sourceAlias">();
            if (!source || source->view().empty() || source->view().size() > 32) {
                service::common::fail(16004, "派生点字段无效: sourceAlias", 400);
            }
            if (!names.contains(source->view())) {
                service::common::fail(16004, "窗口计算的输入点未绑定", 400);
            }
        }
        if (const auto& rules = point.get<"unitRules">()) {
            for (const auto& rule : *rules) {
                const auto& condition = rule.get<"condition">();
                if (!condition) {
                    service::common::fail(16004, "派生点字段无效: condition", 400);
                }
                const utils::Expression compiled(condition->view());
                for (const auto& name : compiled.variables()) {
                    if (!names.contains(name)) {
                        service::common::fail(16004, "单位条件包含未绑定变量: " + name, 400);
                    }
                }
            }
        }
    } catch (const std::invalid_argument& error) {
        service::common::fail(16004, error.what(), 400);
    }
    const bool conditional = point.get<"unitMode">() && point.get<"unitMode">()->view() == "conditional";
    const bool ruled = point.get<"unitRules">() && !point.get<"unitRules">()->empty();
    if (conditional != ruled) {
        service::common::fail(16004, "条件单位必须设置规则，固定单位不得保留条件", 400);
    }
}

} // namespace

ExpressionTestResult ProtocolService::testExpression(const ExpressionTestBody& body) {
    try {
        std::map<std::string, double, std::less<>> inputs;
        for (const auto& input : body.get<"inputs">()) {
            const std::string alias(input.get<"alias">().view());
            const double value = input.get<"value">();
            const utils::Expression variable(alias);
            if (variable.variables().size() != 1 || variable.variables().front() != alias ||
                !std::isfinite(value) || !inputs.emplace(alias, value).second) {
                throw std::invalid_argument("变量名无效、重复或测试值不是有限数值");
            }
        }
        const auto compile = [&](std::string_view text) {
            utils::Expression expression(text);
            for (const auto& alias : expression.variables()) {
                if (!inputs.contains(alias)) {
                    throw std::invalid_argument("未提供变量测试值：" + alias);
                }
            }
            return expression;
        };
        const auto expression = compile(body.get<"expression">().view());
        std::vector<utils::Expression> conditions;
        for (const auto& rule : body.get<"unitRules">()) {
            conditions.push_back(compile(rule.get<"condition">().view()));
        }
        const auto resolve = [&](std::string_view alias) {
            return inputs.find(alias)->second;
        };
        const auto value = expression.evaluate(resolve);
        std::string unit(body.get<"unit">().view());
        std::int64_t matched{};
        for (std::size_t i = 0; i < conditions.size(); ++i) {
            if (conditions[i].evaluate(resolve) != 0) {
                unit = body.get<"unitRules">()[i].get<"unit">().view();
                matched = static_cast<std::int64_t>(i + 1);
                break;
            }
        }
        auto level = expression.requiredFunctionLevel();
        for (const auto& condition : conditions) {
            level = (std::max)(level, condition.requiredFunctionLevel());
        }
        ExpressionTestResult result;
        result.set<"value">(value).set<"unit">(unit).set<"matchedRule">(matched).set<"requiredFunctionLevel">(static_cast<std::int64_t>(level));
        return result;
    } catch (const std::invalid_argument& error) {
        common::fail(16004, error.what(), 400);
    } catch (const std::domain_error& error) {
        common::fail(16004, error.what(), 400);
    }
}

ExpressionValidateResult ProtocolService::validateExpression(const ExpressionValidateBody& body) {
    try {
        const utils::Expression expression(body.get<"expression">().view());
        const auto& variables = body.get<"variables">();
        for (const auto& alias : expression.variables()) {
            if (std::none_of(variables.begin(), variables.end(), [&](const auto& name) {
                    return name.view() == alias;
                })) {
                throw std::invalid_argument("未提供变量测试值：" + alias);
            }
        }
        ExpressionValidateResult result;
        result.set<"requiredFunctionLevel">(static_cast<std::int64_t>(expression.requiredFunctionLevel()));
        return result;
    } catch (const std::invalid_argument& error) {
        common::fail(16004, error.what(), 400);
    } catch (const std::domain_error& error) {
        common::fail(16004, error.what(), 400);
    }
}

MqttPreviewResult ProtocolService::previewMqtt(const common::MqttReportPort& mqtt, const common::DerivedPointPort& derived, const MqttPreviewBody& body) {
    try {
        const auto& rawConfig = body.get<"config">();
        validateCommonFields(rawConfig, true);
        const auto selected = validateMqtt(mqtt, rawConfig, &body);
        (void)validateDerivedPoints(derived, rawConfig);
        if (!selected) {
            throw std::invalid_argument("示例 Topic 未匹配上报消息");
        }
        const auto& layout = *selected;
        const auto topic = body.get<"topic">().view();
        if (topic.empty() || topic.find_first_of("+#") != std::string_view::npos || topic.find('\0') != std::string_view::npos) {
            throw std::invalid_argument("示例 Topic 须为不含通配符的具体 Topic");
        }
        const auto option = [](const auto& value, std::string_view fallback) {
            return value ? value->view() : fallback;
        };
        const auto deviceCode = option(body.get<"deviceCode">(), "");
        auto payload = std::string(body.get<"payload">().view());
        if (layout.format == "binary") {
            std::string hex;
            for (const unsigned char ch : payload) {
                if (!std::isspace(ch)) {
                    hex += static_cast<char>(ch);
                }
            }
            if (hex.size() % 2) {
                throw std::invalid_argument("二进制示例须为完整的 HEX 字节");
            }
            payload.clear();
            for (std::size_t i = 0; i < hex.size(); i += 2) {
                unsigned value = 0;
                const auto parsed = std::from_chars(hex.data() + i, hex.data() + i + 2, value, 16);
                if (parsed.ec != std::errc{} || parsed.ptr != hex.data() + i + 2) {
                    throw std::invalid_argument("二进制示例 HEX 无效");
                }
                payload += static_cast<char>(value);
            }
        }
        if (payload.size() > 1048576) {
            throw std::invalid_argument("示例负载超过 1 MiB");
        }
        const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
        const auto records = mqtt.decode(layout, topic, payload, deviceCode, option(body.get<"timezone">(), service::message::device::kDefaultTimezone), now);
        MqttPreviewResult result;
        ruvia::model_array<MqttPreviewRecord> output;
        for (const auto& record : records) {
            MqttPreviewRecord row;
            ruvia::model_array<ruvia::model_string> errors;
            ruvia::model_array<MqttPreviewPoint> points;
            if (record.deviceCode.empty()) {
                errors.push_back(ruvia::model_string("未提取到设备编码"));
            } else if (!deviceCode.empty() && record.deviceCode != deviceCode) {
                errors.push_back(ruvia::model_string("设备编码与测试设备不匹配，实际接入将跳过此记录"));
            }
            if (!record.timeValid) {
                errors.push_back(ruvia::model_string("设备时间无效，实际接入将跳过此记录"));
            }
            for (std::size_t index = 0; index < layout.points.size(); ++index) {
                const auto& point = layout.points[index];
                const auto& value = record.values[index];
                if (!value) {
                    errors.push_back(ruvia::model_string(point.name + "：字段缺失或类型转换失败"));
                    continue;
                }
                MqttPreviewPoint preview;
                preview.set<"id">(point.id).set<"name">(point.name).set<"value">(utils::payloadScalarText(*value)).set<"unit">(point.unit);
                points.push_back(std::move(preview));
            }
            row.set<"deviceCode">(record.deviceCode).set<"time">(common::utcTimestampFromMilliseconds(record.occurredAtMs)).set<"points">(std::move(points)).set<"errors">(std::move(errors));
            output.push_back(std::move(row));
        }
        result.set<"records">(std::move(output));
        return result;
    } catch (const std::invalid_argument& error) {
        common::fail(16004, error.what(), 400);
    }
}

namespace {

ruvia::task<void> validateMqttDeviceProperties(const common::MqttReportPort& mqtt, ruvia::db_transaction& transaction, std::string_view configId, const ruvia::json_value& config) {
    using Device = service::device::entities::DeviceEntity;
    auto builder = transaction.template repository<Device>().query_builder();
    builder.select({ Device::column<"protocol_params">().as("parameters") })
        .where(ruvia::db_expr::column(Device::column_name<"protocol_config_id">()) == ruvia::db_expr::value(configId).cast(ruvia::db_data_type::uuid))
        .and_where(ruvia::db_expr::column(Device::column_name<"deleted_at">()).is_null());
    const auto rows = co_await builder.get_scalars<std::string>();
    for (const auto& row : rows) {
        try {
            const auto parameters = std::move(ruvia::json_value::parse(row)).value();
            const auto values = parameters.get<ruvia::json_value>("parameters").take_value();
            if (!values) {
                throw std::invalid_argument("请填写设备标识固有属性");
            }
            ProtocolService::validateMqttDeviceValues(mqtt, config, *values);
        } catch (const std::invalid_argument& error) {
            service::common::fail(16004, "已有绑定设备的固有属性无效: " + std::string(error.what()), 400);
        }
    }
}

ruvia::task<void> validateDeviceDerivedConfigurations(const common::DerivedPointPort& derived, ruvia::db_transaction& transaction, std::string_view configId, const ruvia::json_value& replacement) {
    using Device = service::device::entities::DeviceEntity;
    using Source = service::device::entities::ExternalIoSourceEntity;
    using Model = entities::ProtocolConfigEntity;
    auto builder = transaction.template repository<Device>().query_builder("d");
    builder.select({ { "primary_id", Device::column<"protocol_config_id">("d").to_expr().cast(ruvia::db_data_type::text) }, Model::column<"config">("p").as("primary_config"), Model::column<"config">("i").as("io_config"), Source::column<"derived_config">("s").as("derived"), { "device", Device::column<"id">("d").to_expr().cast(ruvia::db_data_type::text) }, { "node", Source::column<"node_id">("s").to_expr().cast(ruvia::db_data_type::text) }, { "io_id", Source::column<"protocol_config_id">("s").to_expr().cast(ruvia::db_data_type::text) } })
        .template join<Source>(ruvia::db_join_type::inner, "s", Source::column<"device_id">("s") == Device::column<"id">("d"))
        .template join<Model>(ruvia::db_join_type::inner, "p", Model::column<"id">("p") == Device::column<"protocol_config_id">("d"))
        .template join<Model>(ruvia::db_join_type::inner, "i", Model::column<"id">("i") == Source::column<"protocol_config_id">("s"))
        .where((Device::column<"protocol_config_id">("d").to_expr() == ruvia::db_expr::value(configId).cast(ruvia::db_data_type::uuid)) || (Source::column<"protocol_config_id">("s").to_expr() == ruvia::db_expr::value(configId).cast(ruvia::db_data_type::uuid)))
        .and_where(Device::column<"deleted_at">("d").to_expr().is_null());
    for (const auto& row : co_await builder.get_many<entities::DeviceDerivedSources>()) {
        const bool primary = row.get<"primary_id">() == configId;
        const auto combined = std::move(ruvia::json_value::parse(row.get<"derived">())).value();
        const bool standalone = row.get<"primary_id">() == row.get<"io_id">();
        std::vector<ruvia::json_value> sources;
        sources.reserve(standalone ? 1 : 2);
        sources.push_back(std::move(ruvia::json_value::parse(primary ? replacement.view() : std::string_view(row.get<"primary_config">()))).value());
        if (!standalone) {
            sources.push_back(std::move(ruvia::json_value::parse(primary ? std::string_view(row.get<"io_config">()) : replacement.view())).value());
        }
        (void)ProtocolService::validateDerivedPoints(derived, combined, sources);
        if (!primary || standalone) {
            co_await ProtocolService::requireExternalIoOutputs(transaction, row.get<"node">(), row.get<"device">(), configId, std::move(ruvia::parse_json<ExternalIoConfig>(replacement.view())).value());
        }
    }
}

ruvia::task<ruvia::entity_rows<entities::EdgeDerivedDevice>> edgeDerivedDevices(ruvia::db_transaction& transaction, std::string_view deviceId, std::string_view configId) {
    using Device = service::device::entities::DeviceEntity;
    using Source = service::device::entities::ExternalIoSourceEntity;
    using Link = service::link::entities::LinkEntity;
    using Node = service::edge_node::entities::EdgeNodeEntity;
    using Model = entities::ProtocolConfigEntity;
    const auto text = [&](const ruvia::db_expr& value) {
        return ruvia::db_expr(value).cast(ruvia::db_data_type::text);
    };
    const auto uuid = [&](std::string_view value) {
        return ruvia::db_expr::value(value).cast(ruvia::db_data_type::uuid);
    };
    auto builder = transaction.template repository<Device>().query_builder("d");
    builder.select({ Device::column<"name">("d").as("device"), { "node", ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(Node::column<"name">("n").to_expr(), ruvia::db_expr::value("")), Node::column<"imei">("n").to_expr() }) }, Node::column<"capability">("n").select(), { "primary_id", text(Device::column<"protocol_config_id">("d").to_expr()) }, Model::column<"config">("p").as("primary_config"), { "io_id", text(Source::column<"protocol_config_id">("s").to_expr()) }, Model::column<"config">("i").as("io_config"), Source::column<"derived_config">("s").as("derived") })
        .template join<Link>(ruvia::db_join_type::inner, "l", Link::column<"id">("l") == Device::column<"link_id">("d"))
        .template join<Node>(ruvia::db_join_type::inner, "n", Node::column<"id">("n") == Link::column<"edge_node_id">("l"))
        .template join<Model>(ruvia::db_join_type::inner, "p", Model::column<"id">("p") == Device::column<"protocol_config_id">("d"))
        .template join<Source>(ruvia::db_join_type::left, "s", Source::column<"device_id">("s") == Device::column<"id">("d"))
        .template join<Model>(ruvia::db_join_type::left, "i", Model::column<"id">("i") == Source::column<"protocol_config_id">("s"))
        .where(Device::column<"deleted_at">("d").to_expr().is_null())
        .and_where(Link::column<"execution">("l").to_expr() == "edge")
        .and_where(Link::column<"deleted_at">("l").to_expr().is_null())
        .and_where(deviceId.empty() ? ((Device::column<"protocol_config_id">("d").to_expr() == uuid(configId)) || (Source::column<"protocol_config_id">("s").to_expr() == uuid(configId))) : (Device::column<"id">("d").to_expr() == uuid(deviceId)));
    return builder.get_many<entities::EdgeDerivedDevice>();
}

std::optional<ProtocolService::EdgeDerivedGap> edgeDerivedGap(const common::DerivedPointPort& derived, const entities::EdgeDerivedDevice& row, const std::vector<service::common::DerivedPoint>& points) {
    const auto capability = std::move(ruvia::json_value::parse(row.get<"capability">())).value();
    const auto level = derived.functionLevel(capability);
    const bool outputTypes = static_cast<bool>(capability.get<bool>("derivedOutputTypes").take_value().value_or(false));
    const auto gap = [&](const std::string& reason) {
        return ProtocolService::EdgeDerivedGap{ level, "设备「" + row.get<"device">() + "」所在边缘节点「" + row.get<"node">() + "」" + reason };
    };
    for (const auto& point : points) {
        if (!outputTypes && derived.extendedOutput(point)) {
            return gap("派生点「" + point.name + "」的输出数据类型需要升级边缘固件至 0.3.89 或更新版本");
        }
        if (level == 0) {
            return gap("固件尚不支持派生点，请升级该节点固件");
        }
        const auto required = derived.requirements(point, level);
        if (required.level > level) {
            return gap("派生点「" + point.name + "」使用的 " + required.names + " 需要公式函数级别 " + std::to_string(required.level) + "，固件仅支持级别 " + std::to_string(level) + "，请升级该节点固件");
        }
    }
    return std::nullopt;
}

ruvia::task<void> requireEdgeDerivedFunctions(const common::DerivedPointPort& derived, ruvia::db_transaction& transaction, std::string_view configId, const ruvia::json_value& config) {
    const auto points = derived.decode(config);
    if (points.empty()) {
        co_return;
    }
    const auto rows = co_await edgeDerivedDevices(transaction, {}, configId);
    for (const auto& row : rows) {
        if (const auto gap = edgeDerivedGap(derived, row, points)) {
            if (gap->level == 0) {
                service::common::fail(16009, gap->message, 409);
            }
            service::common::fail(16004, gap->message, 400);
        }
    }
}

void logPostUpdateFailure(std::string_view stage, std::string_view configId, std::string_view message) {
    LOG_WARN << "protocol post-update " << stage << " failed: config=" << configId
             << " error=" << message;
}

std::string itemJson(const entities::ProtocolConfigEntity& row) {
    const auto& protocol = row.get<"protocol">();
    const auto& config = row.get<"config">();
    std::string result = "{\"id\":" + service::utils::jsonQuoted(row.get<"id">()) +
        ",\"protocol\":" + service::utils::jsonQuoted(protocol) +
        ",\"name\":" + service::utils::jsonQuoted(row.get<"name">()) +
        ",\"enabled\":" + (row.get<"enabled">() ? "true" : "false") + ",\"config\":";
    if (protocol == "ExternalIO") {
        result += ProtocolService::externalIoConfigJson(config);
    } else {
        result += config;
    }
    result += ",\"remark\":" + service::utils::jsonQuoted(row.get<"remark">()) +
        ",\"created_at\":" + service::utils::jsonQuoted(row.get<"created_at">()) +
        ",\"updated_at\":" + service::utils::jsonQuoted(row.get<"updated_at">()) + "}";
    return result;
}

} // namespace

ruvia::task<void> ProtocolService::requireExternalIoOutputs(
    ruvia::db_transaction& transaction,
    std::string_view nodeId,
    std::string_view deviceId,
    std::string_view schemeId,
    const ExternalIoConfig& model
) {
    using Binding = service::device::entities::ExternalIoBindingEntity;
    using Source = service::device::entities::ExternalIoSourceEntity;
    if (!model.get<"points">()) {
        co_return;
    }
    using Task = service::edge_node::entities::EdgeTaskEntity;
    const auto pending = co_await transaction.repository<Task>().find({ .where_ = Task::column<"node_id">() == nodeId && Task::column<"task_type">() == service::message::edge::kIoTaskType && Task::column<"status">() != std::string_view("succeeded") && Task::column<"status">() != std::string_view("failed") });
    for (const auto& task : pending) {
        const auto request = std::move(ruvia::parse_json<service::message::edge::IoTaskRequest>(task.get<"request">())).value();
        for (const auto& point : *model.get<"points">()) {
            if (point.get<"channel">().view() == request.get<"channel">().view()) {
                service::common::fail(16009, "该 IO 通道存在未完成的节点控制，请等待结果", 409);
            }
        }
    }
    for (const auto& point : *model.get<"points">()) {
        if (point.get<"kind">().view() != "DO") {
            continue;
        }
        ruvia::db_find_options occupied;
        occupied.where_ = Binding::column<"node_id">() == nodeId && Binding::column<"channel">() == point.get<"channel">().view() && Binding::column<"device_id">() != deviceId;
        ruvia::db_find_options shared;
        shared.where_ = Source::column<"node_id">() == nodeId && Source::column<"protocol_config_id">() == schemeId && Source::column<"device_id">() != deviceId;
        if (co_await transaction.repository<Binding>().exists(occupied) || co_await transaction.repository<Source>().exists(shared)) {
            service::common::fail(16009, "方案中的输出通道已被同节点的其他设备使用", 409);
        }
    }
}

ruvia::task<std::string> ProtocolService::list(
    service::middleware::RequestContext& c,
    std::int64_t page,
    std::int64_t pageSize,
    std::optional<std::string_view> protocol
) {
    page = std::max<std::int64_t>(1, page);
    pageSize = std::clamp<std::int64_t>(pageSize, 1, 1000);
    auto query = protocolSelect(db(c));
    if (protocol && !protocol->empty()) {
        query.and_where(entities::ProtocolConfigEntity::column<"protocol">() == *protocol);
    }
    query.order_by(ruvia::db_expr::column(entities::ProtocolConfigEntity::column_name<"id">()), ruvia::order_direction::desc)
        .limit(static_cast<std::uint64_t>(pageSize))
        .offset(static_cast<std::uint64_t>((page - 1) * pageSize));
    const auto [rows, total] = co_await query.get_many_and_count();

    std::string result = "{\"list\":[";
    bool first = true;
    for (const auto& row : rows) {
        if (!first) {
            result.push_back(',');
        }
        first = false;
        result += itemJson(row);
    }
    result += "],\"total\":" + std::to_string(total) + ",\"page\":" + std::to_string(page) +
        ",\"pageSize\":" + std::to_string(pageSize) + ",\"totalPages\":" +
        std::to_string(total == 0 ? 0 : (total + pageSize - 1) / pageSize) + "}";
    co_return result;
}

ruvia::task<std::string> ProtocolService::detail(service::middleware::RequestContext& c, std::string_view id) {
    auto query = protocolSelect(db(c));
    query.and_where(entities::ProtocolConfigEntity::column<"id">() == id);
    const auto row = co_await query.get_first();
    if (!row) {
        service::common::fail(16001, "协议配置不存在", 404);
    }
    co_return itemJson(*row);
}

ruvia::task<std::string> ProtocolService::options(service::middleware::RequestContext& c, std::string_view protocol, std::int64_t page, std::int64_t pageSize) {
    page = std::max<std::int64_t>(1, page);
    pageSize = std::clamp<std::int64_t>(pageSize, 1, 1000);
    ruvia::db_find_options options;
    options.where_ = entities::ProtocolConfigEntity::column<"deleted_at">().is_null() &&
        entities::ProtocolConfigEntity::column<"protocol">() == protocol &&
        entities::ProtocolConfigEntity::column<"enabled">() == true;
    const std::array<ruvia::db_order_term, 1> findOrder1{ { { entities::ProtocolConfigEntity::column<"name">() } } };
    options.order_ = findOrder1;
    options.limit_ = pageSize;
    options.offset_ = (page - 1) * pageSize;
    const auto [rows, total] = co_await db(c).repository<entities::ProtocolConfigEntity>().find_and_count(options);
    std::string result = "{\"list\":[";
    bool first = true;
    for (const auto& row : rows) {
        if (!first) {
            result.push_back(',');
        }
        first = false;
        result += "{\"id\":" + service::utils::jsonQuoted(row.get<"id">()) +
            ",\"name\":" + service::utils::jsonQuoted(row.get<"name">());
        const auto config = std::move(ruvia::parse_json<DeviceParameterConfiguration>(row.get<"config">())).value();
        if (const auto& identityProperty = config.get<"identityProperty">()) {
            result += ",\"identityProperty\":" + service::utils::jsonQuoted(identityProperty->view());
        }
        result += ",\"parameters\":";
        if (config.get<"parameters">()) {
            const auto json = ruvia::to_json(*config.get<"parameters">());
            result.append(json.data(), json.size());
        } else {
            result += "[]";
        }
        result += "}";
    }
    result += "],\"total\":" + std::to_string(total) + ",\"page\":" + std::to_string(page) +
        ",\"pageSize\":" + std::to_string(pageSize) + "}";
    co_return result;
}

ruvia::task<void> ProtocolService::create(service::middleware::RequestContext& c, const CreateProtocolBody& body) {
    const std::string protocol(body.get<"protocol">().view());
    const std::string name(body.get<"name">().view());
    validateProtocol(protocol);
    validateName(name);
    if (body.is_null<"config">()) {
        service::common::fail(16004, "config 必须是对象", 400);
    }
    if (!body.get<"config">()) {
        service::common::fail(16004, "config 不能为空", 400);
    }
    validateConfig(common::requirePort<common::MqttReportPort>(c, "MQTT report port is not registered"), protocol, *body.get<"config">(), true);
    (void)validateDerivedPoints(common::requirePort<common::DerivedPointPort>(c, "Derived point port is not registered"), *body.get<"config">());
    co_await ensureNameAvailable(c, name, std::nullopt);
    const auto id = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
    const auto& config = body.get<"config">();
    const auto& remark = body.get<"remark">();
    const bool enabled = body.get<"enabled">().value_or(true);
    co_await db(c).in_transaction([&c, &id, &name, &protocol, &config, &remark, enabled](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        entities::ProtocolConfigEntity configuration;
        configuration.set<"id">(id);
        configuration.set<"protocol">(protocol);
        configuration.set<"name">(name);
        configuration.set<"enabled">(enabled);
        configuration.set<"config">(protocol == "ExternalIO" ? externalIoConfigJson(config->view()) : std::string(config->view()));
        configuration.set<"created_by">(c.userId);
        if (remark && !remark->view().empty()) {
            configuration.set<"remark">(remark->view());
        } else {
            configuration.set_null<"remark">();
        }
        (void)co_await transaction.repository<entities::ProtocolConfigEntity>().insert(configuration);
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "protocol", "created", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
    });
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::task<void> ProtocolService::update(service::middleware::RequestContext& c, std::string_view id, const UpdateProtocolBody& body) {
    ruvia::db_find_options options;
    options.where_ = service::common::database::activeId<entities::ProtocolConfigEntity>(id);
    const auto existing = co_await db(c).repository<entities::ProtocolConfigEntity>().find_first(options);
    if (!existing) {
        service::common::fail(16001, "协议配置不存在", 404);
    }
    co_await requireOwner(db(c), c.userId, existing->get<"created_by">());
    const std::string protocol(existing->get<"protocol">());
    if (const auto& requested = body.get<"protocol">()) {
        if (requested->view().empty()) {
            service::common::fail(16003, "protocol 不能为空", 400);
        }
        if (requested->view() != protocol) {
            service::common::fail(16006, "协议类型不可修改", 409);
        }
    }
    if (const auto& name = body.get<"name">()) {
        validateName(name->view());
        co_await ensureNameAvailable(c, name->view(), id);
    }
    const auto events = co_await db(c).in_transaction([&c, id, &body, &options, &protocol](ruvia::db_transaction& transaction) -> ruvia::task<std::vector<std::string>> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        options.lock_ = ruvia::db_lock_options{};
        const auto locked = co_await transaction.repository<entities::ProtocolConfigEntity>().find_first(options);
        if (!locked) {
            service::common::fail(16001, "协议配置不存在", 404);
        }
        if (body.is_null<"config">()) {
            service::common::fail(16004, "config 必须是对象", 400);
        }
        auto nodeIds = co_await edgeNodeReferences(transaction, id).get_scalars<std::string>();
        if (body.get<"config">()) {
            const auto& mqtt = common::requirePort<common::MqttReportPort>(c, "MQTT report port is not registered");
            const auto& derived = common::requirePort<common::DerivedPointPort>(c, "Derived point port is not registered");
            validateConfig(mqtt, protocol, *body.get<"config">(), false);
            const auto previous = std::move(ruvia::json_value::parse(locked->get<"config">())).value();
            std::map<std::string_view, std::string_view> fields;

            (void)previous.for_each_field([&](std::string_view key, const ruvia::json_value& value) {
                fields[key] = value.view();
                return true;
            });
            (void)body.get<"config">()->for_each_field([&](std::string_view key, const ruvia::json_value& value) {
                fields[key] = value.view();
                return true;
            });
            std::string merged = "{";
            for (const auto& [key, value] : fields) {
                if (merged.size() > 1) {
                    merged += ',';
                }
                merged += service::utils::jsonQuoted(key) + ':';
                merged += value;
            }
            merged += '}';
            const auto mergedConfig = std::move(ruvia::json_value::parse(merged)).value();

            if (protocol == "MQTT") {
                validateConfig(mqtt, protocol, mergedConfig, true);
                co_await validateMqttDeviceProperties(mqtt, transaction, id, mergedConfig);
            }
            if (validateDerivedPoints(derived, mergedConfig)) {
                co_await requireEdgeDerivedFunctions(derived, transaction, id, mergedConfig);
            }
            if (protocol == "ExternalIO") {
                validateConfig(mqtt, protocol, mergedConfig, true);
                const auto io = std::move(ruvia::parse_json<ExternalIoConfig>(mergedConfig.view())).value();
                if (!nodeIds.empty()) {
                    using Node = service::edge_node::entities::EdgeNodeEntity;
                    auto query = transaction.repository<Node>().query_builder();
                    query.select({ Node::column<"model">().select(), Node::column<"capability">().select() })
                        .where(Node::column<"id">().in(nodeIds));
                    const auto fetchedNodes = co_await query.get_many();
                    if (fetchedNodes.size() != nodeIds.size()) {
                        service::common::fail(16009, "关联边缘节点不存在", 409);
                    }
                    for (const auto& node : fetchedNodes) {
                        validateExternalIoCapability(io, node.get<"model">(), std::move(ruvia::json_value::parse(node.get<"capability">())).value());
                    }
                }
            }
            co_await validateDeviceDerivedConfigurations(derived, transaction, id, mergedConfig);
        }
        const auto& name = body.get<"name">();
        const auto& remark = body.get<"remark">();
        const auto& config = body.get<"config">();
        const auto& enabled = body.get<"enabled">();
        std::vector<ruvia::db_assignment> changes{ entities::ProtocolConfigEntity::column<"updated_at">().set_now() };
        if (name) {
            changes.push_back(entities::ProtocolConfigEntity::column<"name">().set(name->view()));
        }
        if (enabled) {
            changes.push_back(entities::ProtocolConfigEntity::column<"enabled">().set(*enabled));
        }
        if (config) {
            const auto column = entities::ProtocolConfigEntity::column_name<"config">();
            changes.push_back({ column, ruvia::pg_expr::json_concat(ruvia::db_expr::column(column), ruvia::db_expr::value(config->view()).cast(ruvia::db_data_type::jsonb)) });
        }
        if (body.is_present<"remark">()) {
            changes.push_back(entities::ProtocolConfigEntity::column<"remark">().set(remark && !remark->view().empty() ? ruvia::db_expr::value(remark->view()) : ruvia::db_expr::null()));
        }
        (void)co_await transaction.repository<entities::ProtocolConfigEntity>().update(
            service::common::database::activeId<entities::ProtocolConfigEntity>(id),
            changes
        );
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "protocol", "updated", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
        co_return co_await stageEdgeNodes(c, transaction, std::move(nodeIds));
    });
    co_await service::system::OutboxService::notifyCommitted(c);
    try {
        co_await service::common::requirePort<service::common::TelemetryPort>(c, "Telemetry port is not registered")
            .projectProtocol(service::common::connectionContext(c), id);
    } catch (const std::exception& error) {
        logPostUpdateFailure("telemetry-projection", id, error.what());
    }
    co_await syncEdgeNodes(c, id, events);
}

ruvia::task<void> ProtocolService::createDlt645Point(service::middleware::RequestContext& c, std::string_view id, const CreateDlt645PointBody& body) {
    ruvia::db_find_options options;
    options.where_ = service::common::database::activeId<entities::ProtocolConfigEntity>(id);
    const auto existing = co_await db(c).repository<entities::ProtocolConfigEntity>().find_first(options);
    if (!existing) {
        service::common::fail(16001, "协议配置不存在", 404);
    }
    co_await requireOwner(db(c), c.userId, existing->get<"created_by">());
    const auto events = co_await db(c).in_transaction([&c, id, &body, &options](ruvia::db_transaction& transaction) -> ruvia::task<std::vector<std::string>> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        options.lock_ = ruvia::db_lock_options{};
        const auto configuration = co_await transaction.repository<entities::ProtocolConfigEntity>().find_first(options);
        if (!configuration) {
            service::common::fail(16001, "协议配置不存在", 404);
        }
        if (configuration->get<"protocol">() != "DLT645") {
            service::common::fail(16004, "此点位接口仅支持 DL/T645", 400);
        }
        const auto previous = std::move(ruvia::json_value::parse(configuration->get<"config">())).value();

        const auto points = previous.get<ruvia::json_value>("points").take_value();
        if (!points || !points->is_array()) {
            throw std::runtime_error("invalid stored protocol points");
        }
        const auto pointId = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
        const auto request = ruvia::json_value(body);

        std::string pointJson = "{\"id\":" + service::utils::jsonQuoted(pointId);
        (void)request.for_each_field([&](std::string_view key, const ruvia::json_value& value) {
            if (key != "visible") {
                pointJson += ',' + service::utils::jsonQuoted(key) + ':' + std::string(value.view());
            }
            return true;
        });
        pointJson += '}';
        std::string pointArray = "[";
        (void)points->for_each_element([&](const ruvia::json_value& point) {
            if (pointArray.size() > 1) {
                pointArray += ',';
            }
            pointArray += point.view();
            return true;
        });
        if (pointArray.size() > 1) {
            pointArray += ',';
        }
        pointArray += pointJson + ']';
        std::map<std::string_view, std::string_view> fields;
        (void)previous.for_each_field([&](std::string_view key, const ruvia::json_value& value) {
            fields.emplace(key, value.view());
            return true;
        });
        fields["points"] = pointArray;
        std::string visibility;
        if (!body.get<"visible">()) {
            visibility = "{";
            if (const auto existingVisibility = previous.get<ruvia::json_value>("pointVisibility").take_value()) {
                if (!existingVisibility->is_object()) {
                    throw std::runtime_error("invalid stored point visibility");
                }
                (void)existingVisibility->for_each_field([&](std::string_view key, const ruvia::json_value& value) {
                    if (visibility.size() > 1) {
                        visibility += ',';
                    }
                    visibility += service::utils::jsonQuoted(key) + ':' + std::string(value.view());
                    return true;
                });
            }
            if (visibility.size() > 1) {
                visibility += ',';
            }
            visibility += service::utils::jsonQuoted(pointId) + ":false}";
            fields["pointVisibility"] = visibility;
        }
        std::string merged = "{";
        for (const auto& [key, value] : fields) {
            if (merged.size() > 1) {
                merged += ',';
            }
            merged += service::utils::jsonQuoted(key) + ':';
            merged += value;
        }
        merged += '}';
        const auto parsed = std::move(ruvia::json_value::parse(merged)).value();

        validateConfig(common::requirePort<common::MqttReportPort>(c, "MQTT report port is not registered"), "DLT645", parsed, true);
        (void)validateDerivedPoints(common::requirePort<common::DerivedPointPort>(c, "Derived point port is not registered"), parsed);
        const ruvia::db_assignment configurationChanges[]{
            entities::ProtocolConfigEntity::column<"config">().set(ruvia::db_expr::value(merged).cast(ruvia::db_data_type::jsonb)),
            entities::ProtocolConfigEntity::column<"updated_at">().set_now()
        };
        (void)co_await transaction.repository<entities::ProtocolConfigEntity>().update(
            service::common::database::activeId<entities::ProtocolConfigEntity>(id),
            configurationChanges
        );
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "protocol", "updated", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
        auto nodeIds = co_await edgeNodeReferences(transaction, id).get_scalars<std::string>();
        co_return co_await stageEdgeNodes(c, transaction, std::move(nodeIds));
    });
    co_await service::system::OutboxService::notifyCommitted(c);
    try {
        co_await service::common::requirePort<service::common::TelemetryPort>(c, "Telemetry port is not registered")
            .projectProtocol(service::common::connectionContext(c), id);
    } catch (const std::exception& error) {
        logPostUpdateFailure("telemetry-projection", id, error.what());
    }
    co_await syncEdgeNodes(c, id, events);
}

ruvia::task<void> ProtocolService::remove(service::middleware::RequestContext& c, std::string_view id) {
    co_await db(c).in_transaction([&c, id](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        ruvia::db_find_options options;
        options.where_ = service::common::database::activeId<entities::ProtocolConfigEntity>(id);
        const auto existing = co_await transaction.repository<entities::ProtocolConfigEntity>().find_first(options);
        if (!existing) {
            service::common::fail(16001, "协议配置不存在", 404);
        }
        co_await requireOwner(transaction, c.userId, existing->get<"created_by">());
        ruvia::db_find_options used;
        used.where_ = service::device::entities::DeviceEntity::column<"protocol_config_id">() == id &&
            service::device::entities::DeviceEntity::column<"deleted_at">().is_null();
        if (co_await transaction.repository<service::device::entities::DeviceEntity>().exists(used)) {
            service::common::fail(16008, "协议配置已被设备使用，请先删除关联设备", 409);
        }
        const ruvia::db_assignment deletionChanges[]{
            entities::ProtocolConfigEntity::column<"deleted_at">().set_now(),
            entities::ProtocolConfigEntity::column<"updated_at">().set_now()
        };
        (void)co_await transaction.repository<entities::ProtocolConfigEntity>().update(
            service::common::database::activeId<entities::ProtocolConfigEntity>(id),
            deletionChanges
        );
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "protocol", "deleted", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
    });
    co_await service::system::OutboxService::notifyCommitted(c);
}

} // namespace service::protocol
