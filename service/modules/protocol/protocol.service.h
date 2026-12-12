#pragma once
#include <algorithm>
#include <array>
#include <cctype>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <initializer_list>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>

#include "service/common/advisory_lock.h"
#include "service/common/database.h"
#include "service/common/derived_point.h"
#include "service/common/feature_ports.h"
#include "service/common/http.h"
#include "service/common/message_collector.h"
#include "service/common/message_edge.h"
#include "service/common/message_envelope.h"
#include "service/common/mqtt_report.h"
#include "service/common/uuid.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/edge_node/edge_node.entity.h"
#include "service/modules/edge_node/edge_node.service.h"
#include "service/modules/link/link.entity.h"
#include "service/modules/protocol/protocol.entity.h"
#include "service/modules/protocol/protocol.error.h"
#include "service/modules/protocol/protocol.types.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/utils/expression.h"
#include "service/utils/json.h"
#include "service/utils/log.h"
#include "service/utils/payload.h"
#include "service/utils/uuid.h"

namespace service::protocol {

class ProtocolService {
  public:
    static void validateMqttDeviceValues(const ruvia::json_value& config, const ruvia::json_value& values);

    // 校验协议配置。complete 为 false 时是 PATCH 片段：只校验出现的字段，MQTT 在合并后整体校验。
    // 字段约束在 protocol.types.h 的各协议 Model；这里只保留 Model 无法声明的规则：需原文案的必填、
    // 已退役字段、json_value 数字字段（保留指数与字符串写法）以及跨字段规则。
    static void validateConfig(std::string_view protocol, const ruvia::json_value& config, bool complete);

    static constexpr std::string_view kStorageIntervalRetired = "配置不允许 storageInterval，请使用 storageIntervalSeconds";

    // 基础设置的采集、快读与存储时间字段：同一规则校验全部协议中出现的字段。
    // 适用范围由运行侧决定：设备自报协议（SL651、MQTT）不按 readInterval 轮询，快读只作用于轮询协议的写入回读。
    static void validateTiming(const ruvia::json_value& config);

    // 校验完整配置中的派生点与点位显示设置，返回是否配置了派生点。
    static bool validateDerivedPoints(const ruvia::json_value& config, std::span<const ruvia::json_value> sources = {});

  private:
    static void validateMqttTopicProperties(std::string_view topic, const ruvia::array<service::common::DeviceParameterDefinition>& properties, bool controlPoints = false);

    struct ConfigField {
        std::string_view name;
        std::string_view message;
    };

    // 顶层配置按字段读取，重复键以最后一次出现为准（与 PostgreSQL jsonb 一致）；Ruvia Model 把重复键
    // 视为结构错误，故解析失败且存在重复键时按最后值去重后再解析一次。嵌套对象的重复键仍是结构错误。
    template <typename Model>
    static std::optional<Model> parseLastValue(const ruvia::json_value& config) {
        try {
            return configurationModel<Model>(config.view());
        } catch (const std::invalid_argument&) {
            // 结构解析失败后，仅为顶层重复字段尝试业务约定的最后值语义。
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

    // Ruvia 对结构错误（类型不符、缺少必填）只报告通用信息；按 fields 顺序单独解析各字段，
    // 找到首个结构出错的字段并返回其原文案，均未定位时返回 fallback。
    template <typename Model>
    static std::string_view structureMessage(const ruvia::json_value& config, std::initializer_list<ConfigField> fields, std::string_view fallback) {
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
    static Model configurationModel(std::string_view text) {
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

    // lastValue 为 false 时保持 Ruvia 的整体解析语义（MQTT 配置历史上即按整体 Model 解析）。
    template <typename Model>
    static Model parseConfig(const ruvia::json_value& config, std::initializer_list<ConfigField> fields, std::string_view fallback, bool lastValue = true) {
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

    [[noreturn]] static void fail(std::string_view message) {
        service::common::fail(16004, message, 400);
    }

    template <typename Message>
        requires requires(const Message& message) { message.view(); }
    [[noreturn]] static void fail(const Message& message) {
        fail(message.view());
    }

    // json_value 数字字段：缺失时通过，出现时须满足 rule。
    static bool numberValid(const std::optional<ruvia::json_value>& value, const auto& rule) {
        return !value || rule(*value);
    }

    static void validateProtocol(std::string_view protocol);

  public:
    // 边缘链路设备的派生点超出所在节点固件公式函数级别（level 0：不支持派生点）的原因。
    struct EdgeDerivedGap {
        unsigned level;
        std::string message;
    };

    // 设备全部派生点（设备型号、外部 IO 方案、设备级）对所在边缘节点的第一个超出级别原因；
    // 在设备写入后、提交前的同一事务内调用，非边缘链路设备为空。
    static ruvia::task<std::optional<EdgeDerivedGap>> deviceEdgeDerivedGap(ruvia::db_transaction& transaction, std::string_view deviceId);

    template <typename Database>
    static ruvia::task<void> requireExternalIoOutputs(Database& database, std::string_view nodeId, std::string_view deviceId, std::string_view schemeId, const ExternalIoConfig& model) {
        using Binding = service::device::entities::ExternalIoBindingEntity;
        using Source = service::device::entities::ExternalIoSourceEntity;
        if (!model.get<"points">()) {
            co_return;
        }
        using Task = service::edge_node::entities::EdgeTaskEntity;
        const auto pending = co_await database.template repository<Task>().find({ .where_ = Task::column<"node_id">() == nodeId && Task::column<"task_type">() == service::message::edge::kIoTaskType && Task::column<"status">() != std::string_view("succeeded") && Task::column<"status">() != std::string_view("failed") });
        for (const auto& task : pending) {
            const auto request = std::move(ruvia::parse_json<service::message::edge::IoTaskRequest>(task.template get<"request">())).value();
            for (const auto& point : *model.get<"points">()) {
                if (point.get<"channel">().view() == request.template get<"channel">().view()) {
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
            if (co_await database.template repository<Binding>().exists(occupied) || co_await database.template repository<Source>().exists(shared)) {
                service::common::fail(16009, "方案中的输出通道已被同节点的其他设备使用", 409);
            }
        }
    }

    static std::string_view externalIoModel(const ExternalIoConfig& config);

    // Historical IO schemes were authored for the sole supported ECM30 layout.
    // Expose that model explicitly while retaining unknown JSON fields and point IDs.
    static std::string externalIoConfigJson(std::string_view text);

    static ruvia::array<ExternalIoHardwareModel> externalIoModels();

    static void validateExternalIoCapability(const ExternalIoConfig& model, std::string_view nodeModel, const ruvia::json_value& capability);

  private:
    static void validateExternalIo(const ruvia::json_value& config, bool complete);

    static void validateName(std::string_view name);

    static void validateMqtt(const ruvia::json_value& config);

    static void validateSl651(const ruvia::json_value& config, bool complete);

    // 要素的跨字段规则：OFFSET 按偏移与长度定位；GUIDE 的引导符须与长度、小数位定义一致。
    static bool sl651ElementValid(const Sl651Element& element);

    // MC/FINS/DLT645 的连接、点位与采集周期在创建和 PATCH 中都必须完整且有效。
    template <typename Config>
    static Config parseIndustrial(const ruvia::json_value& config) {
        constexpr std::string_view invalid = "协议连接或点位配置无效";
        auto typed = parseConfig<Config>(config, {}, invalid);
        if (!typed.template get<"connection">() || !typed.template get<"points">()) {
            fail(invalid);
        }
        return typed;
    }

    template <typename Point>
    static void requireIndustrialPoint(const Point& point, std::set<std::string, std::less<>>& ids) {
        const auto& id = point.template get<"id">();
        if (!id || !ids.emplace(id->view()).second || !point.template get<"name">() || !point.template get<"dataType">()) {
            fail(kIndustrialPointInvalid);
        }
    }

    static std::int64_t industrialWidth(std::string_view type);

    static void validateMc(const ruvia::json_value& config);

    static void validateFins(const ruvia::json_value& config);

    static void validateDlt645(const ruvia::json_value& config);

    static void validateS7(const ruvia::json_value& config, bool complete);

    static void validateModbus(const ruvia::json_value& config, bool complete);

    // 派生点的必填（需原文案）、按计算类型的条件字段、变量绑定与公式编译。
    static void validateDerivedPoint(const DerivedPointDefinition& point, std::set<std::string, std::less<>>& ids);

  public:
    static ExpressionTestResult testExpression(const ExpressionTestBody& body);

    static ExpressionValidateResult validateExpression(const ExpressionValidateBody& body);

    static MqttPreviewResult previewMqtt(const MqttPreviewBody& body);

    static ProtocolService& instance() {
        static thread_local ProtocolService service;
        return service;
    }

    template <typename Context>
    ruvia::task<std::string> list(Context& c, std::int64_t page, std::int64_t pageSize, std::optional<std::string_view> protocol) {
        page = std::max<std::int64_t>(1, page);
        pageSize = std::clamp<std::int64_t>(pageSize, 1, 1000);
        ruvia::db_find_options countOptions;
        countOptions.where_ = entities::ProtocolConfigEntity::column<"deleted_at">().is_null();
        if (protocol && !protocol->empty()) {
            countOptions.where_ = std::move(countOptions.where_) &&
                entities::ProtocolConfigEntity::column<"protocol">() == *protocol;
        }
        const auto total = co_await db(c).template repository<entities::ProtocolConfigEntity>().count(countOptions);

        auto query = protocolSelect(db(c));
        if (protocol && !protocol->empty()) {
            query.and_where(ruvia::db_expr::column(entities::ProtocolConfigEntity::column_name<"protocol">()) == ruvia::db_expr::value(*protocol));
        }
        query.order_by(ruvia::db_expr::column(entities::ProtocolConfigEntity::column_name<"id">()), ruvia::order_direction::desc)
            .limit(static_cast<std::uint64_t>(pageSize))
            .offset(static_cast<std::uint64_t>((page - 1) * pageSize));
        const auto rows = co_await query.get_raw_many();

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

    template <typename Context>
    ruvia::task<std::string> detail(Context& c, std::string_view id) {
        auto query = protocolSelect(db(c));
        query.where(entities::ProtocolConfigEntity::column<"deleted_at">().is_null())
            .and_where(ruvia::db_expr::column(entities::ProtocolConfigEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid))
            .limit(1);
        const auto rows = co_await query.get_raw_many();
        if (rows.empty()) {
            service::common::fail(16001, "协议配置不存在", 404);
        }
        co_return itemJson(rows.front());
    }

    template <typename Context>
    ruvia::task<std::string> options(Context& c, std::string_view protocol, std::int64_t page, std::int64_t pageSize) {
        page = std::max<std::int64_t>(1, page);
        pageSize = std::clamp<std::int64_t>(pageSize, 1, 1000);
        ruvia::db_find_options options;
        options.where_ = entities::ProtocolConfigEntity::column<"deleted_at">().is_null() &&
            entities::ProtocolConfigEntity::column<"protocol">() == protocol &&
            entities::ProtocolConfigEntity::column<"enabled">() == true;
        const auto total = co_await db(c).template repository<entities::ProtocolConfigEntity>().count(options);

        const std::array<ruvia::db_order_term, 1> findOrder1{ { { entities::ProtocolConfigEntity::column<"name">() } } };
        options.order_ = findOrder1;
        options.limit_ = pageSize;
        options.offset_ = (page - 1) * pageSize;
        const auto rows = co_await db(c).template repository<entities::ProtocolConfigEntity>().find(options);
        std::string result = "{\"list\":[";
        bool first = true;
        for (const auto& row : rows) {
            if (!first) {
                result.push_back(',');
            }
            first = false;
            result += "{\"id\":" + service::utils::jsonQuoted(row.template get<"id">()) +
                ",\"name\":" + service::utils::jsonQuoted(row.template get<"name">());
            const auto config = std::move(ruvia::parse_json<service::common::DeviceParameterConfiguration>(row.template get<"config">())).value();
            if (const auto& identityProperty = config.template get<"identityProperty">()) {
                result += ",\"identityProperty\":" + service::utils::jsonQuoted(identityProperty->view());
            }
            result += ",\"parameters\":";
            if (config.template get<"parameters">()) {
                const auto json = ruvia::to_json(*config.template get<"parameters">());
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

    template <typename Context>
    ruvia::task<void> create(Context& c, const CreateProtocolBody& body) {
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
        validateConfig(protocol, *body.get<"config">(), true);
        (void)validateDerivedPoints(*body.get<"config">());
        co_await ensureNameAvailable(c, name, std::nullopt);
        const auto id = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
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
            (void)co_await transaction.template repository<entities::ProtocolConfigEntity>().insert(configuration);
            co_await service::system::OutboxService::enqueueConfigEvent(transaction, "protocol", "created", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        });
        co_await service::system::OutboxService::notifyCommitted(c);
    }

    template <typename Context>
    ruvia::task<void> update(Context& c, std::string_view id, const UpdateProtocolBody& body) {
        ruvia::db_find_options options;
        options.where_ = service::common::database::activeId<entities::ProtocolConfigEntity>(id);
        const auto existing = co_await db(c).template repository<entities::ProtocolConfigEntity>().find_first(options);
        if (!existing) {
            service::common::fail(16001, "协议配置不存在", 404);
        }
        co_await requireOwner(c, c.userId, existing->template get<"created_by">());
        const std::string protocol(existing->template get<"protocol">());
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
        co_await db(c).in_transaction([&c, id, &body, &options, &protocol](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
            options.lock_ = ruvia::db_lock_options{};
            const auto locked = co_await transaction.template repository<entities::ProtocolConfigEntity>().find_first(options);
            if (!locked) {
                service::common::fail(16001, "协议配置不存在", 404);
            }
            if (body.is_null<"config">()) {
                service::common::fail(16004, "config 必须是对象", 400);
            }
            if (body.get<"config">()) {
                validateConfig(protocol, *body.get<"config">(), false);
                const auto previous = std::move(ruvia::json_value::parse(locked->template get<"config">())).value();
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
                    validateConfig(protocol, mergedConfig, true);
                    co_await validateMqttDeviceProperties(transaction, id, mergedConfig);
                }
                if (validateDerivedPoints(mergedConfig)) {
                    co_await requireEdgeDerivedFunctions(transaction, id, mergedConfig);
                }
                if (protocol == "ExternalIO") {
                    validateConfig(protocol, mergedConfig, true);
                    const auto io = std::move(ruvia::parse_json<ExternalIoConfig>(mergedConfig.view())).value();
                    const auto nodes = co_await edgeNodeReferences(transaction, id).get_raw_many();
                    std::vector<std::string> requestedIds;
                    std::vector<ruvia::db_expr> nodeIds;
                    for (const auto& row : nodes) {
                        const auto nodeId = row[0].template as<std::string_view>().value_or(std::string_view{});
                        if (!nodeId.empty() && std::find(requestedIds.begin(), requestedIds.end(), nodeId) == requestedIds.end()) {
                            requestedIds.emplace_back(nodeId);
                            nodeIds.push_back(ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid));
                        }
                    }
                    if (!requestedIds.empty()) {
                        ruvia::db_find_options nodeOptions;
                        nodeOptions.where_ = ruvia::db_expr::binary(service::edge_node::entities::EdgeNodeEntity::column<"id">().to_expr(), ruvia::db_binary_operator::in, ruvia::db_expr::list(nodeIds)).is_true();
                        const auto fetchedNodes = co_await transaction.template repository<service::edge_node::entities::EdgeNodeEntity>().find(nodeOptions);
                        if (fetchedNodes.size() != requestedIds.size()) {
                            service::common::fail(16009, "关联边缘节点不存在", 409);
                        }
                        for (const auto& node : fetchedNodes) {
                            validateExternalIoCapability(io, node.template get<"model">(), std::move(ruvia::json_value::parse(node.template get<"capability">())).value());
                        }
                    }
                }
                co_await validateDeviceDerivedConfigurations(transaction, id, mergedConfig);
            }
            const auto& name = body.get<"name">();
            const auto& remark = body.get<"remark">();
            const auto& config = body.get<"config">();
            const auto& enabled = body.get<"enabled">();
            std::vector<ruvia::db_assignment> changes{ { entities::ProtocolConfigEntity::column_name<"updated_at">(), ruvia::db_expr::now() } };
            if (name) {
                changes.push_back({ entities::ProtocolConfigEntity::column_name<"name">(), ruvia::db_expr::value(name->view()) });
            }
            if (enabled) {
                changes.push_back({ entities::ProtocolConfigEntity::column_name<"enabled">(), ruvia::db_expr::value(*enabled) });
            }
            if (config) {
                const auto column = entities::ProtocolConfigEntity::column_name<"config">();
                changes.push_back({ column, ruvia::pg_expr::json_concat(ruvia::db_expr::column(column), ruvia::db_expr::value(config->view()).cast(ruvia::db_data_type::jsonb)) });
            }
            if (body.is_present<"remark">()) {
                changes.push_back({ entities::ProtocolConfigEntity::column_name<"remark">(), remark && !remark->view().empty() ? ruvia::db_expr::value(remark->view()) : ruvia::db_expr::null() });
            }
            (void)co_await transaction.template repository<entities::ProtocolConfigEntity>().update(
                service::common::database::activeId<entities::ProtocolConfigEntity>(id),
                changes
            );
            co_await service::system::OutboxService::enqueueConfigEvent(transaction, "protocol", "updated", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        });
        co_await service::system::OutboxService::notifyCommitted(c);
        try {
            co_await service::common::requirePort<service::common::TelemetryPort>(c, "Telemetry port is not registered")
                .projectProtocol(service::common::connectionContext(c), id);
        } catch (const std::exception& error) {
            logPostUpdateFailure("telemetry-projection", id, error.what());
        }
        try {
            co_await syncEdgeNodes(c, id);
        } catch (const std::exception& error) {
            logPostUpdateFailure("edge-sync", id, error.what());
        }
    }

    template <typename Context>
    ruvia::task<void> createDlt645Point(Context& c, std::string_view id, const CreateDlt645PointBody& body) {
        ruvia::db_find_options options;
        options.where_ = service::common::database::activeId<entities::ProtocolConfigEntity>(id);
        const auto existing = co_await db(c).template repository<entities::ProtocolConfigEntity>().find_first(options);
        if (!existing) {
            service::common::fail(16001, "协议配置不存在", 404);
        }
        co_await requireOwner(c, c.userId, existing->template get<"created_by">());
        co_await db(c).in_transaction([&c, id, &body, &options](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
            options.lock_ = ruvia::db_lock_options{};
            const auto configuration = co_await transaction.template repository<entities::ProtocolConfigEntity>().find_first(options);
            if (!configuration) {
                service::common::fail(16001, "协议配置不存在", 404);
            }
            if (configuration->template get<"protocol">() != "DLT645") {
                service::common::fail(16004, "此点位接口仅支持 DL/T645", 400);
            }
            const auto previous = std::move(ruvia::json_value::parse(configuration->template get<"config">())).value();

            const auto points = previous.template get<ruvia::json_value>("points").take_value();
            if (!points || !points->is_array()) {
                throw std::runtime_error("invalid stored protocol points");
            }
            const auto pointId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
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
                if (const auto existingVisibility = previous.template get<ruvia::json_value>("pointVisibility").take_value()) {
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

            validateConfig("DLT645", parsed, true);
            (void)validateDerivedPoints(parsed);
            const ruvia::db_assignment configurationChanges[]{
                { entities::ProtocolConfigEntity::column_name<"config">(), ruvia::db_expr::value(merged).cast(ruvia::db_data_type::jsonb) },
                { entities::ProtocolConfigEntity::column_name<"updated_at">(), ruvia::db_expr::now() }
            };
            (void)co_await transaction.template repository<entities::ProtocolConfigEntity>().update(
                service::common::database::activeId<entities::ProtocolConfigEntity>(id),
                configurationChanges
            );
            co_await service::system::OutboxService::enqueueConfigEvent(transaction, "protocol", "updated", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        });
        co_await service::system::OutboxService::notifyCommitted(c);
        try {
            co_await service::common::requirePort<service::common::TelemetryPort>(c, "Telemetry port is not registered")
                .projectProtocol(service::common::connectionContext(c), id);
        } catch (const std::exception& error) {
            logPostUpdateFailure("telemetry-projection", id, error.what());
        }
        try {
            co_await syncEdgeNodes(c, id);
        } catch (const std::exception& error) {
            logPostUpdateFailure("edge-sync", id, error.what());
        }
    }

    template <typename Context>
    ruvia::task<void> remove(Context& c, std::string_view id) {
        co_await db(c).in_transaction([&c, id](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
            ruvia::db_find_options options;
            options.where_ = service::common::database::activeId<entities::ProtocolConfigEntity>(id);
            const auto existing = co_await transaction.template repository<entities::ProtocolConfigEntity>().find_first(options);
            if (!existing) {
                service::common::fail(16001, "协议配置不存在", 404);
            }
            co_await requireOwner(transaction, c.userId, existing->template get<"created_by">());
            ruvia::db_find_options used;
            used.where_ = service::device::entities::DeviceEntity::column<"protocol_config_id">() == id &&
                service::device::entities::DeviceEntity::column<"deleted_at">().is_null();
            if (co_await transaction.template repository<service::device::entities::DeviceEntity>().exists(used)) {
                service::common::fail(16008, "协议配置已被设备使用，请先删除关联设备", 409);
            }
            const ruvia::db_assignment deletionChanges[]{
                { entities::ProtocolConfigEntity::column_name<"deleted_at">(), ruvia::db_expr::now() },
                { entities::ProtocolConfigEntity::column_name<"updated_at">(), ruvia::db_expr::now() }
            };
            (void)co_await transaction.template repository<entities::ProtocolConfigEntity>().update(
                service::common::database::activeId<entities::ProtocolConfigEntity>(id),
                deletionChanges
            );
            co_await service::system::OutboxService::enqueueConfigEvent(transaction, "protocol", "deleted", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        });
        co_await service::system::OutboxService::notifyCommitted(c);
    }

  private:
    static ruvia::task<void> validateMqttDeviceProperties(ruvia::db_transaction& transaction, std::string_view configId, const ruvia::json_value& config);

    static ruvia::task<void> validateDeviceDerivedConfigurations(ruvia::db_transaction& transaction, std::string_view configId, const ruvia::json_value& replacement);

    template <typename Database>
    static auto edgeNodeReferences(Database&& database, std::string_view configId) {
        const auto edgeNodeId =
            ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"edge_node_id">()).cast(ruvia::db_data_type::text);
        auto queryBuilder = database.template repository<service::device::entities::DeviceEntity>().query_builder("d");
        queryBuilder.select({ { "value0", edgeNodeId } }).template join<service::link::entities::LinkEntity>(ruvia::db_join_type::inner, "l", ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"id">()) == ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"link_id">())).template join<service::device::entities::ExternalIoSourceEntity>(ruvia::db_join_type::left, "io", service::device::entities::ExternalIoSourceEntity::column<"device_id">().with_alias("io").to_expr() == service::device::entities::DeviceEntity::column<"id">().with_alias("d").to_expr()).where((ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"protocol_config_id">()) == ruvia::db_expr::value(configId).cast(ruvia::db_data_type::uuid)) || (service::device::entities::ExternalIoSourceEntity::column<"protocol_config_id">().with_alias("io").to_expr() == ruvia::db_expr::value(configId).cast(ruvia::db_data_type::uuid))).and_where(ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"deleted_at">()).is_null()).and_where(ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"execution">()) == "edge").and_where(ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"deleted_at">()).is_null()).and_where(ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"edge_node_id">()).is_not_null()).distinct().order_by(edgeNodeId);
        return queryBuilder;
    }

    // 边缘链路设备及其所在节点、全部派生点来源（设备型号、外部 IO 方案、设备级）；
    // 按 deviceId 或引用 configId（设备型号或外部 IO 方案）的设备筛选。
    static ruvia::task<ruvia::db_rows> edgeDerivedDevices(ruvia::db_transaction& transaction, std::string_view deviceId, std::string_view configId);

    static std::optional<EdgeDerivedGap> edgeDerivedGap(const ruvia::db_row& row, const std::vector<service::common::DerivedPoint>& points);

    // 设备型号或外部 IO 方案替换为 config 后，引用它的边缘设备所在节点必须能计算其派生点。
    static ruvia::task<void> requireEdgeDerivedFunctions(ruvia::db_transaction& transaction, std::string_view configId, const ruvia::json_value& config);

    template <typename Context>
    static ruvia::task<void> syncEdgeNodes(Context& c, std::string_view configId) {
        const auto rows = co_await edgeNodeReferences(db(c), configId).get_raw_many();
        for (const auto& row : rows) {
            const auto nodeId = row[0].template as<std::string_view>().value_or(std::string_view{});
            if (nodeId.empty()) {
                continue;
            }
            try {
                (void)co_await service::edge_node::EdgeService::queueSnapshot(c, nodeId, c.userId);
            } catch (const std::exception& error) {
                LOG_WARN << "protocol edge config sync failed: node=" << nodeId
                         << " config=" << configId << " error=" << error.what();
            }
        }
    }

    static void logPostUpdateFailure(std::string_view stage, std::string_view configId, std::string_view message);

    template <typename Database>
    static auto protocolSelect(Database&& database) {
        using Config = entities::ProtocolConfigEntity;
        auto queryBuilder = database.template repository<entities::ProtocolConfigEntity>().query_builder();
        queryBuilder.select({ { "id", ruvia::db_expr::column(Config::column_name<"id">()).cast(ruvia::db_data_type::text) }, { "protocol", ruvia::db_expr::column(Config::column_name<"protocol">()) }, { "name", ruvia::db_expr::column(Config::column_name<"name">()) }, { "enabled", ruvia::db_expr::column(Config::column_name<"enabled">()) }, { "config", ruvia::db_expr::column(Config::column_name<"config">()) }, { "remark", service::common::database::emptyText(Config::column_name<"remark">()) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(Config::column_name<"created_at">()) }).cast(ruvia::db_data_type::text) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(Config::column_name<"updated_at">()) }).cast(ruvia::db_data_type::text) } }).where(entities::ProtocolConfigEntity::column<"deleted_at">().is_null());
        return queryBuilder;
    }

    static std::string itemJson(const ruvia::db_row& row);

    template <typename Context>
    ruvia::task<void> ensureNameAvailable(Context& c, std::string_view name, std::optional<std::string_view> excludedId) {
        ruvia::db_find_options options;
        options.where_ = entities::ProtocolConfigEntity::column<"deleted_at">().is_null() &&
            entities::ProtocolConfigEntity::column<"name">() == name;
        if (excludedId) {
            options.where_ = std::move(options.where_) && entities::ProtocolConfigEntity::column<"id">() != *excludedId;
        }
        if (co_await db(c).template repository<entities::ProtocolConfigEntity>().exists(options)) {
            service::common::fail(16005, "配置名称已存在", 409);
        }
    }

    template <typename Database>
    static ruvia::task<void> requireOwner(Database& database, std::string_view userId, std::string_view ownerId) {
        if (userId == ownerId) {
            co_return;
        }
        if (!co_await service::auth::AuthService::isSuperAdmin(database, userId)) {
            service::common::fail(16007, "只能修改或删除自己创建的协议配置", 403);
        }
    }
};

} // namespace service::protocol
