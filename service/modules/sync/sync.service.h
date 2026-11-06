#pragma once

#include <algorithm>
#include <array>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <exception>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <system_error>
#include <tuple>
#include <utility>
#include <vector>

#include <ruvia/web/db/db.h>
#include <ruvia/web/db/db_query.h>
#include <ruvia/web/db/db_repository.h>
#include <ruvia/web/model.h>

#include "service/common/http.h"
#include "service/common/message.h"
#include "service/common/timestamp.h"
#include "service/common/uuid.h"
#include "service/modules/command/command.entity.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/device/device.service.h"
#include "service/modules/device/device.types.h"
#include "service/modules/protocol/protocol.entity.h"
#include "service/modules/sync/sync.entity.h"
#include "service/modules/sync/sync.types.h"
#include "service/utils/expression.h"
#include "service/utils/number.h"
#include "service/utils/rpc_client.h"
#include "service/utils/text.h"
#include "service/utils/uuid.h"

namespace service::sync {

// 数据同步规则管理：一条规则把源设备点位（原生或派生）的变化经公式写入另一可写原生点位。
class SyncRuleService final {
    using Op = ruvia::db_binary_operator;
    using Type = ruvia::db_data_type;
    using Rule = entities::DataSyncRuleEntity;
    using State = entities::DataSyncStateEntity;
    using Device = service::device::entities::DeviceEntity;

  public:
    explicit SyncRuleService(service::device::DeviceAccessService& accessService)
        : accessService_(accessService) {}

    static SyncRuleService& instance() {
        static thread_local SyncRuleService service(service::device::DeviceAccessService::instance());
        return service;
    }

    // 只列出源、目标设备均在当前账号数据范围内的规则。
    template <typename Context>
    ruvia::task<SyncRulePageDto> list(Context& c, const SyncListQuery& parameters) {
        const auto page = static_cast<std::int64_t>(*parameters.template get<"page">());
        const auto pageSize = static_cast<std::int64_t>(*parameters.template get<"pageSize">());
        if (page > INT64_MAX / pageSize) {
            service::common::fail(kSyncValidationError, "分页超出范围", 400);
        }
        const auto actor = co_await accessService_.actor(c, c.userId);
        using Operation = service::command::entities::CommandOperationEntity;
        ruvia::db_query q(c.pool());
        auto builder = c.db().template repository<Rule>().query_builder("r");
        const auto timestamp = [&q](ruvia::db_expression value) {
            return q.call("iot_utc_timestamp", { value });
        };
        builder.select({ { "id", q.cast(Rule::column<"id">().expression(q, "r"), Type::text) }, { "name", Rule::column<"name">().expression(q, "r") }, { "source_device_id", q.cast(Rule::column<"source_device_id">().expression(q, "r"), Type::text) }, { "source_device_name", q.column(Device::column_name<"name">(), "sd") }, { "source_point_id", Rule::column<"source_point_id">().expression(q, "r") }, { "target_device_id", q.cast(Rule::column<"target_device_id">().expression(q, "r"), Type::text) }, { "target_device_name", q.column(Device::column_name<"name">(), "td") }, { "target_point_id", Rule::column<"target_point_id">().expression(q, "r") }, { "expression", Rule::column<"expression">().expression(q, "r") }, { "deadband", q.cast(Rule::column<"deadband">().expression(q, "r"), Type::text) }, { "status", q.cast(Rule::column<"status">().expression(q, "r"), Type::text) }, { "created_at", timestamp(Rule::column<"created_at">().expression(q, "r")) }, { "updated_at", timestamp(Rule::column<"updated_at">().expression(q, "r")) }, { "source_value", State::column<"source_value">().expression(q, "st") }, { "target_value", State::column<"target_value">().expression(q, "st") }, { "observed_at_ms", q.cast(State::column<"observed_at_ms">().expression(q, "st"), Type::text) }, { "synced_at", timestamp(State::column<"synced_at">().expression(q, "st")) }, { "sync_status", State::column<"status">().expression(q, "st") }, { "sync_error", State::column<"error">().expression(q, "st") }, { "command_id", q.cast(State::column<"command_id">().expression(q, "st"), Type::text) }, { "command_status", Operation::column<"status">().expression(q, "co") }, { "command_reason", Operation::column<"reason">().expression(q, "co") }, { "total", q.cast(q.over(q.aggregate("count", { q.star() }), ruvia::db_window_options{}), Type::text) }, { "lower_limit", q.cast(Rule::column<"lower_limit">().expression(q, "r"), Type::text) }, { "upper_limit", q.cast(Rule::column<"upper_limit">().expression(q, "r"), Type::text) }, { "clamped", q.coalesce({ State::column<"clamped">().expression(q, "st"), q.value(false) }) } })
            .template join<State>(ruvia::db_join_type::left, "st", q.binary(State::column<"rule_id">().expression(q, "st"), Op::equal, Rule::column<"id">().expression(q, "r")))
            .template join<Operation>(ruvia::db_join_type::left, "co", q.binary(Operation::column<"id">().expression(q, "co"), Op::equal, State::column<"command_id">().expression(q, "st")));
        visibleRules(builder, q, actor, parameters);
        builder.order_by(Rule::column<"created_at">().expression(q, "r"), ruvia::db_order_direction::desc)
            .add_order_by(Rule::column<"id">().expression(q, "r"), ruvia::db_order_direction::desc)
            .limit(static_cast<std::uint64_t>(pageSize))
            .offset(static_cast<std::uint64_t>((page - 1) * pageSize));
        const auto rows = co_await builder.get_raw_many();

        std::vector<std::pair<std::string, std::string>> points;
        points.reserve(rows.size() * 2);
        for (const auto& row : rows) {
            points.emplace_back(row[2].value().value_or(std::string_view{}), row[4].value().value_or(std::string_view{}));
            points.emplace_back(row[5].value().value_or(std::string_view{}), row[7].value().value_or(std::string_view{}));
        }
        const auto names = co_await pointNames(c, points);

        const ruvia::model_options options{ .resource_ = c.arena() };
        ruvia::boxed_array<SyncRuleDto> list(options);
        std::int64_t total = 0;
        for (std::size_t index = 0; index < rows.size(); ++index) {
            const auto& row = rows[index];
            const auto cell = [&row](std::size_t column) {
                return row[column].value().value_or(std::string_view{});
            };
            total = service::utils::parseInt64(row[22].value()).value_or(0);
            auto& item = list.emplace_back(options);
            item.template set<"id">(cell(0))
                .template set<"name">(cell(1))
                .template set<"sourceDeviceId">(cell(2))
                .template set<"sourceDeviceName">(cell(3))
                .template set<"sourcePointId">(cell(4))
                .template set<"sourcePointName">(names[index * 2])
                .template set<"targetDeviceId">(cell(5))
                .template set<"targetDeviceName">(cell(6))
                .template set<"targetPointId">(cell(7))
                .template set<"targetPointName">(names[index * 2 + 1])
                .template set<"expression">(cell(8))
                .template set<"deadband">(ruvia::double_value{ number(cell(9)) })
                .template set<"status">(cell(10))
                .template set<"createdAt">(cell(11))
                .template set<"updatedAt">(cell(12))
                .template set<"syncStatus">(row[17].value() ? cell(17) : std::string_view("IDLE"))
                .template set<"syncError">(cell(18))
                .template set<"clamped">(ruvia::bool_value{ cell(25) == "t" });
            if (row[23].value()) {
                item.template set<"lowerLimit">(ruvia::double_value{ number(cell(23)) });
            }
            if (row[24].value()) {
                item.template set<"upperLimit">(ruvia::double_value{ number(cell(24)) });
            }
            if (row[13].value()) {
                item.template set<"lastSourceValue">(cell(13));
            }
            if (row[14].value()) {
                item.template set<"lastTargetValue">(cell(14));
            }
            if (const auto observed = service::utils::parseInt64(row[15].value()).value_or(0); observed > 0) {
                item.template set<"lastObservedAt">(service::common::utcTimestampFromMilliseconds(observed));
            }
            if (row[16].value()) {
                item.template set<"lastSyncedAt">(cell(16));
            }
            if (row[19].value()) {
                item.template set<"commandId">(cell(19));
            }
            if (row[20].value()) {
                item.template set<"commandStatus">(cell(20));
            }
            if (row[21].value()) {
                item.template set<"commandReason">(cell(21));
            }
        }
        if (rows.empty() && page > 1) {
            total = co_await visibleCount(c, actor, parameters);
        }
        SyncRulePageDto result(options);
        result.template set<"list">(std::move(list))
            .template set<"total">(total)
            .template set<"page">(page)
            .template set<"pageSize">(pageSize)
            .template set<"totalPages">((total + pageSize - 1) / pageSize);
        co_return result;
    }

    // 设备点位目录：原生与派生点位；目标点位只能选择可写的原生点位。
    template <typename Context>
    ruvia::task<ruvia::boxed_array<SyncPointDto>> points(Context& c, std::string_view deviceId) {
        (void)co_await accessService_.require(c, deviceId, service::device::DeviceAccessLevel::view, c.userId);
        const auto catalog = co_await pointCatalog(c, deviceId);
        const auto derived = co_await derivedPoints(c.db(), c.pool(), std::set<std::string, std::less<>>{ std::string(deviceId) });
        std::set<std::string, std::less<>> derivedIds;
        if (const auto found = derived.find(deviceId); found != derived.end()) {
            for (const auto& [id, inputs] : found->second) {
                derivedIds.insert(id);
            }
        }
        std::vector<const CatalogPoint*> ordered;
        ordered.reserve(catalog.size());
        for (const auto& [id, point] : catalog) {
            ordered.push_back(&point);
        }
        std::ranges::sort(ordered, [](const CatalogPoint* left, const CatalogPoint* right) {
            return std::tie(left->sort, left->id) < std::tie(right->sort, right->id);
        });
        const ruvia::model_options options{ .resource_ = c.arena() };
        ruvia::boxed_array<SyncPointDto> result(options);
        for (const auto* point : ordered) {
            const bool isDerived = derivedIds.contains(point->id);
            result.emplace_back(options)
                .template set<"id">(point->id)
                .template set<"name">(point->name)
                .template set<"kind">(isDerived ? "derived" : "native")
                .template set<"dataType">(point->dataType)
                .template set<"unit">(point->unit)
                .template set<"writable">(ruvia::bool_value{ !isDerived && point->writable });
        }
        co_return result;
    }

    template <typename Context>
    ruvia::task<void> create(Context& c, const SyncRuleInput& input) {
        const auto rule = co_await validated(c, input);
        const auto id = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        auto transaction = co_await c.db().begin_transaction();
        co_await transaction.advisory_lock(service::message::lock::kDataSyncRuleWrite);
        co_await ensureConsistent(c, transaction, rule, std::nullopt);
        ruvia::db_query q(c.pool());
        const std::array<std::string_view, 12> columns{ Rule::column_name<"id">(), Rule::column_name<"name">(), Rule::column_name<"source_device_id">(), Rule::column_name<"source_point_id">(), Rule::column_name<"target_device_id">(), Rule::column_name<"target_point_id">(), Rule::column_name<"expression">(), Rule::column_name<"deadband">(), Rule::column_name<"lower_limit">(), Rule::column_name<"upper_limit">(), Rule::column_name<"status">(), Rule::column_name<"created_by">() };
        ruvia::db_values_builder values(columns);
        values.row({ q.cast(q.value(id), Type::uuid), q.value(rule.name), q.cast(q.value(rule.sourceDeviceId), Type::uuid), q.value(rule.sourcePointId), q.cast(q.value(rule.targetDeviceId), Type::uuid), q.value(rule.targetPointId), q.value(rule.expression), q.cast(q.value(rule.deadband), Type::double_value), limitValue(q, rule.lowerLimit), limitValue(q, rule.upperLimit), q.cast(q.value(rule.status), { .custom_name_ = "status_enum" }), q.cast(q.value(c.userId), Type::uuid) });
        auto insert = transaction.template repository<Rule>().insert_builder();
        insert.insert_from(columns, values.query());
        (void)co_await insert.execute();
        co_await transaction.commit();
        (void)co_await service::utils::callRpc(c, service::message::sync::kRpcComponent, service::message::sync::kRefreshOperation, "{}");
    }

    // 修改规则会清空同步状态：下一条源样本按新定义重新建立基线并写入。
    template <typename Context>
    ruvia::task<void> update(Context& c, std::string_view id, const SyncRuleInput& input) {
        const auto existing = co_await requireRule(c, id);
        co_await requireAccess(c, existing.first, existing.second, false);
        const auto rule = co_await validated(c, input);
        auto transaction = co_await c.db().begin_transaction();
        co_await transaction.advisory_lock(service::message::lock::kDataSyncRuleWrite);
        co_await ensureConsistent(c, transaction, rule, std::string(id));
        ruvia::db_query q(c.pool());
        auto updateBuilder = transaction.template repository<Rule>().update_builder();
        updateBuilder.set(Rule::column_name<"name">(), q.value(rule.name))
            .set(Rule::column_name<"source_device_id">(), q.cast(q.value(rule.sourceDeviceId), Type::uuid))
            .set(Rule::column_name<"source_point_id">(), q.value(rule.sourcePointId))
            .set(Rule::column_name<"target_device_id">(), q.cast(q.value(rule.targetDeviceId), Type::uuid))
            .set(Rule::column_name<"target_point_id">(), q.value(rule.targetPointId))
            .set(Rule::column_name<"expression">(), q.value(rule.expression))
            .set(Rule::column_name<"deadband">(), q.cast(q.value(rule.deadband), Type::double_value))
            .set(Rule::column_name<"lower_limit">(), limitValue(q, rule.lowerLimit))
            .set(Rule::column_name<"upper_limit">(), limitValue(q, rule.upperLimit))
            .set(Rule::column_name<"status">(), q.cast(q.value(rule.status), { .custom_name_ = "status_enum" }))
            .set(Rule::column_name<"updated_at">(), q.call("now"))
            .and_where(q.binary(Rule::column<"id">().expression(q), Op::equal, q.cast(q.value(id), Type::uuid)))
            .and_where(q.unary(ruvia::db_unary_operator::is_null, Rule::column<"deleted_at">().expression(q)));
        if ((co_await updateBuilder.execute()).affected_rows() == 0) {
            service::common::fail(kSyncRuleMissing, "同步规则不存在", 404);
        }
        co_await clearState(c, transaction, id);
        co_await transaction.commit();
        (void)co_await service::utils::callRpc(c, service::message::sync::kRpcComponent, service::message::sync::kRefreshOperation, "{}");
    }

    template <typename Context>
    ruvia::task<void> remove(Context& c, std::string_view id) {
        const auto existing = co_await requireRule(c, id);
        co_await requireAccess(c, existing.first, existing.second, false);
        auto transaction = co_await c.db().begin_transaction();
        ruvia::db_query q(c.pool());
        auto removal = transaction.template repository<Rule>().update_builder();
        removal.set(Rule::column_name<"deleted_at">(), q.call("now"))
            .set(Rule::column_name<"updated_at">(), q.call("now"))
            .and_where(q.binary(Rule::column<"id">().expression(q), Op::equal, q.cast(q.value(id), Type::uuid)))
            .and_where(q.unary(ruvia::db_unary_operator::is_null, Rule::column<"deleted_at">().expression(q)));
        if ((co_await removal.execute()).affected_rows() == 0) {
            service::common::fail(kSyncRuleMissing, "同步规则不存在", 404);
        }
        co_await clearState(c, transaction, id);
        co_await transaction.commit();
        (void)co_await service::utils::callRpc(c, service::message::sync::kRpcComponent, service::message::sync::kRefreshOperation, "{}");
    }

  private:
    struct NormalizedRule {
        std::string name;
        std::string sourceDeviceId;
        std::string sourcePointId;
        std::string targetDeviceId;
        std::string targetPointId;
        std::string expression;
        double deadband{};
        std::optional<double> lowerLimit;
        std::optional<double> upperLimit;
        std::string status;
    };

    static ruvia::db_expression limitValue(ruvia::db_query& q, const std::optional<double>& limit) {
        return limit ? q.cast(q.value(*limit), Type::double_value) : q.cast(q.null_value(), Type::double_value);
    }

    struct CatalogPoint {
        std::string id;
        std::string name;
        std::string dataType;
        std::string unit;
        bool writable{};
        std::int64_t sort{};
    };

    // 每个派生点的同设备输入点位。
    using DerivedInputs = std::map<std::string, std::vector<std::string>, std::less<>>;

    static void validateExpression(std::string_view text) {
        try {
            const service::utils::Expression expression(text);
            if (expression.variables().size() != 1 || expression.variables().front() != "x") {
                service::common::fail(kSyncExpressionInvalid, "公式必须且只能引用变量 x", 400);
            }
        } catch (const std::invalid_argument& error) {
            service::common::fail(kSyncExpressionInvalid, error.what(), 400);
        }
    }

    // 字段归一化、表达式、业务权限与点位目录校验（不含需要串行化的名称唯一与成环校验）。
    template <typename Context>
    ruvia::task<NormalizedRule> validated(Context& c, const SyncRuleInput& input) {
        NormalizedRule rule{
            .name = service::utils::trim(input.template get<"name">().view()),
            .sourceDeviceId = std::string(input.template get<"sourceDeviceId">().view()),
            .sourcePointId = std::string(input.template get<"sourcePointId">().view()),
            .targetDeviceId = std::string(input.template get<"targetDeviceId">().view()),
            .targetPointId = std::string(input.template get<"targetPointId">().view()),
            .expression = service::utils::trim(input.template get<"expression">()->view()),
            .deadband = input.template get<"deadband">() ? input.template get<"deadband">()->value_ : 0.0,
            .lowerLimit = input.template get<"lowerLimit">() ? std::optional<double>(input.template get<"lowerLimit">()->value_) : std::nullopt,
            .upperLimit = input.template get<"upperLimit">() ? std::optional<double>(input.template get<"upperLimit">()->value_) : std::nullopt,
            .status = std::string(input.template get<"status">()->view()),
        };
        if (rule.expression.empty()) {
            rule.expression = "x";
        }
        if (!std::isfinite(rule.deadband) || rule.deadband < 0) {
            service::common::fail(kSyncValidationError, "死区必须是不小于 0 的有限数值", 400);
        }
        if ((rule.lowerLimit && !std::isfinite(*rule.lowerLimit)) || (rule.upperLimit && !std::isfinite(*rule.upperLimit))) {
            service::common::fail(kSyncValidationError, "写入上下限必须是有限数值", 400);
        }
        if (rule.lowerLimit && rule.upperLimit && *rule.lowerLimit > *rule.upperLimit) {
            service::common::fail(kSyncValidationError, "写入下限不能大于上限", 400);
        }
        if (rule.sourceDeviceId == rule.targetDeviceId && rule.sourcePointId == rule.targetPointId) {
            service::common::fail(kSyncPointInvalid, "源点位与目标点位不能相同", 400);
        }
        validateExpression(rule.expression);
        co_await requireAccess(c, rule.sourceDeviceId, rule.targetDeviceId, rule.status == "enabled");
        const auto sourceCatalog = co_await pointCatalog(c, rule.sourceDeviceId);
        if (!sourceCatalog.contains(rule.sourcePointId)) {
            service::common::fail(kSyncPointInvalid, "源点位不在源设备点位目录中", 400);
        }
        const auto targetCatalog = co_await pointCatalog(c, rule.targetDeviceId);
        const auto target = targetCatalog.find(rule.targetPointId);
        if (target == targetCatalog.end() || !target->second.writable) {
            service::common::fail(kSyncPointInvalid, "目标点位必须是目标设备的可写原生点位", 400);
        }
        co_return rule;
    }

    // 源设备需可查看；目标设备需可操作，启用规则还需目标设备开启远程控制且账号具备下发权限。
    template <typename Context>
    ruvia::task<void> requireAccess(Context& c, std::string_view sourceDeviceId, std::string_view targetDeviceId, bool requireCommand) {
        (void)co_await accessService_.require(c, sourceDeviceId, service::device::DeviceAccessLevel::view, c.userId);
        const auto decision = co_await accessService_.require(c, targetDeviceId, service::device::DeviceAccessLevel::operate, c.userId);
        if (!requireCommand) {
            co_return;
        }
        ruvia::db_query q(c.pool());
        auto builder = c.db().template repository<Device>().query_builder();
        builder.select({ { "remote_control", service::device::DeviceAccessService::remoteControlEnabled(q, Device::column<"protocol_params">().expression(q)) } })
            .where(q.binary(Device::column<"id">().expression(q), Op::equal, q.cast(q.value(targetDeviceId), Type::uuid)))
            .and_where(q.unary(ruvia::db_unary_operator::is_null, Device::column<"deleted_at">().expression(q)));
        const auto rows = co_await builder.get_raw_many();
        const bool remoteControl = !rows.empty() && rows.front()[0].value().value_or(std::string_view{}) == "t";
        if (!service::device::DeviceAccessService::capabilities(decision.actor, decision.level, remoteControl).canCommand) {
            service::common::fail(18005, "目标设备未开启远程控制或当前账号无下发权限", 403);
        }
    }

    template <typename Context>
    ruvia::task<std::pair<std::string, std::string>> requireRule(Context& c, std::string_view id) {
        ruvia::db_query q(c.pool());
        auto builder = c.db().template repository<Rule>().query_builder();
        builder.select({ { "source_device_id", q.cast(Rule::column<"source_device_id">().expression(q), Type::text) }, { "target_device_id", q.cast(Rule::column<"target_device_id">().expression(q), Type::text) } })
            .where(q.binary(Rule::column<"id">().expression(q), Op::equal, q.cast(q.value(id), Type::uuid)))
            .and_where(q.unary(ruvia::db_unary_operator::is_null, Rule::column<"deleted_at">().expression(q)));
        const auto rows = co_await builder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(kSyncRuleMissing, "同步规则不存在", 404);
        }
        co_return std::pair{ std::string(rows.front()[0].value().value_or(std::string_view{})), std::string(rows.front()[1].value().value_or(std::string_view{})) };
    }

    template <typename Context>
    static ruvia::task<void> clearState(Context& c, ruvia::db_transaction& transaction, std::string_view id) {
        ruvia::db_query q(c.pool());
        auto removal = transaction.template repository<State>().delete_builder();
        removal.where(q.binary(State::column<"rule_id">().expression(q), Op::equal, q.cast(q.value(id), Type::uuid)));
        (void)co_await removal.execute();
    }

    // 在规则写锁内校验名称唯一与规则间（含派生点依赖）不成环。
    template <typename Context>
    ruvia::task<void> ensureConsistent(Context& c, ruvia::db_transaction& transaction, const NormalizedRule& rule, const std::optional<std::string>& excluded) {
        ruvia::db_query q(c.pool());
        auto names = transaction.template repository<Rule>().query_builder();
        names.select({ { "id", q.cast(Rule::column<"id">().expression(q), Type::text) } })
            .where(q.binary(Rule::column<"name">().expression(q), Op::equal, q.value(rule.name)))
            .and_where(q.unary(ruvia::db_unary_operator::is_null, Rule::column<"deleted_at">().expression(q)));
        if (excluded) {
            names.and_where(q.binary(Rule::column<"id">().expression(q), Op::not_equal, q.cast(q.value(*excluded), Type::uuid)));
        }
        if (!(co_await names.get_raw_many()).empty()) {
            service::common::fail(kSyncRuleNameTaken, "同步规则名称已存在", 409);
        }
        if (rule.status != "enabled") {
            co_return;
        }
        ruvia::db_query r(c.pool());
        auto enabled = transaction.template repository<Rule>().query_builder();
        enabled.select({ { "source_device_id", r.cast(Rule::column<"source_device_id">().expression(r), Type::text) }, { "source_point_id", Rule::column<"source_point_id">().expression(r) }, { "target_device_id", r.cast(Rule::column<"target_device_id">().expression(r), Type::text) }, { "target_point_id", Rule::column<"target_point_id">().expression(r) } })
            .where(r.unary(ruvia::db_unary_operator::is_null, Rule::column<"deleted_at">().expression(r)))
            .and_where(r.binary(r.cast(Rule::column<"status">().expression(r), Type::text), Op::equal, r.value("enabled")));
        if (excluded) {
            enabled.and_where(r.binary(Rule::column<"id">().expression(r), Op::not_equal, r.cast(r.value(*excluded), Type::uuid)));
        }
        SyncPropagationGraph graph;
        std::set<std::string, std::less<>> sourceDevices{ rule.sourceDeviceId };
        for (const auto& row : co_await enabled.get_raw_many()) {
            const auto cell = [&row](std::size_t index) {
                return std::string(row[index].value().value_or(std::string_view{}));
            };
            graph.ruleTargets[{ cell(0), cell(1) }].push_back({ cell(2), cell(3) });
            sourceDevices.insert(cell(0));
        }
        for (const auto& [deviceId, derived] : co_await derivedPoints(transaction, c.pool(), sourceDevices)) {
            for (const auto& [derivedId, inputs] : derived) {
                for (const auto& input : inputs) {
                    graph.derivedDependents[{ deviceId, input }].push_back({ deviceId, derivedId });
                }
            }
        }
        if (graph.reaches({ rule.targetDeviceId, rule.targetPointId }, { rule.sourceDeviceId, rule.sourcePointId })) {
            service::common::fail(kSyncRuleCycle, "规则之间形成同步回路：目标点位的变化最终会回写源点位", 409);
        }
    }

    // 设备点位目录来自设备最新值投影：_element_ids 为当前配置点位，access=rw 表示可写原生点位。
    template <typename Context>
    static ruvia::task<std::map<std::string, CatalogPoint, std::less<>>> pointCatalog(Context& c, std::string_view deviceId) {
        const auto key = service::message::telemetry::latestKey(deviceId);
        const std::vector<std::string_view> command{ "HGETALL", key };
        const auto reply = co_await c.redis().command(command);
        std::map<std::string, CatalogPoint, std::less<>> result;
        if (reply.kind() != ruvia::redis_value::kind_type::array) {
            co_return result;
        }
        std::set<std::string, std::less<>> configured;
        bool hasConfigured = false;
        const auto& entries = reply.array();
        for (std::size_t index = 0; index + 1 < entries.size(); index += 2) {
            if (entries[index].kind() != ruvia::redis_value::kind_type::string || entries[index + 1].kind() != ruvia::redis_value::kind_type::string) {
                continue;
            }
            const auto field = entries[index].string();
            if (field == "_element_ids") {
                hasConfigured = true;
                const auto parsed = ruvia::json_value::parse(entries[index + 1].string());
                (void)parsed.for_each_field([&configured](std::string_view id, const ruvia::json_value&) {
                    configured.emplace(id);
                    return true;
                });
                continue;
            }
            if (field.empty() || field.front() == '_') {
                continue;
            }
            const auto parsed = ruvia::json_value::parse(entries[index + 1].string());
            if (!parsed.is_object()) {
                continue;
            }
            const auto text = [&parsed](std::string_view name) {
                const auto value = parsed.template get<ruvia::string>(name).value();
                return value ? std::string(value->view()) : std::string{};
            };
            CatalogPoint point;
            point.id = std::string(field);
            point.name = text("name").empty() ? point.id : text("name");
            point.dataType = text("dataType");
            point.unit = text("unit");
            point.writable = text("access") == "rw";
            if (const auto sort = parsed.template get<ruvia::int64>("sort").value()) {
                point.sort = static_cast<std::int64_t>(*sort);
            }
            result.insert_or_assign(point.id, std::move(point));
        }
        if (!hasConfigured) {
            result.clear();
        } else {
            std::erase_if(result, [&configured](const auto& entry) {
                return !configured.contains(entry.first);
            });
        }
        co_return result;
    }

    // 设备型号、外部 IO 方案与设备级的派生点定义；输入点位均属于同一设备。
    // 由调用方提供数据库句柄：规则写事务内必须复用同一事务连接。
    template <typename Database>
    static ruvia::task<std::map<std::string, DerivedInputs, std::less<>>> derivedPoints(Database&& database, std::pmr::memory_resource* resource, const std::set<std::string, std::less<>>& deviceIds) {
        using Model = service::protocol::entities::ProtocolConfigEntity;
        using IoSource = service::device::entities::ExternalIoSourceEntity;
        ruvia::db_query q(resource);
        const auto derivedArray = [&q](ruvia::db_expression config) {
            const auto points = q.binary(config, Op::json_get, q.cast(q.value("derivedPoints"), Type::text));
            return q.case_when({ { q.binary(q.call("jsonb_typeof", { points }), Op::equal, q.value("array")), points } }, q.cast(q.value("[]"), Type::jsonb));
        };
        std::vector<ruvia::db_expression> ids;
        for (const auto& id : deviceIds) {
            ids.push_back(q.cast(q.value(id), Type::uuid));
        }
        const auto combined = q.binary(q.binary(derivedArray(Model::column<"config">().expression(q, "p")), Op::json_concat, derivedArray(Model::column<"config">().expression(q, "io"))), Op::json_concat, derivedArray(IoSource::column<"derived_config">().expression(q, "s")));
        auto builder = database.template repository<Device>().query_builder("d");
        builder.select({ { "id", q.cast(Device::column<"id">().expression(q, "d"), Type::text) }, { "derived", q.cast(q.call("jsonb_build_object", { q.cast(q.value("derivedPoints"), Type::text), combined }), Type::text) } })
            .template join<Model>(ruvia::db_join_type::left, "p", q.binary(Model::column<"id">().expression(q, "p"), Op::equal, Device::column<"protocol_config_id">().expression(q, "d")))
            .template join<IoSource>(ruvia::db_join_type::left, "s", q.binary(IoSource::column<"device_id">().expression(q, "s"), Op::equal, Device::column<"id">().expression(q, "d")))
            .template join<Model>(ruvia::db_join_type::left, "io", q.binary(Model::column<"id">().expression(q, "io"), Op::equal, IoSource::column<"protocol_config_id">().expression(q, "s")))
            .where(q.binary(Device::column<"id">().expression(q, "d"), Op::in, q.list(ids)));
        std::map<std::string, DerivedInputs, std::less<>> result;
        for (const auto& row : co_await builder.get_raw_many()) {
            const std::string deviceId(row[0].value().value_or(std::string_view{}));
            const std::string text(row[1].value().value_or("{}"));
            SyncDerivedPoints parsed;
            try {
                parsed = ruvia::from_json<SyncDerivedPoints>(text);
            } catch (const std::exception&) {
                service::common::fail(kSyncPointInvalid, "设备派生点配置无效", 400);
            }
            auto& inputs = result[deviceId];
            if (!parsed.get<"derivedPoints">()) {
                continue;
            }
            for (const auto& point : *parsed.get<"derivedPoints">()) {
                if (!point.get<"id">()) {
                    continue;
                }
                auto& entry = inputs[std::string(point.get<"id">()->view())];
                if (point.get<"inputs">()) {
                    for (const auto& input : *point.get<"inputs">()) {
                        if (input.get<"pointId">()) {
                            entry.emplace_back(input.get<"pointId">()->view());
                        }
                    }
                }
            }
        }
        co_return result;
    }

    // 列表点位名称：一次管线读取全部 (设备, 点位)；目录缺失时显示点位 ID。
    template <typename Context>
    static ruvia::task<std::vector<std::string>> pointNames(Context& c, const std::vector<std::pair<std::string, std::string>>& points) {
        std::vector<std::string> names;
        names.reserve(points.size());
        if (points.empty()) {
            co_return names;
        }
        auto pipeline = c.redis().pipeline();
        std::vector<std::string> keys;
        keys.reserve(points.size());
        for (const auto& [deviceId, pointId] : points) {
            keys.push_back(service::message::telemetry::latestKey(deviceId));
            pipeline.command("HGET", keys.back(), pointId);
        }
        const auto replies = co_await std::move(pipeline).exec();
        for (std::size_t index = 0; index < points.size(); ++index) {
            std::string name = points[index].second;
            if (index < replies.size() && replies[index].kind() == ruvia::redis_value::kind_type::string) {
                const auto parsed = ruvia::json_value::parse(replies[index].string());
                if (const auto value = parsed.template get<ruvia::string>("name").value(); value && !value->view().empty()) {
                    name = std::string(value->view());
                }
            }
            names.push_back(std::move(name));
        }
        co_return names;
    }

    // 规则可见范围：未删除，源与目标设备都在当前账号的数据范围内；可按名称关键字筛选。
    static void visibleRules(auto& builder, ruvia::db_query& q, const service::device::DeviceActor& actor, const SyncListQuery& parameters) {
        const auto rank = std::string_view(service::device::kAccessRankColumn);
        service::device::DeviceAccessService::addScopedDevicesCtes(builder, q, actor);
        builder.join_cte(ruvia::db_join_type::inner, "scoped_device", "sd", q.binary(q.column(Device::column_name<"id">(), "sd"), Op::equal, Rule::column<"source_device_id">().expression(q, "r")))
            .join_cte(ruvia::db_join_type::inner, "scoped_device", "td", q.binary(q.column(Device::column_name<"id">(), "td"), Op::equal, Rule::column<"target_device_id">().expression(q, "r")))
            .and_where(q.unary(ruvia::db_unary_operator::is_null, Rule::column<"deleted_at">().expression(q, "r")))
            .and_where(q.binary(q.column(rank, "sd"), Op::greater, q.value(0)))
            .and_where(q.binary(q.column(rank, "td"), Op::greater, q.value(0)));
        if (const auto& keyword = parameters.template get<"keyword">(); keyword && !service::utils::trim(keyword->view()).empty()) {
            builder.and_where(q.binary(Rule::column<"name">().expression(q, "r"), Op::i_like, q.value("%" + service::utils::trim(keyword->view()) + "%")));
        }
    }

    // 请求页超出末页时窗口计数没有行可携带，单独统计可见规则总数。
    template <typename Context>
    static ruvia::task<std::int64_t> visibleCount(Context& c, const service::device::DeviceActor& actor, const SyncListQuery& parameters) {
        ruvia::db_query q(c.pool());
        auto builder = c.db().template repository<Rule>().query_builder("r");
        builder.select({ { "total", q.cast(q.aggregate("count", { q.star() }), Type::text) } });
        visibleRules(builder, q, actor, parameters);
        const auto rows = co_await builder.get_raw_many();
        co_return rows.empty() ? 0 : service::utils::parseInt64(rows.front()[0].value()).value_or(0);
    }

    static double number(std::string_view text) {
        double value{};
        const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
        return error == std::errc{} && end == text.data() + text.size() ? value : 0.0;
    }

    service::device::DeviceAccessService& accessService_;
};

} // namespace service::sync
