#pragma once

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <exception>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/advisory_lock.h"
#include "service/common/feature_ports.h"
#include "service/common/http.h"
#include "service/common/message_collector.h"
#include "service/common/message_envelope.h"
#include "service/common/timestamp.h"
#include "service/common/uuid.h"
#include "service/modules/command/command.entity.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/device/device.error.h"
#include "service/modules/device/device.service.h"
#include "service/modules/device/device.types.h"
#include "service/modules/protocol/protocol.entity.h"
#include "service/modules/sync/sync.entity.h"
#include "service/modules/sync/sync.error.h"
#include "service/modules/sync/sync.types.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/utils/expression.h"
#include "service/utils/number.h"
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
        const auto page = parameters.template get<"page">();
        const auto pageSize = parameters.template get<"pageSize">();
        if (page > INT64_MAX / pageSize) {
            service::common::fail(kSyncValidationError, "分页超出范围", 400);
        }
        const auto actor = co_await accessService_.actor(c, c.userId);
        const auto aclActor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
        ruvia::db_query q;
        auto builder = rulePageQuery(c, q, actor, aclActor, parameters, page, pageSize);
        const auto rows = co_await builder.get_raw_many();

        std::vector<std::pair<std::string, std::string>> points;
        points.reserve(rows.size() * 2);
        for (const auto& row : rows) {
            points.emplace_back(row[2].value().value_or(std::string_view{}), row[4].value().value_or(std::string_view{}));
            points.emplace_back(row[5].value().value_or(std::string_view{}), row[7].value().value_or(std::string_view{}));
        }
        const auto names = co_await pointNames(c, points);

        ruvia::boxed_array<SyncRuleDto> list;
        std::int64_t total = 0;
        for (std::size_t index = 0; index < rows.size(); ++index) {
            const auto& row = rows[index];
            const auto cell = [&row](std::size_t column) {
                return row[column].value().value_or(std::string_view{});
            };
            total = service::utils::parseInt64(row[22].value()).value_or(0);
            auto& item = list.emplace_back();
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
                .template set<"deadband">(number(cell(9)))
                .template set<"status">(cell(10))
                .template set<"createdAt">(cell(11))
                .template set<"updatedAt">(cell(12))
                .template set<"syncStatus">(row[17].value() ? cell(17) : std::string_view("IDLE"))
                .template set<"syncError">(cell(18))
                .template set<"clamped">(cell(25) == "t");
            if (row[23].value()) {
                item.template set<"lowerLimit">(number(cell(23)));
            }
            if (row[24].value()) {
                item.template set<"upperLimit">(number(cell(24)));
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
            total = co_await visibleCount(c, actor, aclActor, parameters);
        }
        SyncRulePageDto result;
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
        const auto derived = co_await derivedPoints(db(c), std::set<std::string, std::less<>>{ std::string(deviceId) });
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
        ruvia::boxed_array<SyncPointDto> result;
        for (const auto* point : ordered) {
            const bool isDerived = derivedIds.contains(point->id);
            result.emplace_back()
                .template set<"id">(point->id)
                .template set<"name">(point->name)
                .template set<"kind">(isDerived ? "derived" : "native")
                .template set<"dataType">(point->dataType)
                .template set<"unit">(point->unit)
                .template set<"writable">(!isDerived && point->writable);
        }
        co_return result;
    }

    template <typename Context>
    ruvia::task<void> create(Context& c, const SyncRuleInput& input) {
        const auto rule = co_await validated(c, input);
        const auto id = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        auto transaction = co_await db(c).begin_transaction();
        co_await transaction.advisory_lock(service::message::lock::kDataSyncRuleWrite);
        co_await ensureConsistent(c, transaction, rule, std::nullopt);
        const std::array<std::string_view, 12> columns{ Rule::column_name<"id">(), Rule::column_name<"name">(), Rule::column_name<"source_device_id">(), Rule::column_name<"source_point_id">(), Rule::column_name<"target_device_id">(), Rule::column_name<"target_point_id">(), Rule::column_name<"expression">(), Rule::column_name<"deadband">(), Rule::column_name<"lower_limit">(), Rule::column_name<"upper_limit">(), Rule::column_name<"status">(), Rule::column_name<"created_by">() };
        ruvia::db_values_builder values(columns);
        values.row({ ruvia::db_expr::value(id).cast(Type::uuid), ruvia::db_expr::value(rule.name), ruvia::db_expr::value(rule.sourceDeviceId).cast(Type::uuid), ruvia::db_expr::value(rule.sourcePointId), ruvia::db_expr::value(rule.targetDeviceId).cast(Type::uuid), ruvia::db_expr::value(rule.targetPointId), ruvia::db_expr::value(rule.expression), ruvia::db_expr::value(rule.deadband).cast(Type::double_), limitValue(rule.lowerLimit), limitValue(rule.upperLimit), ruvia::db_expr::value(rule.status).cast({ .custom_name_ = "status_enum" }), ruvia::db_expr::value(c.userId).cast(Type::uuid) });
        auto insert = transaction.template repository<Rule>().insert_builder();
        insert.insert_from(columns, values.query());
        (void)co_await insert.execute();
        co_await service::auth::ResourceAcl::grantCreatorManage(
            transaction,
            c.template worker_state<service::common::UuidV7State>(),
            c.userId,
            "sync_task",
            id
        );
        co_await transaction.commit();
        co_await service::common::requirePort<service::common::SyncControlPort>(c, "Sync control port is not registered")
            .refresh(service::common::connectionContext(c));
    }

    // 修改规则会清空同步状态：下一条源样本按新定义重新建立基线并写入。
    template <typename Context>
    ruvia::task<void> update(Context& c, std::string_view id, const SyncRuleInput& input) {
        const auto existing = co_await requireRule(c, id);
        const auto aclActor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
        if (!aclActor.superadmin && !co_await service::auth::ResourceAcl::hasAccess(c, aclActor, "sync_task", id, "write")) {
            co_await requireAccess(c, existing.first, existing.second, false);
        }
        const auto rule = co_await validated(c, input);
        auto transaction = co_await db(c).begin_transaction();
        co_await transaction.advisory_lock(service::message::lock::kDataSyncRuleWrite);
        co_await ensureConsistent(c, transaction, rule, std::string(id));
        auto updateBuilder = transaction.template repository<Rule>().update_builder();
        updateBuilder.set({ Rule::column_name<"name">(), ruvia::db_expr::value(rule.name) })
            .set({ Rule::column_name<"source_device_id">(), ruvia::db_expr::value(rule.sourceDeviceId).cast(Type::uuid) })
            .set({ Rule::column_name<"source_point_id">(), ruvia::db_expr::value(rule.sourcePointId) })
            .set({ Rule::column_name<"target_device_id">(), ruvia::db_expr::value(rule.targetDeviceId).cast(Type::uuid) })
            .set({ Rule::column_name<"target_point_id">(), ruvia::db_expr::value(rule.targetPointId) })
            .set({ Rule::column_name<"expression">(), ruvia::db_expr::value(rule.expression) })
            .set({ Rule::column_name<"deadband">(), ruvia::db_expr::value(rule.deadband).cast(Type::double_) })
            .set({ Rule::column_name<"lower_limit">(), limitValue(rule.lowerLimit) })
            .set({ Rule::column_name<"upper_limit">(), limitValue(rule.upperLimit) })
            .set({ Rule::column_name<"status">(), ruvia::db_expr::value(rule.status).cast({ .custom_name_ = "status_enum" }) })
            .set({ Rule::column_name<"updated_at">(), ruvia::db_expr::call("now") })
            .and_where(Rule::column<"id">().to_expr() == ruvia::db_expr::value(id).cast(Type::uuid))
            .and_where(Rule::column<"deleted_at">().to_expr().is_null());
        if ((co_await updateBuilder.execute()).affected_rows() == 0) {
            service::common::fail(kSyncRuleMissing, "同步规则不存在", 404);
        }
        co_await clearState(c, transaction, id);
        co_await transaction.commit();
        co_await service::common::requirePort<service::common::SyncControlPort>(c, "Sync control port is not registered")
            .refresh(service::common::connectionContext(c));
    }

    template <typename Context>
    ruvia::task<void> remove(Context& c, std::string_view id) {
        const auto existing = co_await requireRule(c, id);
        const auto aclActor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
        if (!aclActor.superadmin && !co_await service::auth::ResourceAcl::hasAccess(c, aclActor, "sync_task", id, "manage")) {
            co_await requireAccess(c, existing.first, existing.second, false);
        }
        auto transaction = co_await db(c).begin_transaction();
        auto removal = transaction.template repository<Rule>().update_builder();
        removal.set({ Rule::column_name<"deleted_at">(), ruvia::db_expr::call("now") })
            .set({ Rule::column_name<"updated_at">(), ruvia::db_expr::call("now") })
            .and_where(Rule::column<"id">().to_expr() == ruvia::db_expr::value(id).cast(Type::uuid))
            .and_where(Rule::column<"deleted_at">().to_expr().is_null());
        if ((co_await removal.execute()).affected_rows() == 0) {
            service::common::fail(kSyncRuleMissing, "同步规则不存在", 404);
        }
        co_await clearState(c, transaction, id);
        co_await transaction.commit();
        co_await service::common::requirePort<service::common::SyncControlPort>(c, "Sync control port is not registered")
            .refresh(service::common::connectionContext(c));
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

    static ruvia::db_expr limitValue(const std::optional<double>& limit) {
        return limit ? ruvia::db_expr::value(*limit).cast(Type::double_) : ruvia::db_expr::null().cast(Type::double_);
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
            .expression = service::utils::trim(input.template get<"expression">().view()),
            .deadband = input.template get<"deadband">().value_or(0.0),
            .lowerLimit = input.template get<"lowerLimit">(),
            .upperLimit = input.template get<"upperLimit">(),
            .status = std::string(input.template get<"status">().view()),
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
        auto builder = db(c).template repository<Device>().query_builder();
        builder.select({ { "remote_control", service::device::DeviceAccessService::remoteControlEnabled(Device::column<"protocol_params">().to_expr()) } })
            .where(Device::column<"id">().to_expr() == ruvia::db_expr::value(targetDeviceId).cast(Type::uuid))
            .and_where(Device::column<"deleted_at">().to_expr().is_null());
        const auto rows = co_await builder.get_raw_many();
        const bool remoteControl = !rows.empty() && rows.front()[0].value().value_or(std::string_view{}) == "t";
        if (!service::device::DeviceAccessService::capabilities(decision.actor, decision.level, remoteControl).canCommand) {
            service::common::fail(service::device::kPermissionDeniedErrorCode, "目标设备未开启远程控制或当前账号无下发权限", 403);
        }
    }

    template <typename Context>
    ruvia::task<std::pair<std::string, std::string>> requireRule(Context& c, std::string_view id) {
        auto builder = db(c).template repository<Rule>().query_builder();
        builder.select({ { "source_device_id", Rule::column<"source_device_id">().to_expr().cast(Type::text) }, { "target_device_id", Rule::column<"target_device_id">().to_expr().cast(Type::text) } })
            .where(Rule::column<"id">().to_expr() == ruvia::db_expr::value(id).cast(Type::uuid))
            .and_where(Rule::column<"deleted_at">().to_expr().is_null());
        const auto rows = co_await builder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(kSyncRuleMissing, "同步规则不存在", 404);
        }
        co_return std::pair{ std::string(rows.front()[0].value().value_or(std::string_view{})), std::string(rows.front()[1].value().value_or(std::string_view{})) };
    }

    template <typename Context>
    static ruvia::task<void> clearState(Context& c, ruvia::db_transaction& transaction, std::string_view id) {
        auto removal = transaction.template repository<State>().delete_builder();
        removal.where(State::column<"rule_id">().to_expr() == ruvia::db_expr::value(id).cast(Type::uuid));
        (void)co_await removal.execute();
    }

    // 在规则写锁内校验名称唯一与规则间（含派生点依赖）不成环。
    template <typename Context>
    ruvia::task<void> ensureConsistent(Context& c, ruvia::db_transaction& transaction, const NormalizedRule& rule, const std::optional<std::string>& excluded) {
        auto names = transaction.template repository<Rule>().query_builder();
        names.select({ { "id", Rule::column<"id">().to_expr().cast(Type::text) } })
            .where(Rule::column<"name">().to_expr() == ruvia::db_expr::value(rule.name))
            .and_where(Rule::column<"deleted_at">().to_expr().is_null());
        if (excluded) {
            names.and_where(Rule::column<"id">().to_expr() != ruvia::db_expr::value(*excluded).cast(Type::uuid));
        }
        if (!(co_await names.get_raw_many()).empty()) {
            service::common::fail(kSyncRuleNameTaken, "同步规则名称已存在", 409);
        }
        if (rule.status != "enabled") {
            co_return;
        }
        auto enabled = transaction.template repository<Rule>().query_builder();
        enabled.select({ { "source_device_id", Rule::column<"source_device_id">().to_expr().cast(Type::text) }, { "source_point_id", Rule::column<"source_point_id">().to_expr() }, { "target_device_id", Rule::column<"target_device_id">().to_expr().cast(Type::text) }, { "target_point_id", Rule::column<"target_point_id">().to_expr() } })
            .where(Rule::column<"deleted_at">().to_expr().is_null())
            .and_where(Rule::column<"status">().to_expr().cast(Type::text) == "enabled");
        if (excluded) {
            enabled.and_where(Rule::column<"id">().to_expr() != ruvia::db_expr::value(*excluded).cast(Type::uuid));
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
        for (const auto& [deviceId, derived] : co_await derivedPoints(transaction, sourceDevices)) {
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
        const auto reply = co_await redis(c).command("HGETALL", key);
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
                const auto parsed = ruvia::json_value::parse(entries[index + 1].string()).take_value();
                (void)parsed.for_each_field([&configured](std::string_view id, const ruvia::json_value&) {
                    configured.emplace(id);
                    return true;
                });
                continue;
            }
            if (field.empty() || field.front() == '_') {
                continue;
            }
            const auto parsed = ruvia::json_value::parse(entries[index + 1].string()).take_value();
            if (!parsed.is_object()) {
                continue;
            }
            const auto text = [&parsed](std::string_view name) {
                const auto value = parsed.template get<ruvia::string>(name).take_value();
                return value ? std::string(value->view()) : std::string{};
            };
            CatalogPoint point;
            point.id = std::string(field);
            auto name = text("name");
            point.name = name.empty() ? point.id : std::move(name);
            point.dataType = text("dataType");
            point.unit = text("unit");
            point.writable = text("access") == "rw";
            if (const auto sort = parsed.template get<std::int64_t>("sort").take_value()) {
                point.sort = *sort;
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
    static ruvia::task<std::map<std::string, DerivedInputs, std::less<>>> derivedPoints(Database&& database, const std::set<std::string, std::less<>>& deviceIds) {
        using Model = service::protocol::entities::ProtocolConfigEntity;
        using IoSource = service::device::entities::ExternalIoSourceEntity;
        ruvia::db_query q;
        const auto derivedArray = [&q](const ruvia::db_expr& config) {
            const auto points = ruvia::pg_expr::json_get(config, "derivedPoints").expression(q);
            return ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::call("jsonb_typeof", { points }).expression(q), Op::equal, ruvia::db_expr::value("array").expression(q)).expression(q), points } }, ruvia::db_expr(ruvia::db_expr::value("[]").expression(q)).cast(Type::jsonb).expression(q)).expression(q);
        };
        std::vector<ruvia::db_expr> ids;
        for (const auto& id : deviceIds) {
            ids.push_back(ruvia::db_expr(ruvia::db_expr::value(id).expression(q)).cast(Type::uuid).expression(q));
        }
        const auto combined = ruvia::pg_expr::json_concat(
                                  ruvia::pg_expr::json_concat(derivedArray(Model::column<"config">().with_alias("p").to_expr()), derivedArray(Model::column<"config">().with_alias("io").to_expr())).expression(q),
                                  derivedArray(IoSource::column<"derived_config">().with_alias("s").to_expr())
        )
                                  .expression(q);
        auto builder = database.template repository<Device>().query_builder("d");
        builder.select({ { "id", Device::column<"id">().with_alias("d").to_expr().cast(Type::text).expression(q) }, { "derived", ruvia::db_expr(ruvia::pg_expr::jsonb_build_object({ ruvia::db_expr(ruvia::db_expr::value("derivedPoints").expression(q)).cast(Type::text).expression(q), combined }).expression(q)).cast(Type::text).expression(q) } })
            .template join<Model>(ruvia::db_join_type::left, "p", Model::column<"id">("p") == Device::column<"protocol_config_id">("d"))
            .template join<IoSource>(ruvia::db_join_type::left, "s", IoSource::column<"device_id">("s") == Device::column<"id">("d"))
            .template join<Model>(ruvia::db_join_type::left, "io", Model::column<"id">("io") == IoSource::column<"protocol_config_id">("s"))
            .where(ruvia::db_predicate(ruvia::db_expr::binary(Device::column<"id">().with_alias("d").to_expr(), Op::in, ruvia::db_expr::list(ids).expression(q)).expression(q)));
        std::map<std::string, DerivedInputs, std::less<>> result;
        for (const auto& row : co_await builder.get_raw_many()) {
            const std::string deviceId(row[0].value().value_or(std::string_view{}));
            const auto text = row[1].value().value_or("{}");
            SyncDerivedPoints parsed;
            try {
                parsed = ruvia::parse_json_borrowed<SyncDerivedPoints>(text).take_value();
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
        auto pipeline = redis(c).pipeline();
        for (const auto& [deviceId, pointId] : points) {
            pipeline.command("HGET", service::message::telemetry::latestKey(deviceId), pointId);
        }
        const auto replies = co_await std::move(pipeline).exec();
        for (std::size_t index = 0; index < points.size(); ++index) {
            std::string name = points[index].second;
            if (index < replies.size() && replies[index].kind() == ruvia::redis_value::kind_type::string) {
                const auto parsed = ruvia::json_value::parse(replies[index].string()).take_value();
                if (const auto value = parsed.template get<ruvia::string>("name").take_value(); value && !value->view().empty()) {
                    name = std::string(value->view());
                }
            }
            names.push_back(std::move(name));
        }
        co_return names;
    }

    // 规则可见范围：未删除，源与目标设备都在当前账号的数据范围内，或当前账号被授予了该规则的只读权限；可按名称关键字筛选。
    static void visibleRules(auto& builder, const service::device::DeviceActor& actor, const service::auth::AclActor& aclActor, const SyncListQuery& parameters) {
        const auto rank = std::string_view(service::device::kAccessRankColumn);
        service::device::DeviceAccessService::addScopedDevicesCtes(builder, actor);
        builder.join_cte(ruvia::db_join_type::inner, "scoped_device", "sd", ruvia::db_expr::column(Device::column_name<"id">(), "sd") == Rule::column<"source_device_id">("r").to_expr())
            .join_cte(ruvia::db_join_type::inner, "scoped_device", "td", ruvia::db_expr::column(Device::column_name<"id">(), "td") == Rule::column<"target_device_id">("r").to_expr())
            .and_where(Rule::column<"deleted_at">().with_alias("r").to_expr().is_null());
        if (!aclActor.superadmin) {
            const auto deviceScope = (ruvia::db_expr::column(rank, "sd") > 0) && (ruvia::db_expr::column(rank, "td") > 0);
            const auto ruleGrant = ruvia::db_expr::binary(
                                       Rule::column<"id">("r").to_expr().cast(Type::text),
                                       Op::in,
                                       ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(aclActor, "sync_task", "read"))
            )
                                       .is_true();
            builder.and_where(deviceScope || ruleGrant);
        }
        if (const auto& keyword = parameters.template get<"keyword">(); keyword && !service::utils::trim(keyword->view()).empty()) {
            builder.and_where(Rule::column<"name">("r").ilike("%" + service::utils::trim(keyword->view()) + "%"));
        }
    }

    // 请求页超出末页时窗口计数没有行可携带，单独统计可见规则总数。
    // 查询组合放在普通函数中，协程只负责等待执行：MSVC 14.5x 对含大量临时表达式的协程
    // 无法完成对称转移所需的尾调用（C4737）。渲染的表达式借用 q，q 须存活到查询执行结束。
    template <typename Context>
    static auto rulePageQuery(Context& c, ruvia::db_query& q, const service::device::DeviceActor& actor, const service::auth::AclActor& aclActor, const SyncListQuery& parameters, std::int64_t page, std::int64_t pageSize) {
        using Operation = service::command::entities::CommandOperationEntity;
        auto builder = db(c).template repository<Rule>().query_builder("r");
        const auto timestamp = [&q](const ruvia::db_expr& value) {
            return ruvia::db_expr::call("iot_utc_timestamp", { value }).expression(q);
        };
        builder.select({ { "id", Rule::column<"id">().with_alias("r").to_expr().cast(Type::text).expression(q) }, { "name", Rule::column<"name">().with_alias("r").to_expr() }, { "source_device_id", Rule::column<"source_device_id">().with_alias("r").to_expr().cast(Type::text).expression(q) }, { "source_device_name", ruvia::db_expr::column(Device::column_name<"name">(), "sd").expression(q) }, { "source_point_id", Rule::column<"source_point_id">().with_alias("r").to_expr() }, { "target_device_id", Rule::column<"target_device_id">().with_alias("r").to_expr().cast(Type::text).expression(q) }, { "target_device_name", ruvia::db_expr::column(Device::column_name<"name">(), "td").expression(q) }, { "target_point_id", Rule::column<"target_point_id">().with_alias("r").to_expr() }, { "expression", Rule::column<"expression">().with_alias("r").to_expr() }, { "deadband", Rule::column<"deadband">().with_alias("r").to_expr().cast(Type::text).expression(q) }, { "status", Rule::column<"status">().with_alias("r").to_expr().cast(Type::text).expression(q) }, { "created_at", timestamp(Rule::column<"created_at">().with_alias("r").to_expr()) }, { "updated_at", timestamp(Rule::column<"updated_at">().with_alias("r").to_expr()) }, { "source_value", State::column<"source_value">().with_alias("st").to_expr() }, { "target_value", State::column<"target_value">().with_alias("st").to_expr() }, { "observed_at_ms", State::column<"observed_at_ms">().with_alias("st").to_expr().cast(Type::text).expression(q) }, { "synced_at", timestamp(State::column<"synced_at">().with_alias("st").to_expr()) }, { "sync_status", State::column<"status">().with_alias("st").to_expr() }, { "sync_error", State::column<"error">().with_alias("st").to_expr() }, { "command_id", State::column<"command_id">().with_alias("st").to_expr().cast(Type::text).expression(q) }, { "command_status", Operation::column<"status">().with_alias("co").to_expr() }, { "command_reason", Operation::column<"reason">().with_alias("co").to_expr() }, { "total", ruvia::db_expr(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star().expression(q) }).expression(q)).over(ruvia::db_window_options{}).expression(q)).cast(Type::text).expression(q) }, { "lower_limit", Rule::column<"lower_limit">().with_alias("r").to_expr().cast(Type::text).expression(q) }, { "upper_limit", Rule::column<"upper_limit">().with_alias("r").to_expr().cast(Type::text).expression(q) }, { "clamped", ruvia::db_expr::coalesce({ State::column<"clamped">().with_alias("st").to_expr(), ruvia::db_expr::value(false).expression(q) }).expression(q) } })
            .template join<State>(ruvia::db_join_type::left, "st", State::column<"rule_id">("st") == Rule::column<"id">("r"))
            .template join<Operation>(ruvia::db_join_type::left, "co", Operation::column<"id">("co") == State::column<"command_id">("st"));
        visibleRules(builder, actor, aclActor, parameters);
        builder.order_by(Rule::column<"created_at">().with_alias("r").to_expr(), ruvia::order_direction::desc)
            .add_order_by(Rule::column<"id">().with_alias("r").to_expr(), ruvia::order_direction::desc)
            .limit(static_cast<std::uint64_t>(pageSize))
            .offset(static_cast<std::uint64_t>((page - 1) * pageSize));
        return builder;
    }

    template <typename Context>
    static ruvia::task<std::int64_t> visibleCount(Context& c, const service::device::DeviceActor& actor, const service::auth::AclActor& aclActor, const SyncListQuery& parameters) {
        auto builder = db(c).template repository<Rule>().query_builder("r");
        builder.select({ { "total", ruvia::db_expr::aggregate("count", { ruvia::db_expr::star() }).cast(Type::text) } });
        visibleRules(builder, actor, aclActor, parameters);
        const auto rows = co_await builder.get_raw_many();
        co_return rows.empty() ? 0 : service::utils::parseInt64(rows.front()[0].value()).value_or(0);
    }

    static double number(std::string_view text) {
        return service::utils::decimal(text).value_or(0.0);
    }

    service::device::DeviceAccessService& accessService_;
};

} // namespace service::sync
