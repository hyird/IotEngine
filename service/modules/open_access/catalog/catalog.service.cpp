#include <utility>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_scalars.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/entities/open_access.entity.h"
#include "service/infra/database/commit.h"
#include "service/modules/open_access/catalog/catalog.internal.h"
#include "service/modules/open_access/open_access.error.h"
#include "service/utils/text.h"

namespace service::open_access {

std::optional<std::string> trimAccessText(const std::optional<ruvia::model_string>& value) {
    if (!value) {
        return std::nullopt;
    }
    auto text = service::utils::trim(value->view());
    return text.empty() ? std::nullopt : std::optional<std::string>(std::move(text));
}

std::set<std::string, std::less<>> accessStringSet(const ruvia::model_array<ruvia::model_string>& values) {
    std::set<std::string, std::less<>> result;
    for (const auto& value : values) {
        result.emplace(value.view());
    }
    return result;
}

std::set<std::string, std::less<>> parseStringArray(std::string_view json) {
    const auto array = ruvia::json_value_view::parse(json);
    std::set<std::string, std::less<>> result;
    if (!array || !array->for_each_element([&](const ruvia::json_value_view& item) {
            auto value = item.get<std::string>();
            if (!value) {
                return false;
            }
            result.emplace(std::move(*value));
            return true;
        })) {
        return {};
    }
    return result;
}

ruvia::db_predicate activeTarget(std::string_view kind, std::string_view id) {
    using Target = service::entities::OpenDeliveryTargetEntity;
    return (Target::column<"id">().to_expr() == common::database::uuid(id)) &&
        (Target::column<"kind">().to_expr() == kind) && Target::column<"deleted_at">().is_null();
}

ruvia::task<service::common::Result<void>> ensureTargetNameAvailable(service::middleware::RequestContext& c, std::string_view kind, std::string_view accessKeyId, std::string_view name, std::optional<std::string_view> except) {
    using Target = service::entities::OpenDeliveryTargetEntity;
    auto query = db(c).repository<Target>().query_builder();
    query.where(Target::column<"access_key_id">().to_expr() == common::database::uuid(accessKeyId))
        .and_where(Target::column<"kind">().to_expr() == kind)
        .and_where(Target::column<"name">().to_expr() == name)
        .and_where(Target::column<"deleted_at">().is_null());
    if (except) {
        query.and_where(Target::column<"id">().to_expr() != common::database::uuid(*except));
    }
    if (co_await query.get_exists()) {
        co_return common::err(kConflictErrorCode, kind == "mqtt" ? "同一调用配置下的 MQTT 名称已存在" : "同一调用配置下的 Webhook 名称已存在", 409);
    }
    co_return service::common::Result<void>{};
}

ruvia::db_predicate realtimeGrant() {
    using Key = service::entities::OpenAccessKeyEntity;
    const auto expiry = Key::column<"expires_at">();
    return Key::column<"status">() == "enabled" && (expiry.is_null() || expiry.to_expr() > ruvia::db_expr::now()) &&
        ruvia::pg_column<Key, "scopes">().json_contains(R"(["device:realtime"])");
}

ruvia::task<std::string> boundDeviceIds(ruvia::db_transaction& tx, std::string_view keyId, std::string_view previousKeyId) {
    using Binding = service::entities::OpenAccessKeyDeviceEntity;
    namespace sql = common::database;
    const auto key = Binding::column<"access_key_id">();
    const auto device = sql::text(Binding::column<"device_id">().to_expr());
    auto query = tx.repository<Binding>().query_builder();
    const auto quantifier = previousKeyId.empty() ? ruvia::db_set_quantifier::all : ruvia::db_set_quantifier::distinct;
    query.select(ruvia::db_expr::aggregate("string_agg", { device, sql::text(",") }, quantifier), "devices")
        .where(key == keyId);
    if (!previousKeyId.empty()) {
        query.or_where(key == previousKeyId);
    }
    co_return (co_await query.get_scalar<std::string>()).value_or("");
}

void invalidateTargets(service::middleware::RequestContext& c, std::string_view deviceIds) {
    if (!deviceIds.empty()) {
        common::policiesChanged(c, message::live::topic::kDeliveryTarget, deviceIds);
    }
    common::changed(c, message::live::topic::kDeliveryTarget);
}

ruvia::task<service::common::Result<void>> writeTarget(service::middleware::RequestContext& c, TargetChange change, ruvia::function_ref<ruvia::task<service::common::Result<void>>(ruvia::db_transaction&)> write) {
    using Key = service::entities::OpenAccessKeyEntity;
    using Target = service::entities::OpenDeliveryTargetEntity;
    namespace sql = common::database;
    const auto reports = [](bool enabled, const auto& events) {
        return std::pair{ enabled && events.contains("device.data.reported"), enabled && events.contains("device.image.reported") };
    };
    std::string devices;
    bool dispatch = false;
    co_return co_await infra::database::commitAndNotify(
        infra::database::onRow<Key>(c, change.keyId),
        [&](ruvia::db_transaction& tx) -> ruvia::task<service::common::Result<void>> {
            // 绑定更新先修改密钥行。按固定顺序保护新旧密钥，等并发修改结束后再读
            // 绑定，避免管理请求鉴权时取得的旧集合漏掉刚加入的设备。
            const bool moved = !change.previousKeyId.empty() && ruvia::uuid(change.keyId) != ruvia::uuid(change.previousKeyId);
            const auto id = Key::column<"id">();
            auto keys = tx.repository<Key>().query_builder();
            const auto affected = moved ? (id == change.keyId || id == change.previousKeyId) : id == change.keyId;
            keys.select({ { "id", sql::text(id.to_expr()) }, { "realtime", realtimeGrant() } })
                .where(affected && Key::column<"deleted_at">().is_null())
                .order_by(id.asc())
                .lock({ .mode_ = ruvia::db_row_lock::share });
            const auto owners = co_await keys.get_raw_many();
            if (owners.size() != (moved ? 2U : 1U)) {
                co_return common::err(kNotFoundErrorCode, "调用配置不存在", 404);
            }
            bool oldEligible = false;
            bool newEligible = false;
            for (const auto owner : owners) {
                const bool allowed = owner.at("realtime").as<bool>().value();
                if (ruvia::uuid(owner.at("id").raw_text().value()) == ruvia::uuid(change.keyId)) {
                    newEligible = allowed;
                } else {
                    oldEligible = allowed;
                }
            }
            if (!moved) {
                oldEligible = newEligible;
            }
            std::pair<bool, bool> before{}, after{};
            if (change.targetId.empty()) {
                dispatch = change.status == "enabled";
                after = reports(newEligible && dispatch, *change.events);
            } else if (moved || change.removed || !change.status.empty() || change.events || !change.transportChanged.empty()) {
                // 只比较本事务真正替换的行。管理页改名不需要读取事件类型或绑定设备。
                const auto transport = change.transportChanged.empty() ? sql::boolean(false) : ruvia::db_expr(change.transportChanged);
                auto current = tx.repository<Target>().query_builder();
                current.select({ { "status", sql::text(Target::column<"status">().to_expr()) }, { "events", sql::text(Target::column<"event_types">().to_expr()) }, { "transport", transport } })
                    .where(sql::activeId<Target>(change.targetId) && Target::column<"access_key_id">() == change.previousKeyId)
                    .lock({ .mode_ = ruvia::db_row_lock::update });
                const auto rows = co_await current.get_raw_many();
                if (rows.empty()) {
                    co_return common::err(kNotFoundErrorCode, "投递目标不存在", 404);
                }
                const auto row = rows.front();
                const bool enabled = row.at("status").raw_text().value() == "enabled";
                const bool active = !change.removed && (change.status.empty() ? enabled : change.status == "enabled");
                const auto events = parseStringArray(row.at("events").raw_text().value());
                before = reports(oldEligible && enabled, events);
                after = reports(newEligible && active, change.events ? *change.events : events);
                dispatch = change.removed || moved || enabled != active ||
                    (active && (row.at("transport").as<bool>().value() || (change.events && events != *change.events)));
            }
            if (auto written = co_await write(tx); !written) {
                co_return written;
            }
            if (before != after || (moved && (before.first || before.second))) {
                const bool old = before.first || before.second;
                const bool next = after.first || after.second;
                devices = co_await boundDeviceIds(tx, next ? change.keyId : change.previousKeyId, moved && old && next ? change.previousKeyId : std::string_view{});
            }
            co_return service::common::Result<void>{};
        },
        [&] {
            invalidateTargets(c, devices);
            if (dispatch) {
                common::reportsReady(c);
            }
            if (change.grants) {
                common::changed(c, message::live::topic::kAuth);
            }
        }
    );
}

ruvia::task<service::common::Result<void>> removeTarget(service::middleware::RequestContext& c, std::string_view kind, std::string_view id, std::string_view accessKeyId) {
    auto remove = [&](ruvia::db_transaction& tx) -> ruvia::task<service::common::Result<void>> {
        using Target = service::entities::OpenDeliveryTargetEntity;
        auto update = tx.repository<Target>().update_builder();
        update.set(Target::column<"deleted_at">().set_now()).set(Target::column<"updated_at">().set_now()).where(activeTarget(kind, id) && (Target::column<"access_key_id">().to_expr() == common::database::uuid(accessKeyId)));
        if ((co_await update.execute()).affected_rows() == 0) {
            co_return common::err(kNotFoundErrorCode, kind == "mqtt" ? "MQTT 配置不存在" : "Webhook 不存在", 404);
        }
        co_return service::common::Result<void>{};
    };
    co_return co_await writeTarget(c, { .keyId = accessKeyId, .previousKeyId = accessKeyId, .targetId = id, .removed = true }, remove);
}

} // namespace service::open_access
