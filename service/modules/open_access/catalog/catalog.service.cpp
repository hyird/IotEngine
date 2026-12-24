#include <utility>

#include <ruvia/db_executor.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_scalars.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/infra/database/commit.h"
#include "service/modules/open_access/catalog/catalog.internal.h"
#include "service/modules/open_access/open_access.error.h"
#include "service/modules/open_access/open_access.tables.entity.h"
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
    const auto parsed = ruvia::parse_json<ruvia::model_array<ruvia::model_string>>(json);
    if (!parsed) {
        return {};
    }
    return accessStringSet(*parsed);
}

ruvia::db_predicate activeTarget(std::string_view kind, std::string_view id) {
    using Target = entities::OpenDeliveryTargetEntity;
    return (Target::column<"id">().to_expr() == common::database::uuid(id)) &&
        (Target::column<"kind">().to_expr() == kind) && Target::column<"deleted_at">().is_null();
}

ruvia::task<void> ensureTargetNameAvailable(service::middleware::RequestContext& c, std::string_view kind, std::string_view accessKeyId, std::string_view name, std::optional<std::string_view> except) {
    using Target = entities::OpenDeliveryTargetEntity;
    auto query = db(c).repository<Target>().query_builder();
    query.where(Target::column<"access_key_id">().to_expr() == common::database::uuid(accessKeyId))
        .and_where(Target::column<"kind">().to_expr() == kind)
        .and_where(Target::column<"name">().to_expr() == name)
        .and_where(Target::column<"deleted_at">().is_null());
    if (except) {
        query.and_where(Target::column<"id">().to_expr() != common::database::uuid(*except));
    }
    if (co_await query.get_exists()) {
        common::fail(kConflictErrorCode, kind == "mqtt" ? "同一调用配置下的 MQTT 名称已存在" : "同一调用配置下的 Webhook 名称已存在", 409);
    }
}

ruvia::task<std::string> boundDeviceIds(ruvia::db_transaction& tx, std::string_view keyId, std::string_view previousKeyId) {
    using Binding = entities::OpenAccessKeyDeviceEntity;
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

ruvia::task<void> writeTarget(service::middleware::RequestContext& c, TargetChange change, ruvia::function_ref<ruvia::task<void>(ruvia::db_transaction&)> write) {
    using Key = entities::OpenAccessKeyEntity;
    std::string devices;
    co_await infra::database::commitAndNotify(
        db(c),
        [&](ruvia::db_transaction& tx) -> ruvia::task<void> {
            // 绑定更新先修改密钥行。按固定顺序保护新旧密钥，等并发修改结束后再读
            // 绑定，避免管理请求鉴权时取得的旧集合漏掉刚加入的设备。
            const bool moved = !change.previousKeyId.empty() && ruvia::uuid(change.keyId) != ruvia::uuid(change.previousKeyId);
            const auto id = Key::column<"id">();
            auto keys = tx.repository<Key>().query_builder();
            const auto affected = moved ? (id == change.keyId || id == change.previousKeyId) : id == change.keyId;
            keys.select({ { "id", common::database::text(id.to_expr()) } })
                .where(affected && Key::column<"deleted_at">().is_null())
                .order_by(id.asc())
                .lock({ .mode_ = ruvia::db_row_lock::share });
            if ((co_await keys.get_scalars<std::string>()).size() != (moved ? 2U : 1U)) {
                common::fail(kNotFoundErrorCode, "调用配置不存在", 404);
            }
            co_await write(tx);
            devices = co_await boundDeviceIds(tx, change.keyId, moved ? change.previousKeyId : std::string_view{});
        },
        [&] {
            invalidateTargets(c, devices);
            common::reportsReady(c);
            if (change.grants) {
                common::changed(c, message::live::topic::kAuth);
            }
        }
    );
}

ruvia::task<void> removeTarget(service::middleware::RequestContext& c, std::string_view kind, std::string_view id, std::string_view accessKeyId) {
    auto remove = [&](ruvia::db_transaction& tx) -> ruvia::task<void> {
        using Target = entities::OpenDeliveryTargetEntity;
        auto update = tx.repository<Target>().update_builder();
        update.set(Target::column<"deleted_at">().set_now()).set(Target::column<"updated_at">().set_now()).where(activeTarget(kind, id) && (Target::column<"access_key_id">().to_expr() == common::database::uuid(accessKeyId)));
        if ((co_await update.execute()).affected_rows() == 0) {
            common::fail(kNotFoundErrorCode, kind == "mqtt" ? "MQTT 配置不存在" : "Webhook 不存在", 404);
        }
    };
    co_await writeTarget(c, { .keyId = accessKeyId }, remove);
}

} // namespace service::open_access
