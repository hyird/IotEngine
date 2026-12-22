#include "service/features/open_access/access_control.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>
#include <ruvia/redis_executor.h>

#include "service/common/messaging/envelope.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/live/live.processor.h"
#include "service/features/messaging/messaging.processor.h"
#include "service/features/open_access/access.entity.h"
#include "service/features/open_access/access_audit.h"
#include "service/infra/redis/commands.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/open_access/open_access.tables.entity.h"

namespace service::access {

namespace session {
template <typename Context>
static ruvia::task<void> refresh(Context& context, bool onlyIfMissing = false) {
    for (int attempt = 0; attempt < 4; ++attempt) {
        const auto expected = (co_await redis(context).get(service::message::access::session::kActiveVersionKey)).value_or("");
        if (onlyIfMissing && !expected.empty()) {
            co_return;
        }
        const auto expiresAtMs = (ruvia::db_expr::coalesce({ (ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, (service::open_access::entities::OpenAccessKeyEntity::column<"expires_at">("key").to_expr())) * ruvia::db_expr::value(std::int64_t{ 1000 })).cast(ruvia::db_data_type::big_int), ruvia::db_expr::value(std::int64_t{ 0 }) })).cast(ruvia::db_data_type::text);
        const std::array bindingOrder{
            service::open_access::entities::OpenAccessKeyDeviceEntity::column<"device_id">("binding").asc()
        };
        const auto bindingIds = ruvia::pg_expr::jsonb_agg(
            service::open_access::entities::OpenAccessKeyDeviceEntity::column<"device_id">("binding").to_expr().cast(ruvia::db_data_type::text),
            bindingOrder
        );
        const auto bindingIdsOrEmpty = ruvia::db_expr::coalesce({ ruvia::pg_expr::filter(bindingIds, service::open_access::entities::OpenAccessKeyDeviceEntity::column<"device_id">("binding").is_not_null()), (ruvia::db_expr::value("[]")).cast(ruvia::db_data_type::jsonb) });
        auto snapshotBuilder = db(context).template repository<service::open_access::entities::OpenAccessKeyEntity>().query_builder("key");
        snapshotBuilder.select({ service::open_access::entities::OpenAccessKeyEntity::column<"access_key_hash">("key").select(), { "id", (service::open_access::entities::OpenAccessKeyEntity::column<"id">("key").to_expr()).cast(ruvia::db_data_type::text) }, service::open_access::entities::OpenAccessKeyEntity::column<"name">("key").select(), { "status", (service::open_access::entities::OpenAccessKeyEntity::column<"status">("key").to_expr()).cast(ruvia::db_data_type::text) }, { "expires_at_ms", expiresAtMs }, { "scopes", (service::open_access::entities::OpenAccessKeyEntity::column<"scopes">("key").to_expr()).cast(ruvia::db_data_type::text) }, { "device_ids", (bindingIdsOrEmpty).cast(ruvia::db_data_type::text) } }).template join<service::open_access::entities::OpenAccessKeyDeviceEntity>(ruvia::db_join_type::left, "binding", service::open_access::entities::OpenAccessKeyDeviceEntity::column<"access_key_id">("binding") == service::open_access::entities::OpenAccessKeyEntity::column<"id">("key")).where(service::open_access::entities::OpenAccessKeyEntity::column<"deleted_at">("key").is_null()).group_by({ service::open_access::entities::OpenAccessKeyEntity::column<"id">("key").to_expr() }).order_by(service::open_access::entities::OpenAccessKeyEntity::column<"id">("key").asc());
        const auto rows = co_await snapshotBuilder.template get_many<persistence::SessionSnapshot>();

        const auto version = service::infra::nextUuidV7(context.template worker_state<service::common::UuidV7State>());
        const auto versionKey = std::string(service::message::access::session::kVersionPrefix) + version;
        constexpr std::size_t chunkSize = 128;
        for (std::size_t offset = 0; offset < rows.size(); offset += chunkSize) {
            const auto end = std::min(rows.size(), offset + chunkSize);
            std::vector<std::string> encoded;
            std::vector<std::pair<std::string_view, std::string_view>> fields;
            encoded.reserve(end - offset);
            fields.reserve(end - offset);
            for (std::size_t index = offset; index < end; ++index) {
                const auto& row = rows[index];
                encoded.push_back(service::message::access::session::encode(row.template get<"id">(), row.template get<"name">(), row.template get<"status">(), row.template get<"expires_at_ms">(), row.template get<"scopes">(), row.template get<"device_ids">()));
                fields.emplace_back(row.template get<"access_key_hash">(), encoded.back());
            }
            auto batch = redis(context).pipeline();
            batch.hset(versionKey, fields);
            batch.expire(versionKey, std::chrono::seconds(600));
            service::infra::redis::requirePipelineSuccess("stage session projection", co_await std::move(batch).exec());
        }
        if (rows.empty()) {
            (void)co_await redis(context).hset(versionKey, "__ready", "1");
            (void)co_await redis(context).expire(versionKey, std::chrono::seconds(600));
        }
        const auto count = std::to_string(rows.empty() ? 1 : rows.size());
        const std::string_view keys[]{ service::message::access::session::kActiveVersionKey, versionKey };
        const std::string_view args[]{ version, service::message::access::session::kVersionPrefix, "120", expected, count };
        static const ruvia::redis_script script(persistence::kSessionActivateScript);
        const auto reply = co_await redis(context).eval_script(script, keys, args);
        if (reply.is_null()) {
            continue;
        }
        if (!reply.is_string()) {
            service::infra::redis::throwReplyError("activate access-session projection", reply);
        }
        co_await service::live::publish(redis(context), context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, service::message::live::topic::kAccess);
        co_return;
    }
    throw std::runtime_error("access sessions changed repeatedly during publication");
}

ruvia::task<void> ensure(ruvia::web_worker_context& context) {
    if (co_await redis(context).get(service::message::access::session::kActiveVersionKey)) {
        co_return;
    }
    co_await refresh(context, true);
}

ruvia::task<void> applyChanges(ruvia::web_worker_context& context, std::string_view receiptConsumer, const std::vector<message::StreamMessage>& messages) {
    const auto eventIds = service::messaging::idempotency::eventIds(messages);
    const auto pendingIds = co_await service::messaging::idempotency::pending(context, receiptConsumer, eventIds);
    const bool changed = std::ranges::any_of(messages, [&pendingIds](const message::StreamMessage& message) {
        const auto aggregate = message.get("aggregate");
        return service::messaging::idempotency::shouldProcess(message, pendingIds) &&
            (aggregate == "access_key" || aggregate == "device");
    });
    if (changed) {
        co_await refresh(context);
    }
    co_await service::messaging::idempotency::markProcessed(context, receiptConsumer, eventIds);
}
} // namespace session

common::AccessControlPort controlPort() noexcept {
    return { .refresh = [](ruvia::context& context) {
                return session::refresh(context);
            },
             .audit = &AccessAuditor::publish };
}

} // namespace service::access
