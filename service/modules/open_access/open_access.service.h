#pragma once

#include <array>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/task.h>

#include "service/common/database/expression.h"
#include "service/middleware/request_context.h"
#include "service/modules/device/device.service.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/device/device.types.h"
#include "service/modules/open_access/open_access.types.h"
#include "service/utils/crypto.h"

namespace service::open_access {

inline std::string generateAccessKey() {
    std::array<std::byte, 24> random;
    if (!ruvia::fill_random_bytes(random)) {
        throw std::runtime_error("access-key random generation failed");
    }
    return "ak_" + ruvia::encode_lower_hex(random);
}

class AccessService final {
  public:
    static ruvia::task<std::string> listKeys(service::middleware::RequestContext& c);
    static ruvia::task<std::string> deviceOptions(service::middleware::RequestContext& c);
    static ruvia::task<std::string> createKey(service::middleware::RequestContext& c, const CreateAccessKeyBody& payload);
    static ruvia::task<void> updateKey(service::middleware::RequestContext& c, std::string_view id, const UpdateAccessKeyBody& payload);
    static ruvia::task<std::string> rotateKey(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<void> removeKey(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<std::string> listWebhooks(service::middleware::RequestContext& c, const WebhookQueryParams& filters);
    static ruvia::task<std::string> createWebhook(service::middleware::RequestContext& c, const CreateWebhookBody& payload);
    static ruvia::task<void> updateWebhook(service::middleware::RequestContext& c, std::string_view id, const UpdateWebhookBody& payload);
    static ruvia::task<void> removeWebhook(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<ruvia::model_boxed_array<MqttItem>> listMqtt(service::middleware::RequestContext& c, const WebhookQueryParams& filters);
    static ruvia::task<void> saveMqtt(service::middleware::RequestContext& c, std::optional<std::string_view> id, const MqttSaveBody& payload);
    static ruvia::task<void> removeMqtt(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<std::string> listLogs(service::middleware::RequestContext& c, const AccessLogParams& filters);

    static ruvia::task<AccessSession> authenticate(ruvia::context& c, std::string_view requiredScope);
    static ruvia::task<void> audit(
        ruvia::context& c,
        std::string_view action,
        const AccessSession& session,
        std::string_view deviceId = {},
        std::string_view requestPayload = "{}",
        std::string_view responsePayload = "{}"
    );
    static ruvia::task<std::string> publicDevices(ruvia::context& c, const AccessSession& session);
    static ruvia::task<std::string> publicRealtime(ruvia::context& c, const AccessSession& session, std::string_view deviceId);
    static ruvia::task<std::string> publicHistory(ruvia::context& c, const AccessSession& session, std::string_view deviceId);
    static ruvia::task<service::device::DeviceCommandCreateDto> publicCommand(ruvia::context& c, const AccessSession& session, const service::device::DeviceCommandBody& body);
    static ruvia::task<std::string> publicAlerts(ruvia::context& c, const AccessSession& session);
    static ruvia::task<std::string> realtimeData(ruvia::context& c, std::string_view deviceId);

    // 第三方 /api 历史输出形状（device + points，过滤 JPEG）与 DeviceHistoryService::query 不同，不可复用。
    template <typename Database>
    static auto publicHistoryQuery(Database&& database, std::string_view deviceId, std::string_view start, std::string_view end, std::int64_t pageSize, std::int64_t offset, std::int64_t page)
        -> decltype(database.template repository<service::device::entities::DeviceDataAcquisitionEntity>().query_builder()) {
        namespace sql = service::common::database;
        using Acquisition = service::device::entities::DeviceDataAcquisitionEntity;
        using Data = service::device::entities::DeviceDataEntity;
        const auto timestamp = [](std::string_view value) {
            return ruvia::db_expr::value(value).cast(ruvia::db_data_type::timestamp_tz);
        };
        const auto emptyArray = []() {
            return ruvia::db_expr::value("[]").cast(ruvia::db_data_type::jsonb);
        };

        ruvia::db_query deviceRef;
        const auto deviceParams = service::device::entities::DeviceEntity::column<"protocol_params">("device").to_expr();
        deviceRef
            .select({ service::device::entities::DeviceEntity::column<"id">("device").to_expr(), ruvia::db_expr(ruvia::pg_expr::json_get_text(deviceParams, "device_code")).as("code"), service::device::entities::DeviceEntity::column<"name">("device").to_expr() })
            .from(service::device::entities::DeviceEntity::table_name(), "device")
            .where((service::device::entities::DeviceEntity::column<"id">("device").to_expr() == sql::uuid(deviceId)) && service::device::entities::DeviceEntity::column<"deleted_at">("device").is_null());

        const auto inRange = (Acquisition::column<"device_id">("record").to_expr() == sql::uuid(deviceId)) &&
            (Acquisition::column<"report_time">("record").to_expr() >= timestamp(start)) &&
            (Acquisition::column<"report_time">("record").to_expr() <= timestamp(end));

        ruvia::db_query counted;
        counted
            .select(ruvia::db_expr::count())
            .from(Acquisition::table_name(), "record")
            .where(inRange);

        ruvia::db_query filtered;
        filtered
            .select({ Acquisition::column<"id">("record").to_expr(), Acquisition::column<"device_id">("record").to_expr(), Acquisition::column<"report_time">("record").to_expr() })
            .from(Acquisition::table_name(), "record")
            .where(inRange)
            .order_by(Acquisition::column<"report_time">("record").to_expr(), ruvia::order_direction::desc)
            .add_order_by(Acquisition::column<"id">("record").to_expr(), ruvia::order_direction::desc)
            .limit(static_cast<std::uint64_t>(pageSize))
            .offset(static_cast<std::uint64_t>(offset));

        const auto pointIdCol = Data::column<"point_id">("point").to_expr();
        const auto pointNameCol = Data::column<"point_name">("point").to_expr();
        const auto pointUnitCol = Data::column<"unit">("point").to_expr();
        const auto itemPoint = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), pointIdCol, sql::text("name"), ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(pointNameCol, sql::text("")), pointIdCol }), sql::text("value"), service::device::DeviceHistoryService::columnarPointJson("point"), sql::text("unit"), pointUnitCol, sql::text("time"), ruvia::db_expr::call("iot_utc_timestamp", { Acquisition::column<"report_time">("filtered").to_expr() }) });
        const std::array<ruvia::db_order_term, 1> pointOrder{ { ruvia::db_order_term{ pointIdCol, ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };
        const auto points = ruvia::db_expr::coalesce(
            { ruvia::pg_expr::filter(ruvia::pg_expr::jsonb_agg(itemPoint, pointOrder), pointIdCol.is_not_null()),
              emptyArray() }
        );
        const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("device"), ruvia::pg_expr::jsonb_build_object({ sql::text("id"), service::device::entities::DeviceEntity::column<"id">("device_ref").to_expr().cast(ruvia::db_data_type::uuid), sql::text("code"), ruvia::db_expr::table_column("device_ref", "code"), sql::text("name"), service::device::entities::DeviceEntity::column<"name">("device_ref").to_expr() }), sql::text("points"), points });
        const auto pointJoinCond = (Data::column<"device_id">("point") == Acquisition::column<"device_id">("filtered")) &&
            (Data::column<"report_time">("point") == Acquisition::column<"report_time">("filtered")) &&
            (Data::column<"acquisition_id">("point") == Acquisition::column<"id">("filtered")) &&
            (Data::column<"value_type">("point").to_expr() != sql::text("media"));

        ruvia::db_query items;
        items
            .select({ Acquisition::column<"report_time">("filtered").to_expr(), Acquisition::column<"id">("filtered").to_expr(), ruvia::db_expr(item).as("item") })
            .from("filtered")
            .join(ruvia::db_join_type::cross, "device_ref", "device_ref", {})
            .join(ruvia::db_join_type::left, Data::table_name(), "point", pointJoinCond)
            .group_by({ Acquisition::column<"report_time">("filtered").to_expr(), Acquisition::column<"id">("filtered").to_expr(), service::device::entities::DeviceEntity::column<"id">("device_ref").to_expr(), ruvia::db_expr::table_column("device_ref", "code"), service::device::entities::DeviceEntity::column<"name">("device_ref").to_expr() });

        auto queryBuilder = database.template repository<Acquisition>().query_builder("items");
        queryBuilder.with("device_ref", deviceRef).with("counted", counted).with("filtered", filtered).with("items", items);
        const auto total = ruvia::db_expr::coalesce(
            { ruvia::db_expr::subquery(counted), ruvia::db_expr::value(0).cast(ruvia::db_data_type::big_int) }
        );
        const std::array<ruvia::db_order_term, 2> historyOrder{ { Acquisition::column<"report_time">("items").desc(),
                                                                  Acquisition::column<"id">("items").desc() } };
        const auto list = ruvia::db_expr::coalesce(
            { ruvia::pg_expr::jsonb_agg(ruvia::db_expr::table_column("items", "item"), historyOrder),
              emptyArray() }
        );
        const auto totalPages = ruvia::db_expr::call("ceil", { ruvia::db_expr(total).cast(ruvia::db_data_type::numeric) / ruvia::db_expr::value(pageSize).cast(ruvia::db_data_type::numeric) }).cast(ruvia::db_data_type::big_int);
        queryBuilder.select({ { "value0", ruvia::pg_expr::jsonb_build_object({ sql::text("list"), list, sql::text("total"), total, sql::text("page"), ruvia::db_expr::value(page).cast(ruvia::db_data_type::big_int), sql::text("pageSize"), ruvia::db_expr::value(pageSize).cast(ruvia::db_data_type::big_int), sql::text("totalPages"), totalPages }).cast(ruvia::db_data_type::text) } }).from_cte("items");
        return queryBuilder;
    }
};

} // namespace service::open_access
