#include "service/modules/open_access/open_access.service.h"

namespace service::open_access {

ruvia::task<AccessSession> AccessService::authenticate(ruvia::context& c, std::string_view requiredScope) {
    const auto raw = requestAccessKey(c.request());
    if (raw.empty()) {
        service::common::fail(19010, "缺少 X-Access-Key", 401);
    }
    auto projected = co_await loadSession(c, raw);
    if (!projected) {
        service::common::fail(19010, "AccessKey 无效", 401);
    }
    if (projected->status != "enabled") {
        service::common::fail(19011, "AccessKey 已被禁用", 403);
    }
    if (service::message::access::session::expired(*projected, service::message::utcNowMilliseconds())) {
        service::common::fail(19010, "AccessKey 已过期", 401);
    }
    AccessSession session;
    session.id = std::move(projected->id);
    session.name = std::move(projected->name);
    session.scopes = std::move(projected->scopes);
    session.deviceIds = std::move(projected->deviceIds);
    session.expiresAtMs = projected->expiresAtMs;
    if (!requiredScope.empty() && !session.allows(requiredScope)) {
        service::common::fail(19011, "AccessKey 未开通所需权限", 403);
    }
    co_return session;
}

ruvia::task<void> AccessService::audit(
    ruvia::context& c,
    std::string_view action,
    const AccessSession& session,
    std::string_view deviceId,
    std::string_view requestPayload,
    std::string_view responsePayload
) {
    try {
        service::message::access::AuditRequest payload;
        payload.set<"action">(action)
            .set<"accessKeyId">(session.id)
            .set<"method">(c.request().method())
            .set<"target">(c.request().path())
            .set<"requestIp">(service::common::clientIp(c))
            .set<"httpStatus">(200)
            .set<"deviceId">(deviceId);
        payload.set<"requestPayload">(ruvia::json_value::parse(requestPayload).take_value());
        payload.set<"responsePayload">(ruvia::json_value::parse(responsePayload).take_value());
        (void)co_await service::utils::callRpc(c, service::message::access::kRpcComponent, service::message::access::kAuditOperation, service::message::rpc::encode(payload));
    } catch (const std::exception& error) {
        // Open-access audit is best effort.
        LOG_WARN << "open access audit failed: " << error.what();
    }
}

ruvia::task<std::string> AccessService::publicDevices(ruvia::context& c, const AccessSession& session) {
    const auto pagination = service::common::page(c.request());
    const auto keyword = service::utils::trim(c.request().query("keyword").value_or(""));
    ruvia::db_query visible;
    const auto deviceId = ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device");
    const auto code = ruvia::pg_expr::json_get_text(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">(), "device"), "device_code");
    const auto pattern = ruvia::db_expr::binary(
        ruvia::db_expr::binary(sql::text("%"), ruvia::db_binary_operator::concat, sql::text(keyword)),
        ruvia::db_binary_operator::concat,
        sql::text("%")
    );
    const auto keywordFilter = ruvia::db_expr::binary(
        ruvia::db_expr::binary(sql::text(keyword), ruvia::db_binary_operator::equal, sql::text("")),
        ruvia::db_binary_operator::or_,
        ruvia::db_expr::binary(
            ruvia::db_expr::binary(
                ruvia::db_expr::binary(sql::text(deviceId), ruvia::db_binary_operator::i_like, pattern),
                ruvia::db_binary_operator::or_,
                ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "device"), ruvia::db_binary_operator::i_like, pattern)
            ),
            ruvia::db_binary_operator::or_,
            ruvia::db_expr::binary(ruvia::db_expr::coalesce({ code, ruvia::db_expr::value("") }), ruvia::db_binary_operator::i_like, pattern)
        )
    );
    visible.select({ ruvia::db_expr(deviceId), ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "device"), ruvia::db_expr(code).as("code") })
        .from(service::device::entities::DeviceEntity::table_name(), "device")
        .join(ruvia::db_join_type::inner, service::open_access::entities::OpenAccessKeyDeviceEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">(), "binding"), ruvia::db_binary_operator::equal, deviceId), "binding")
        .where((ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">(), "binding") == sql::uuid(session.id)) && ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">(), "device").is_null() && keywordFilter.is_true());
    ruvia::db_query counted;
    counted.select(ruvia::db_expr::count()).from(visible, "visible");
    ruvia::db_query page;
    page.select(ruvia::db_selection::star("visible"))
        .from(visible, "visible")
        .order_by(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "visible"))
        .add_order_by(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "visible"))
        .limit(static_cast<std::uint64_t>(pagination.pageSize))
        .offset(static_cast<std::uint64_t>(pagination.offset));
    auto queryBuilder = db(c).template repository<service::device::entities::DeviceEntity>().query_builder("page");
    queryBuilder.with("visible", visible).with("counted", counted).with("page", page);
    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "page")), sql::text("code"), ruvia::db_expr::column("code", "page"), sql::text("name"), ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "page") });
    const auto total = ruvia::db_expr::subquery(counted);
    const std::array<ruvia::db_order_term, 2> deviceListOrder{ { ruvia::db_order_term{ ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "page"), ruvia::order_direction::asc, ruvia::db_nulls_order::default_ },
                                                                 ruvia::db_order_term{ ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "page"), ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };
    const auto list = ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(item, deviceListOrder), emptyJsonArray() });
    const auto totalPages = ruvia::db_expr::call("ceil", { ruvia::db_expr::binary(ruvia::db_expr(total).cast(ruvia::db_data_type::numeric), ruvia::db_binary_operator::divide, ruvia::db_expr::value(pagination.pageSize).cast(ruvia::db_data_type::numeric)) }).cast(ruvia::db_data_type::big_int);
    queryBuilder.select({ { "value0", ruvia::pg_expr::jsonb_build_object({ sql::text("list"), list, sql::text("total"), total, sql::text("page"), ruvia::db_expr::value(pagination.page).cast(ruvia::db_data_type::big_int), sql::text("pageSize"), ruvia::db_expr::value(pagination.pageSize).cast(ruvia::db_data_type::big_int), sql::text("totalPages"), totalPages }).cast(ruvia::db_data_type::text) } }).from_cte("page");
    const auto rows = co_await queryBuilder.get_raw_many();
    co_return firstJson(rows);
}

ruvia::task<std::string> AccessService::publicRealtime(ruvia::context& c, const AccessSession& session, std::string_view deviceId) {
    service::common::requireUuid(19002, deviceId, "设备 ID 无效");
    if (!session.allowsDevice(deviceId)) {
        service::common::fail(19011, "AccessKey 无权访问该设备", 403);
    }
    co_return co_await realtimeData(c, deviceId);
}

ruvia::task<std::string> AccessService::publicHistory(ruvia::context& c, const AccessSession& session, std::string_view deviceId) {
    co_await requireSessionDevice(c, session, deviceId);
    const auto start = service::utils::trim(c.request().query("startTime").value_or(""));
    const auto end = service::utils::trim(c.request().query("endTime").value_or(""));
    if (start.empty() || end.empty()) {
        service::common::fail(19002, "startTime 和 endTime 不能为空", 400);
    }
    if (!service::common::parseUtcTimestamp(start) || !service::common::parseUtcTimestamp(end)) {
        service::common::fail(19002, "时间范围格式错误", 400);
    }
    const auto pagination = service::common::page(c.request());
    const auto query = publicHistoryQuery(db(c), deviceId, start, end, pagination.pageSize, pagination.offset, pagination.page);
    const auto rows = co_await query.get_raw_many();
    co_return firstJson(rows);
}

ruvia::task<service::device::DeviceCommandCreateDto> AccessService::publicCommand(ruvia::context& c, const AccessSession& session, const service::device::DeviceCommandBody& body) {
    const auto id = body.get<"deviceId">() ? std::string(body.get<"deviceId">()->view()) : std::string{};
    service::common::requireUuid(19002, id, "设备 ID 无效");
    if (!session.allowsDevice(id)) {
        service::common::fail(19011, "AccessKey 无权控制该设备", 403);
    }
    auto result = co_await service::command::CommandService::instance().createExternal(c, id, body, session.id);
    co_await audit(c, "command", session, id);
    co_return result;
}

ruvia::task<std::string> AccessService::publicAlerts(ruvia::context& c, const AccessSession& session) {
    const auto pagination = service::common::page(c.request());
    std::optional<std::string> deviceFilter;
    if (const auto device = c.request().query("deviceId"); device && !device->empty()) {
        service::common::requireUuid(19002, *device, "设备 ID 无效");
        if (!session.allowsDevice(*device)) {
            service::common::fail(19011, "AccessKey 无权访问该设备", 403);
        }
        deviceFilter = std::string(*device);
    }
    const auto status = c.request().query("status");
    const auto severity = c.request().query("severity");
    const auto applyFilters = [&](ruvia::db_query& query, std::string_view recordAlias, std::string_view bindingAlias) {
        auto predicate = ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">(), bindingAlias), ruvia::db_binary_operator::equal, sql::uuid(session.id));
        if (deviceFilter) {
            predicate = ruvia::db_expr::binary(
                predicate,
                ruvia::db_binary_operator::and_,
                ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"device_id">(), recordAlias), ruvia::db_binary_operator::equal, sql::uuid(*deviceFilter))
            );
        }
        if (status && !status->empty()) {
            predicate = ruvia::db_expr::binary(
                predicate,
                ruvia::db_binary_operator::and_,
                ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"status">(), recordAlias), ruvia::db_binary_operator::equal, ruvia::db_expr::value(*status))
            );
        }
        if (severity && !severity->empty()) {
            predicate = ruvia::db_expr::binary(
                predicate,
                ruvia::db_binary_operator::and_,
                ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"severity">(), recordAlias), ruvia::db_binary_operator::equal, ruvia::db_expr::value(*severity))
            );
        }
        query.where(predicate.is_true());
    };
    ruvia::db_query counted;
    counted.select(ruvia::db_expr::count())
        .from(service::alert::entities::OpenAlertRecordEntity::table_name(), "record")
        .join(ruvia::db_join_type::inner, service::open_access::entities::OpenAccessKeyDeviceEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">(), "binding"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"device_id">(), "record")), "binding");
    applyFilters(counted, "record", "binding");
    ruvia::db_query pageRows;
    pageRows.select(ruvia::db_selection::star("record"))
        .from(service::alert::entities::OpenAlertRecordEntity::table_name(), "record")
        .join(ruvia::db_join_type::inner, service::open_access::entities::OpenAccessKeyDeviceEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">(), "binding"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"device_id">(), "record")), "binding");
    applyFilters(pageRows, "record", "binding");
    pageRows.order_by(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"triggered_at">(), "record"), ruvia::order_direction::desc)
        .add_order_by(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"id">(), "record"), ruvia::order_direction::desc)
        .limit(static_cast<std::uint64_t>(pagination.pageSize))
        .offset(static_cast<std::uint64_t>(pagination.offset));
    ruvia::db_query page;
    page.select({ ruvia::db_selection::star("page_rows"), ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "device").as("device_name"), ruvia::pg_expr::json_get_text(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">(), "device"), "device_code").as("device_code") })
        .from(pageRows, "page_rows")
        .join(ruvia::db_join_type::inner, service::device::entities::DeviceEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"device_id">(), "page_rows")), "device");
    auto queryBuilder = db(c).template repository<service::alert::entities::OpenAlertRecordEntity>().query_builder("page");
    queryBuilder.with("counted", counted).with("page_rows", pageRows).with("page", page);
    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"id">(), "page")), sql::text("device"), ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"device_id">(), "page")), sql::text("code"), ruvia::db_expr::column("device_code", "page"), sql::text("name"), ruvia::db_expr::column("device_name", "page") }), sql::text("ruleId"), sql::text(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"rule_id">(), "page")), sql::text("severity"), ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"severity">(), "page"), sql::text("status"), ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"status">(), "page"), sql::text("message"), ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"message">(), "page"), sql::text("time"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"triggered_at">(), "page") }) });
    const auto total = ruvia::db_expr::subquery(counted);
    const std::array<ruvia::db_order_term, 2> alertOrder{ { ruvia::db_order_term{ ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"triggered_at">(), "page"),
                                                                                  ruvia::order_direction::desc,
                                                                                  ruvia::db_nulls_order::default_ },
                                                            ruvia::db_order_term{ ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"id">(), "page"), ruvia::order_direction::desc, ruvia::db_nulls_order::default_ } } };
    const auto list = ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(item, alertOrder), emptyJsonArray() });
    const auto totalPages = ruvia::db_expr::call("ceil", { ruvia::db_expr::binary(ruvia::db_expr(total).cast(ruvia::db_data_type::numeric), ruvia::db_binary_operator::divide, ruvia::db_expr::value(pagination.pageSize).cast(ruvia::db_data_type::numeric)) }).cast(ruvia::db_data_type::big_int);
    queryBuilder.select({ { "value0", ruvia::pg_expr::jsonb_build_object({ sql::text("list"), list, sql::text("total"), total, sql::text("page"), ruvia::db_expr::value(pagination.page).cast(ruvia::db_data_type::big_int), sql::text("pageSize"), ruvia::db_expr::value(pagination.pageSize).cast(ruvia::db_data_type::big_int), sql::text("totalPages"), totalPages }).cast(ruvia::db_data_type::text) } }).from_cte("page");
    const auto rows = co_await queryBuilder.get_raw_many();
    co_return firstJson(rows);
}

ruvia::db_expr AccessService::emptyJsonArray() {
    return ruvia::db_expr::value("[]").cast(ruvia::db_data_type::jsonb);
}

ruvia::task<std::optional<service::message::access::session::Entry>> AccessService::loadSession(
    ruvia::context& c,
    std::string_view rawKey
) {
    static constexpr std::string_view script = R"lua(
local version = redis.call('GET', KEYS[1])
if not version then return nil end
return redis.call('HGET', ARGV[2] .. version, ARGV[1])
)lua";
    const auto keyHash = service::utils::sha256Hex(rawKey);
    const std::string_view keys[]{ service::message::access::session::kActiveVersionKey };
    const std::string_view args[]{ keyHash, service::message::access::session::kVersionPrefix };
    const auto reply = co_await ruvia::redis(c).eval(script, keys, args);
    if (reply.kind() == ruvia::redis_value::kind_type::null) {
        co_return std::nullopt;
    }
    if (reply.kind() != ruvia::redis_value::kind_type::string) {
        service::utils::redis::throwValue("load projected access session", reply);
    }
    co_return service::message::access::session::decode(reply.string());
}

std::string_view AccessService::projectionField(
    const ruvia::redis_value& value,
    std::string_view operation,
    std::string_view field
) {
    if (value.kind() != ruvia::redis_value::kind_type::array) {
        service::utils::redis::throwValue(operation, value);
    }
    const auto& values = value.array();
    if (values.size() % 2 != 0) {
        service::utils::redis::throwValue(operation, value);
    }
    for (std::size_t index = 0; index < values.size(); index += 2) {
        if (values[index].kind() != ruvia::redis_value::kind_type::string ||
            values[index + 1].kind() != ruvia::redis_value::kind_type::string) {
            service::utils::redis::throwValue(operation, value);
        }
        if (values[index].string() == field) {
            return values[index + 1].string();
        }
    }
    return {};
}

ruvia::task<std::optional<service::message::realtime::Device>> AccessService::loadRealtimeDevice(
    ruvia::context& c,
    std::string_view deviceId
) {
    const auto version = co_await ruvia::redis(c).get(service::message::projection::kRuntimeActiveVersionKey);
    if (!version) {
        throw std::runtime_error("runtime is not ready");
    }
    const auto deviceKey = service::message::projection::realtimeDeviceKey(*version, deviceId);
    const auto pointsKey = service::message::projection::realtimeDevicePointsKey(*version, deviceId);
    auto pipeline = ruvia::redis(c).pipeline();
    pipeline.command("HGETALL", deviceKey);
    pipeline.command("LRANGE", pointsKey, "0", "-1");
    const auto replies = co_await std::move(pipeline).exec();
    if (replies.size() != 2) {
        throw std::runtime_error("incomplete realtime device projection reply");
    }
    if (replies[0].kind() != ruvia::redis_value::kind_type::array ||
        replies[0].array().empty()) {
        co_return std::nullopt;
    }

    service::message::realtime::Device result;
    result.id.assign(projectionField(replies[0], "read realtime device metadata", "id"));
    result.code.assign(projectionField(replies[0], "read realtime device metadata", "code"));
    result.name.assign(projectionField(replies[0], "read realtime device metadata", "name"));
    if (result.id.empty()) {
        co_return std::nullopt;
    }
    if (replies[1].kind() != ruvia::redis_value::kind_type::array) {
        service::utils::redis::throwValue("read realtime device points", replies[1]);
    }
    const auto& points = replies[1].array();
    result.points.reserve(points.size());
    for (const auto& point : points) {
        if (point.kind() != ruvia::redis_value::kind_type::string) {
            service::utils::redis::throwValue("read realtime device points", replies[1]);
        }
        auto decoded = service::message::realtime::decodePoint(point.string());
        if (!decoded) {
            throw std::runtime_error("invalid realtime point projection");
        }
        result.points.push_back(std::move(*decoded));
    }
    co_return result;
}

std::string AccessService::requestAccessKey(const ruvia::context_request& request) {
    return service::utils::trim(request.header("X-Access-Key").value_or(""));
}

std::set<std::string, std::less<>> AccessService::parseStringArray(std::string_view json) {
    std::set<std::string, std::less<>> result;
    const auto value = ruvia::json_value::parse(json);
    if (!value.has_value() || !value.value().is_array()) {
        return result;
    }
    const auto parsed = value.value().get<ruvia::array<ruvia::string>>();
    if (!parsed) {
        return result;
    }
    for (const auto& item : *parsed) {
        result.emplace(item.view());
    }
    return result;
}

ruvia::task<void> AccessService::replaceDevices(ruvia::db_transaction& transaction, std::string_view keyId, const std::vector<std::string>& devices) {
    auto removeBuilder = transaction.template repository<service::open_access::entities::OpenAccessKeyDeviceEntity>().delete_builder();
    removeBuilder.where(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">()) == sql::uuid(keyId));
    (void)co_await removeBuilder.execute();
    if (!devices.empty()) {
        const std::array<std::string_view, 2> insertColumns{ service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">(), service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">() };
        auto insertBuilder = transaction.template repository<service::open_access::entities::OpenAccessKeyDeviceEntity>().insert_builder();
        ruvia::db_values_builder insertValues(insertColumns);
        for (const auto& device : devices) {
            insertValues.row({ sql::uuid(keyId), sql::uuid(device) });
        }
        insertBuilder.insert_from(insertColumns, insertValues.query());
        (void)co_await insertBuilder.execute();
    }
}

ruvia::task<void> AccessService::requireSessionDevice(ruvia::context& c, const AccessSession& session, std::string_view deviceId) {
    service::common::requireUuid(19002, deviceId, "设备 ID 无效");
    if (!session.allowsDevice(deviceId)) {
        service::common::fail(19011, "AccessKey 无权访问该设备", 403);
    }
    auto queryBuilder = db(c).template repository<service::device::entities::DeviceEntity>().query_builder();
    queryBuilder.select({ { "value0", sql::integer(1) } }).where((ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()) == sql::uuid(deviceId)) && ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">()).is_null()).limit(1);
    const auto rows = co_await queryBuilder.get_raw_many();
    if (rows.empty()) {
        service::common::fail(19001, "设备不存在", 404);
    }
}

} // namespace service::open_access
