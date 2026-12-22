#include <algorithm>
#include <cstdint>
#include <edge.pb.h>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/edge/edge.message.h"
#include "service/common/types/timestamp.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/modules/edge_node/access/access.service.h"
#include "service/modules/edge_node/edge_node.entity.h"
#include "service/modules/edge_node/edge_node.service.h"
#include "service/modules/edge_node/operations/operations.service.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/utils/uuid.h"

namespace service::edge_node {

namespace module_pb = ::iot::edge::v1;

namespace {

void appendLogLine(ruvia::model_boxed_array<LogLineDto>& lines, const module_pb::LogLine& line) {
    auto& item = lines.emplace_back();
    item.set<"time">(service::common::utcTimestampFromMilliseconds(line.time_ms()))
        .set<"level">(line.level())
        .set<"source">(line.source())
        .set<"message">(line.message())
        .set<"detail">(line.detail());
}

} // namespace

std::int64_t EdgeService::resolveLogsLimit(const LogsQuery& query) noexcept {
    return query.optional<"limit">().value_or(kDefaultLogsLimit);
}

ruvia::task<LogsDto> EdgeService::logSnapshot(service::middleware::RequestContext& c, std::string_view nodeId, const LogsQuery& query) {
    co_await requireNodeAccess(c, nodeId, "read");
    co_await requireNodeCapability(c, nodeId, "logs", "节点日志");
    LogsDto output{};
    ruvia::model_boxed_array<LogLineDto> lines{};
    auto payload = co_await redis(c).get(service::message::edge::logSnapshotKey(nodeId));
    if (payload) {
        entities::NodeResultRecord snapshot{ std::move(*payload) };
        module_pb::LogResult result;
        if (!result.ParseFromArray(snapshot.protobufBytes.data(), static_cast<int>(snapshot.protobufBytes.size()))) {
            service::common::fail(17026, "节点日志快照解析失败", 502);
        }
        const auto limit = std::clamp<std::int64_t>(resolveLogsLimit(query), 1, kDefaultLogsLimit);
        std::int64_t count = 0;
        for (const auto& line : result.lines()) {
            if (query.get<"level">() && query.get<"level">()->view() != line.level()) {
                continue;
            }
            if (query.get<"source">() && query.get<"source">()->view() != line.source()) {
                continue;
            }
            if (count++ >= limit) {
                break;
            }
            appendLogLine(lines, line);
        }
    }
    output.set<"lines">(std::move(lines));
    co_return output;
}

ruvia::task<LogsDto> EdgeService::logs(service::middleware::RequestContext& c, std::string_view nodeId, const LogsQuery& query) {
    co_await requireNodeAccess(c, nodeId, "read");
    co_await requireNodeCapability(c, nodeId, "logs", "节点日志");
    const auto session = co_await redis(c).get(service::message::edge::sessionKey(nodeId));
    if (!session) {
        service::common::fail(17019, "节点当前离线", 409);
    }

    const auto requestId = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
    module_pb::LogRequest request;
    std::uint8_t bytes[16]{};
    if (!service::common::uuidBytes(requestId, bytes)) {
        service::common::fail(17025, "日志请求 ID 无效", 500);
    }
    request.set_request_id(binary(bytes, sizeof(bytes)));
    const auto limit = resolveLogsLimit(query);
    if (limit < 1 || limit > kDefaultLogsLimit) {
        service::common::fail(17020, "日志条数必须在 1 - 48 之间", 400);
    }
    request.set_limit(static_cast<std::uint32_t>(limit));
    if (query.get<"level">()) {
        const auto level = std::string(query.get<"level">()->view());
        if (level != "debug" && level != "info" && level != "warn" && level != "error") {
            service::common::fail(17020, "日志级别无效", 400);
        }
        request.set_level(level);
    }
    if (query.get<"source">()) {
        const auto sourceValue = std::string(query.get<"source">()->view());
        if (sourceValue.size() > 16) {
            service::common::fail(17020, "日志来源不能超过 16 个字符", 400);
        }
        request.set_source(sourceValue);
    }
    const auto payload = co_await requestNodeResult(c, nodeId, service::message::edge::NodeOperation::RequestLogs, request, service::message::edge::logResultKey(c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, requestId));
    if (!payload) {
        service::common::fail(17027, "节点日志请求超时", 504);
    }
    module_pb::LogResult result;
    if (!result.ParseFromArray(payload->protobufBytes.data(), static_cast<int>(payload->protobufBytes.size()))) {
        service::common::fail(17026, "节点日志回包解析失败", 502);
    }
    if (!result.success()) {
        service::common::fail(17026, result.message(), 502);
    }
    LogsDto output{};
    ruvia::model_boxed_array<LogLineDto> lines{};
    for (const auto& line : result.lines()) {
        appendLogLine(lines, line);
    }
    output.set<"lines">(std::move(lines));
    co_return output;
}

ruvia::task<void> EdgeService::setLogLevel(service::middleware::RequestContext& c, std::string_view nodeId, const LogLevelBody& body) {
    co_await requireNodeAccess(c, nodeId, "control");
    co_await requireNodeCapability(c, nodeId, "logs", "节点日志");
    const auto session = co_await redis(c).get(service::message::edge::sessionKey(nodeId));
    if (!session) {
        service::common::fail(17019, "节点当前离线", 409);
    }

    const auto& levelValue = body.get<"level">();
    if (levelValue.view().empty()) {
        service::common::fail(17020, "日志级别不能为空", 400);
    }
    const auto level = std::string(levelValue.view());
    if (level != "silent" && level != "debug" && level != "info" && level != "warn" && level != "error") {
        service::common::fail(17020, "日志级别无效", 400);
    }
    const auto requestId = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
    module_pb::LogLevelRequest request;
    std::uint8_t bytes[16]{};
    if (!service::common::uuidBytes(requestId, bytes)) {
        service::common::fail(17025, "日志请求 ID 无效", 500);
    }
    request.set_request_id(binary(bytes, sizeof(bytes)));
    request.set_level(level);
    const auto payload = co_await requestNodeResult(c, nodeId, service::message::edge::NodeOperation::SetLogLevel, request, service::message::edge::logLevelResultKey(c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, requestId));
    if (!payload) {
        service::common::fail(17027, "节点日志等级请求超时", 504);
    }
    module_pb::LogLevelResult result;
    if (!result.ParseFromArray(payload->protobufBytes.data(), static_cast<int>(payload->protobufBytes.size()))) {
        service::common::fail(17026, "节点日志等级回包解析失败", 502);
    }
    if (!result.success()) {
        service::common::fail(17026, result.message(), 502);
    }
    const auto currentLevel = result.level().empty() ? level : result.level();
    const auto withLog = ruvia::pg_expr::jsonb_set(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"status">()), { "log" }, ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"status">()), "log"), ruvia::db_expr::value("{}").cast(ruvia::db_data_type::jsonb) }));
    const auto withLevel = ruvia::pg_expr::jsonb_set(withLog, { "log", "level" }, ruvia::db_expr::call("to_jsonb", { ruvia::db_expr::value(currentLevel).cast(ruvia::db_data_type::text) }));
    auto updateBuilder = db(c).repository<entities::EdgeNodeEntity>().update_builder();
    updateBuilder.set(entities::EdgeNodeEntity::column<"status">().set(withLevel)).set(entities::EdgeNodeEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid));
    if ((co_await updateBuilder.execute()).affected_rows() > 0) {
        co_await service::system::OutboxService::notifyCommitted(c);
    }
}

} // namespace service::edge_node
