#include "service/modules/edge_node/logs/logs.service.h"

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
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/timestamp.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/entities/edge_node.entity.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/edge_node/access/access.service.h"
#include "service/modules/edge_node/operations/operations.service.h"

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

std::int64_t LogService::resolveLogsLimit(const LogsQuery& query) noexcept {
    return query.optional<"limit">().value_or(kDefaultLogsLimit);
}

ruvia::task<service::common::Result<LogsDto>> LogService::logSnapshot(service::middleware::RequestContext& c, std::string_view nodeId, const LogsQuery& query) {
    if (auto access = co_await EdgeAccessService::requireNodeAccess(c, nodeId, "read"); !access) {
        co_return service::common::err(std::move(access.error()));
    }
    if (auto cap = co_await EdgeAccessService::requireNodeCapability(c, nodeId, "logs", "节点日志"); !cap) {
        co_return service::common::err(std::move(cap.error()));
    }
    LogsDto output{};
    ruvia::model_boxed_array<LogLineDto> lines{};
    auto payload = co_await redis(c).get(service::message::edge::logSnapshotKey(nodeId));
    if (payload) {
        service::entities::NodeResultRecord snapshot{ std::move(*payload) };
        module_pb::LogResult result;
        if (!result.ParseFromArray(snapshot.protobufBytes.data(), static_cast<int>(snapshot.protobufBytes.size()))) {
            co_return service::common::err(17026, "节点日志快照解析失败", 502);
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

ruvia::task<service::common::Result<void>> LogService::capture(service::middleware::RequestContext& c, std::string_view nodeId) {
    if (auto access = co_await EdgeAccessService::requireNodeAccess(c, nodeId, "read"); !access) {
        co_return service::common::err(std::move(access.error()));
    }
    const auto session = co_await redis(c).get(service::message::edge::sessionKey(nodeId));
    if (auto cap = co_await EdgeAccessService::requireNodeCapability(c, nodeId, "logs", "节点日志"); !cap) {
        co_return service::common::err(std::move(cap.error()));
    }
    if (!session) {
        co_return service::common::err(17019, "节点当前离线", 409);
    }

    const auto requestId = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    module_pb::LogRequest request;
    std::uint8_t bytes[16]{};
    if (!service::common::uuidBytes(requestId, bytes)) {
        co_return service::common::err(17025, "日志请求 ID 无效", 500);
    }
    request.set_request_id(EdgeOperationService::binary(bytes, sizeof(bytes)));
    request.set_limit(static_cast<std::uint32_t>(kDefaultLogsLimit));
    auto payload = co_await EdgeOperationService::requestNodeResult(c, nodeId, *session, service::message::edge::NodeOperation::RequestLogs, request, service::message::edge::logResultKey(c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, requestId));
    if (!payload) {
        co_return service::common::err(std::move(payload.error()));
    }
    if (!*payload) {
        co_return service::common::err(17027, "节点日志请求超时", 504);
    }
    module_pb::LogResult result;
    if (!result.ParseFromArray((*payload)->protobufBytes.data(), static_cast<int>((*payload)->protobufBytes.size()))) {
        co_return service::common::err(17026, "节点日志回包解析失败", 502);
    }
    if (!result.success()) {
        co_return service::common::err(17026, result.message(), 502);
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> LogService::setLogLevel(service::middleware::RequestContext& c, std::string_view nodeId, const LogLevelBody& body) {
    if (auto access = co_await EdgeAccessService::requireNodeAccess(c, nodeId, "control"); !access) {
        co_return service::common::err(std::move(access.error()));
    }
    const auto session = co_await redis(c).get(service::message::edge::sessionKey(nodeId));
    if (auto cap = co_await EdgeAccessService::requireNodeCapability(c, nodeId, "logs", "节点日志"); !cap) {
        co_return service::common::err(std::move(cap.error()));
    }
    if (!session) {
        co_return service::common::err(17019, "节点当前离线", 409);
    }

    const auto& levelValue = body.get<"level">();
    if (levelValue.view().empty()) {
        co_return service::common::err(17020, "日志级别不能为空", 400);
    }
    const auto level = std::string(levelValue.view());
    if (level != "silent" && level != "debug" && level != "info" && level != "warn" && level != "error") {
        co_return service::common::err(17020, "日志级别无效", 400);
    }
    const auto requestId = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    module_pb::LogLevelRequest request;
    std::uint8_t bytes[16]{};
    if (!service::common::uuidBytes(requestId, bytes)) {
        co_return service::common::err(17025, "日志请求 ID 无效", 500);
    }
    request.set_request_id(EdgeOperationService::binary(bytes, sizeof(bytes)));
    request.set_level(level);
    auto payload = co_await EdgeOperationService::requestNodeResult(c, nodeId, *session, service::message::edge::NodeOperation::SetLogLevel, request, service::message::edge::logLevelResultKey(c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, requestId));
    if (!payload) {
        co_return service::common::err(std::move(payload.error()));
    }
    if (!*payload) {
        co_return service::common::err(17027, "节点日志等级请求超时", 504);
    }
    module_pb::LogLevelResult result;
    if (!result.ParseFromArray((*payload)->protobufBytes.data(), static_cast<int>((*payload)->protobufBytes.size()))) {
        co_return service::common::err(17026, "节点日志等级回包解析失败", 502);
    }
    if (!result.success()) {
        co_return service::common::err(17026, result.message(), 502);
    }
    const auto currentLevel = result.level().empty() ? level : result.level();
    const auto withLog = ruvia::pg_expr::jsonb_set(ruvia::db_expr::column(service::entities::EdgeNodeEntity::column_name<"status">()), { "log" }, ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(ruvia::db_expr::column(service::entities::EdgeNodeEntity::column_name<"status">()), "log"), ruvia::db_expr::value("{}").cast(ruvia::db_data_type::jsonb) }));
    const auto withLevel = ruvia::pg_expr::jsonb_set(withLog, { "log", "level" }, ruvia::db_expr::call("to_jsonb", { ruvia::db_expr::value(currentLevel).cast(ruvia::db_data_type::text) }));
    auto updateBuilder = db(c).repository<service::entities::EdgeNodeEntity>().update_builder();
    updateBuilder.set(service::entities::EdgeNodeEntity::column<"status">().set(withLevel)).set(service::entities::EdgeNodeEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(service::entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid));
    // 回执读取之后可能等节点行锁；接管 Hello 会更换代次并写入新设备实际报告的等级。
    const auto epoch = std::string_view(*session).substr(0, session->find('|'));
    updateBuilder.and_where(ruvia::pg_expr::json_text_equals(service::entities::EdgeNodeEntity::column<"capability">().to_expr(), "helloEpoch", epoch));
    if (!(co_await updateBuilder.execute()).affected_rows()) {
        co_return common::err(17019, "节点连接已变更", 409);
    }
    common::changed(c, message::live::topic::kEdge, nodeId);
    co_return service::common::Result<void>{};
}

} // namespace service::edge_node
