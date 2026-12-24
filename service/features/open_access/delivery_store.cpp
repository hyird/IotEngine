#include "service/features/open_access/delivery_store.h"

#include <algorithm>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/db_installer.h>
#include <ruvia/db_pipeline.h>
#include <ruvia/db_result.h>
#include <ruvia/model_json.h>
#include <ruvia/utf8.h>

#include "service/common/security/secret_key.h"
#include "service/common/types/timestamp.h"
#include "service/features/open_access/access.entity.h"
#include "service/features/open_access/delivery_payload.h"
#include "service/features/open_access/mqtt.transport.h"
#include "service/features/telemetry/latest/latest.processor.h"
#include "service/utils/text.h"

namespace service::access::delivery {
namespace {

RUVIA_MODEL(LogResponse, RUVIA_OPTIONAL_FIELD(qos, std::int64_t), RUVIA_OPTIONAL_FIELD(acknowledged, bool), RUVIA_OPTIONAL_FIELD(httpStatus, std::int64_t), RUVIA_REQUIRED_FIELD(body, ruvia::model_string), RUVIA_OPTIONAL_FIELD(error, ruvia::model_string));
RUVIA_MODEL(Result, RUVIA_REQUIRED_FIELD(log_id, ruvia::model_string), RUVIA_REQUIRED_FIELD(event_id, ruvia::model_string), RUVIA_REQUIRED_FIELD(target_id, ruvia::model_string), RUVIA_REQUIRED_FIELD(access_key_id, ruvia::model_string), RUVIA_REQUIRED_FIELD(kind, ruvia::model_string), RUVIA_REQUIRED_FIELD(attempts, std::int64_t), RUVIA_REQUIRED_FIELD(failed, bool), RUVIA_REQUIRED_FIELD(finish, bool), RUVIA_REQUIRED_FIELD(completed_ms, std::int64_t), RUVIA_REQUIRED_FIELD(delay_ms, std::int64_t), RUVIA_REQUIRED_FIELD(target, ruvia::model_string), RUVIA_REQUIRED_FIELD(http_status, std::int64_t), RUVIA_REQUIRED_FIELD(message, ruvia::model_string), RUVIA_REQUIRED_FIELD(body, ruvia::model_string), RUVIA_REQUIRED_FIELD(response, LogResponse));

std::string logText(std::string_view text, std::size_t maxBytes) {
    // HTTP 对端可能返回二进制内容；Postgres 文本及 JSONB 不能包含 NUL。
    auto cleaned = utils::sanitize(ruvia::utf8_prefix(text, maxBytes), maxBytes);
    std::ranges::replace(cleaned, '\0', ' ');
    return cleaned;
}

void appendResult(Result& row, const Attempt& item) {
    const auto& target = item.target;
    const auto& event = *item.event;
    const auto& response = item.response;
    const auto attempts = item.previousAttempts + 1;
    const bool failed = !response.error.empty();
    row.set<"finish">(item.lastTarget && !failed);
    auto error = logText(response.error, 1000);
    LogResponse payload;
    if (target.mqtt) {
        payload.set<"qos">(1).set<"acknowledged">(!failed);
        row.set<"target">(target.url + "/" + MqttPublisher::topic(event.deviceId));
    } else {
        payload.set<"httpStatus">(response.status);
        row.set<"target">(target.url);
    }
    payload.set<"body">(logText(response.body, 2000));
    if (!error.empty()) {
        payload.set<"error">(error);
    }
    row.set<"log_id">(item.logId).set<"event_id">(event.id).set<"target_id">(target.id).set<"access_key_id">(target.accessKeyId).set<"kind">(target.kind()).set<"attempts">(attempts).set<"failed">(failed).set<"completed_ms">(item.completedAtMs).set<"delay_ms">(failed ? retryDelay(attempts).count() : 0).set<"http_status">(response.status).set<"message">(std::move(error)).set<"body">(event.body).set<"response">(std::move(payload));
}

void readTarget(Attempt& attempt, const ruvia::db_row& row, std::string_view masterKey) {
    auto& target = attempt.target;
    target.id = row.at("target_id").raw_text().value();
    target.accessKeyId = row.at("access_key_id").raw_text().value();
    target.url = row.at("url").raw_text().value();
    target.timeout = row.at("timeout_seconds").as<std::int32_t>().value();
    target.expiresAtMs = row.at("expires_at_ms").as<std::int64_t>().value_or(0);
    if (row.at("kind").raw_text().value() == "mqtt") {
        auto& mqtt = target.mqtt.emplace();
        mqtt.username = row.at("username").raw_text().value_or("");
        if (const auto password = row.at("password").raw_text()) {
            mqtt.password = common::decryptPersistedSecret(masterKey, "open_delivery_target:mqtt:password:" + target.id, *password);
        }
    } else {
        target.headers = row.at("headers").raw_text().value();
        target.skipTlsVerify = row.at("skip_tls_verify").as<bool>().value();
        if (const auto secret = row.at("secret").raw_text()) {
            target.secret = common::decryptPersistedSecret(masterKey, "open_delivery_target:webhook:secret:" + target.id, *secret);
        }
    }
}

std::shared_ptr<const Delivery> readEvent(const ruvia::db_row& row, bool retry, const Catalog& devices, const RealtimeBatch& realtime) {
    auto event = std::make_shared<Delivery>();
    event->id = row.at("event_id").raw_text().value();
    event->eventType = row.at("event_type").raw_text().value();
    event->deviceId = row.at("device_id").raw_text().value();
    event->deviceCode = row.at("device_code").raw_text().value_or("");
    event->occurredAt = common::utcTimestampFromMilliseconds(row.at("occurred_at_ms").as<std::int64_t>().value());
    const auto data = row.at("data").raw_text().value_or("{}");
    if (retry) {
        event->body = data;
    } else {
        event->body = webhookEnvelope(*event, devices.at(event->deviceId), data, realtime);
    }
    return event;
}

} // namespace

ruvia::task<Batch> advance(ruvia::web_worker_context& context, const std::list<Attempt>& active, std::list<Attempt>& completed, common::LiveSubscription* subscription) {
    int initial = kInitialLimit;
    int retries = kRetryLimit;
    std::size_t bytes = 0;
    std::string busyDevices{ "{" };
    std::string busyRetries{ "{" };
    // 只拼接来自数据库的规范 UUID。已完成但尚未提交的目标仍占用名额。
    for (const auto& item : active) {
        bytes += item.bytes();
        const bool retry = item.previousAttempts != 0;
        --(retry ? retries : initial);
        auto& busy = retry ? busyRetries : busyDevices;
        if (busy.size() > 1) {
            busy.push_back(',');
        }
        busy.append(retry ? item.event->id : item.event->deviceId);
    }
    // 在同一隐式事务中先结算，再按已写入的目标进度选下一批。失败时仍持有原结果。
    Batch batch;
    auto pipeline = ruvia::db(context).pipeline();
    if (!completed.empty()) {
        ruvia::model_array<Result> rows;
        rows.reserve(completed.size());
        for (const auto& item : completed) {
            appendResult(rows.emplace_back(), item);
        }
        pipeline.query(persistence::kPersistDeliveries, ruvia::to_json(rows));
    }
    const bool fetch = subscription && bytes < kDeliveryBytes && (initial || retries);
    if (fetch) {
        busyDevices.push_back('}');
        busyRetries.push_back('}');
        pipeline.query(persistence::kDueDeliveries, std::move(busyDevices), std::move(busyRetries), initial, retries, static_cast<std::int64_t>(kDeliveryBytes - bytes), active.empty());
    }
    if (pipeline.empty()) {
        co_return batch;
    }
    const auto results = co_await pipeline.flush();
    if (!completed.empty()) {
        batch.published = static_cast<std::uint64_t>(results.front().rows().front().at("published").as<std::int64_t>().value());
        completed.clear();
    }
    if (!fetch) {
        co_return batch;
    }
    const auto& rows = results.back().rows();
    const auto first = rows.front();
    batch.published += static_cast<std::uint64_t>(first.at("published").as<std::int64_t>().value());
    batch.retired = first.at("retired").as<std::int64_t>().value() != 0;
    if (first.at("event_id").is_null()) {
        // 已到期但没有足够字节时等在途结果归还容量，不能空转。
        if (const auto delay = first.at("delay").as<std::int64_t>(); delay && (*delay > 0 || active.empty())) {
            batch.delay = std::chrono::milliseconds(std::max<std::int64_t>(1, *delay));
        }
        co_return batch;
    }
    Catalog devices;
    std::vector<std::string_view> realtimeIds;
    for (const auto row : rows) {
        if (row.at("attempts").as<std::int32_t>().value() > 0) {
            continue;
        }
        const auto id = row.at("device_id").raw_text().value();
        const auto [device, inserted] = devices.try_emplace(std::string(id));
        if (inserted) {
            device->second.name = row.at("device_name").raw_text().value();
            device->second.code = row.at("current_code").raw_text().value_or("");
            if (row.at("event_type").raw_text().value() == "device.data.reported") {
                realtimeIds.push_back(id);
                context.worker_state<telemetry::latest::LiveView>().requireReport(id, ruvia::uuid{ row.at("event_id").raw_text().value() });
            }
        }
    }
    subscription->include(realtimeIds);
    const auto realtime = co_await loadRealtimeDataBatch(context, realtimeIds, devices);
    const auto masterKey = common::masterSecretKey(context);
    for (const auto row : rows) {
        Attempt item;
        item.previousAttempts = row.at("attempts").as<std::int32_t>().value();
        item.lastTarget = row.at("last_target").as<bool>().value();
        if (!item.previousAttempts && !batch.attempts.empty() && !batch.attempts.back().previousAttempts && batch.attempts.back().event->id == row.at("event_id").raw_text().value()) {
            item.event = batch.attempts.back().event;
        } else {
            item.event = readEvent(row, item.previousAttempts != 0, devices, realtime);
        }
        try {
            readTarget(item, row, masterKey);
        } catch (const std::runtime_error& error) {
            // 损坏的凭据不能降级到无签名/匿名投递，也不能拖住其他目标。
            item.response.error = error.what();
        }
        // 展开后的实时快照可能远大于父事件；超大单条独占一个窗口。
        const auto size = item.bytes();
        if (bytes && bytes + size > kDeliveryBytes) {
            break;
        }
        bytes += size;
        batch.attempts.push_back(std::move(item));
    }
    co_return batch;
}

std::chrono::milliseconds retryDelay(std::int64_t attempts) {
    constexpr std::chrono::milliseconds maximum = std::chrono::minutes(30);
    auto delay = std::chrono::milliseconds(1000);
    for (std::int64_t attempt = 1; attempt < attempts && delay < maximum; ++attempt) {
        delay *= 2;
    }
    return std::min(delay, maximum);
}

} // namespace service::access::delivery
