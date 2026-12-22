#include "service/modules/link/runtime/runtime.service.h"

#include <algorithm>
#include <cstdint>
#include <map>
#include <set>
#include <string>
#include <thread>
#include <utility>

#include <ruvia/env.h>
#include <ruvia/redis_executor.h>

#include "service/common/collector/collector.message.h"
#include "service/common/http/http.h"
#include "service/common/types/timestamp.h"
#include "service/modules/link/link.entity.h"

namespace service::link {

namespace {

int runtimeStateRank(std::string_view state, std::string_view reason) {
    if (reason == "target_owned") {
        return -1;
    }
    if (state == "connected") {
        return 6;
    }
    if (state == "listening") {
        return 5;
    }
    if (state == "reconnecting") {
        return 4;
    }
    if (state == "connecting") {
        return 3;
    }
    if (state == "error") {
        return 2;
    }
    if (state == "idle") {
        return 1;
    }
    return 0;
}

void mergeRuntimeState(entities::LinkRuntimeRecord& aggregate, const entities::LinkRuntimeRecord& worker, const std::string& prefix = {}) {
    const auto stateKey = prefix + "state";
    const auto reasonKey = prefix.empty() ? "state_reason" : prefix + "reason";
    const auto updatedKey = prefix + "updated_at_ms";
    const auto rank = runtimeStateRank(worker.text(stateKey), worker.text(reasonKey));
    const auto currentRank = runtimeStateRank(aggregate.text(stateKey), aggregate.text(reasonKey));
    if (aggregate.fields.contains(stateKey) &&
        (rank < currentRank || (rank == currentRank && worker.integer("updated_at_ms") <= aggregate.integer(updatedKey)))) {
        return;
    }
    aggregate.fields[stateKey] = worker.text(stateKey, "stopped");
    aggregate.fields[reasonKey] = worker.text(reasonKey);
    aggregate.fields[prefix + "error"] = worker.text(prefix + "error");
    aggregate.fields[prefix + "last_activity_at_ms"] = worker.text(prefix + "last_activity_at_ms", "0");
    aggregate.fields[updatedKey] = worker.text("updated_at_ms", "0");
}

void normalizeStandbyState(entities::LinkRuntimeRecord& status, const std::string& prefix = {}) {
    const auto reasonKey = prefix.empty() ? "state_reason" : prefix + "reason";
    if (status.text(reasonKey) != "target_owned") {
        return;
    }
    status.fields[prefix + "state"] = "connecting";
    status.fields[reasonKey].clear();
    status.fields[prefix + "error"].clear();
}

void aggregateWorkers(entities::LinkRuntimeRecord& status, const ruvia::redis_value& entryList) {
    std::map<std::string, entities::LinkRuntimeRecord> orderedWorkers;
    for (const auto& entry : entryList.array()) {
        if (entry.kind() != ruvia::redis_value::kind_type::array || entry.array().size() != 2) {
            service::common::fail(service::common::kServiceUnavailableErrorCode, "链路运行状态格式无效", 503);
        }
        const auto& keyVal = entry.array()[0];
        const auto& hashVal = entry.array()[1];
        if (!keyVal.is_string() || hashVal.kind() != ruvia::redis_value::kind_type::array) {
            service::common::fail(service::common::kServiceUnavailableErrorCode, "链路运行状态格式无效", 503);
        }
        entities::LinkRuntimeRecord worker;
        const auto& values = hashVal.array();
        for (std::size_t k = 0; k + 1 < values.size(); k += 2) {
            if (!values[k].is_string() || !values[k + 1].is_string()) {
                service::common::fail(service::common::kServiceUnavailableErrorCode, "链路运行状态格式无效", 503);
            }
            worker.fields.insert_or_assign(std::string(values[k].string()), std::string(values[k + 1].string()));
        }
        orderedWorkers.emplace(std::string(keyVal.string()), std::move(worker));
    }
    if (orderedWorkers.empty()) {
        return;
    }
    std::int64_t connectionCount = 0;
    std::int64_t lastActivityAt = 0;
    std::string clients;
    std::set<std::string> targetPrefixes;
    for (const auto& [_, worker] : orderedWorkers) {
        connectionCount += worker.integer("connection_count");
        lastActivityAt = std::max(lastActivityAt, worker.integer("last_activity_at_ms"));
        const auto endpoints = worker.text("remote_endpoints");
        std::size_t start = 0;
        while (start < endpoints.size()) {
            const auto end = endpoints.find(',', start);
            if (!clients.empty()) {
                clients.push_back('\n');
            }
            clients.append(endpoints, start, end == std::string::npos ? std::string::npos : end - start);
            if (end == std::string::npos) {
                break;
            }
            start = end + 1;
        }
        mergeRuntimeState(status, worker);
        for (const auto& [name, value] : worker.fields) {
            if (!name.starts_with("target:") || !name.ends_with(":state")) {
                continue;
            }
            const auto prefix = name.substr(0, name.size() - 5);
            targetPrefixes.insert(prefix);
            mergeRuntimeState(status, worker, prefix);
        }
    }
    normalizeStandbyState(status);
    for (const auto& prefix : targetPrefixes) {
        normalizeStandbyState(status, prefix);
    }
    status.fields["connection_count"] = std::to_string(connectionCount);
    status.fields["clients"] = std::move(clients);
    status.fields["last_activity_at_ms"] = std::to_string(lastActivityAt);
}

} // namespace

ruvia::task<std::vector<entities::LinkRuntimeRecord>> LinkRuntimeService::load(service::middleware::RequestContext& c, std::span<const entities::LinkDetails> rows) {
    std::vector<entities::LinkRuntimeRecord> statuses(rows.size());
    static const ruvia::redis_script script{ entities::kLinkRuntimeBatchScript };
    const auto configuredCollectors = c.env().get<std::size_t>("COLLECTOR_WORKERS").value_or(0);
    const auto fallbackSlots = std::max<unsigned>(std::thread::hardware_concurrency(), 8U);
    const auto workerSlots = std::clamp<std::size_t>(std::max<std::size_t>(configuredCollectors, fallbackSlots), 8, 64);

    std::vector<std::string> ownerKeys;
    std::vector<std::string> prefixes;
    ownerKeys.reserve(rows.size());
    prefixes.reserve(rows.size());
    std::vector<std::string_view> keys;
    keys.reserve(rows.size());
    std::vector<std::string_view> args;
    const auto slotsText = std::to_string(workerSlots);
    args.reserve(rows.size() + 1);
    args.push_back(slotsText);

    for (const auto& row : rows) {
        const auto& id = row.get<"id">();
        keys.push_back(ownerKeys.emplace_back(service::message::collector::linkOwnerKey(id)));
        args.push_back(prefixes.emplace_back(service::message::collector::linkRuntimePrefix(id)));
    }

    ruvia::redis_value reply;
    try {
        reply = co_await redis(c).eval_script(script, keys, args);
    } catch (const ruvia::redis_error& error) {
        if (error.code() == ruvia::backend_error_code::cancelled) {
            throw;
        }
        service::common::fail(service::common::kServiceUnavailableErrorCode, "链路运行状态暂不可用", 503);
    }
    if (reply.kind() != ruvia::redis_value::kind_type::array || reply.array().size() != rows.size()) {
        service::common::fail(service::common::kServiceUnavailableErrorCode, "链路运行状态暂不可用", 503);
    }
    const auto& perLink = reply.array();
    for (std::size_t index = 0; index < perLink.size(); ++index) {
        if (perLink[index].kind() != ruvia::redis_value::kind_type::array) {
            service::common::fail(service::common::kServiceUnavailableErrorCode, "链路运行状态格式无效", 503);
        }
        aggregateWorkers(statuses[index], perLink[index]);
    }
    co_return statuses;
}

RuntimeDto LinkRuntimeService::describe(const entities::LinkRuntimeRecord& runtime, std::optional<std::string_view> targetId) {
    const auto prefix = targetId ? "target:" + std::string(*targetId) + ':' : std::string{};
    RuntimeDto result{};
    result.set<"state">(runtime.text(prefix + "state", "stopped"))
        .set<"reason">(runtime.text(targetId ? prefix + "reason" : "state_reason"))
        .set<"error">(runtime.text(prefix + "error"));
    if (!targetId) {
        ruvia::model_boxed_array<ruvia::model_string> clients{};
        const auto clientText = runtime.text("clients");
        std::size_t start = 0;
        while (start < clientText.size()) {
            const auto end = clientText.find('\n', start);
            clients.emplace_back(clientText.substr(start, end == std::string::npos ? std::string::npos : end - start));
            if (end == std::string::npos) {
                break;
            }
            start = end + 1;
        }
        result.set<"clientCount">(runtime.integer("connection_count"));
        result.set<"clients">(std::move(clients));
    }
    const auto lastActivityAt = runtime.integer(prefix + "last_activity_at_ms");
    if (lastActivityAt > 0) {
        result.set<"lastActivityAt">(service::common::utcTimestampFromMilliseconds(lastActivityAt));
    }
    return result;
}

} // namespace service::link
