#include "service/features/collector/ownership/ownership.processor.h"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <optional>
#include <span>
#include <utility>

#include <ruvia/operation_options.h>

#include "service/common/collector/collector.message.h"
#include "service/features/collector/ownership/ownership.entity.h"
#include "service/infra/redis/commands.h"

namespace service::collector::ownership {

ruvia::task<bool> retainTarget(const ruvia::redis_executor& redis, std::string_view linkId, std::string_view targetId, std::string_view owner) {
    const auto lease = message::collector::targetOwnerKey(linkId, targetId);
    const std::string_view keys[]{ lease };
    const std::string_view args[]{ owner };
    static const ruvia::redis_script script{ kRetainTargetScript };
    const auto reply = co_await redis.eval_script(script, keys, args);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        infra::redis::throwReplyError("claim target ownership", reply);
    }
    co_return reply.integer() == 1;
}

ruvia::task<std::vector<bool>> renewTargetsBatch(
    const ruvia::redis_executor& redis,
    const std::vector<TargetRenewal>& items
) {
    static const ruvia::redis_script script{ kRenewTargetScript };
    constexpr std::size_t limit = 128;
    const auto capacity = (std::min)(items.size(), limit);
    std::vector<bool> results;
    results.reserve(items.size());
    std::vector<std::string> storage;
    std::vector<std::string_view> keys;
    std::vector<std::string_view> owners;
    storage.reserve(capacity);
    keys.reserve(capacity);
    owners.reserve(capacity);
    auto remaining = std::span(items);
    while (!remaining.empty()) {
        const auto batch = remaining.first((std::min)(limit, remaining.size()));
        keys.clear();
        owners.clear();
        storage.clear();
        for (const auto& item : batch) {
            keys.emplace_back(storage.emplace_back(message::collector::targetOwnerKey(item.target.first, item.target.second)));
            owners.push_back(item.owner);
        }
        const auto reply = co_await redis.eval_script(script, keys, owners);
        if (!reply.is_array() || reply.array().size() != batch.size()) {
            infra::redis::throwReplyError("renew target ownership batch", reply);
        }
        for (const auto& result : reply.array()) {
            if (!result.is_integer()) {
                infra::redis::throwReplyError("renew target ownership", result);
            }
            results.push_back(result.integer() == 1);
        }
        remaining = remaining.subspan(batch.size());
    }
    co_return results;
}

ruvia::task<void> releaseTarget(const ruvia::redis_executor& redis, std::string_view linkId, std::string_view targetId, std::string_view owner) {
    const auto lease = message::collector::targetOwnerKey(linkId, targetId);
    const std::string_view keys[]{ lease };
    const std::string_view args[]{ owner };
    static const ruvia::redis_script script{ kReleaseTargetScript };
    const auto reply = co_await redis.eval_script(script, keys, args);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        infra::redis::throwReplyError("release target ownership", reply);
    }
}

ruvia::task<OwnedSnapshot> retain(const ruvia::redis_executor& redis, std::shared_ptr<const RuntimeSnapshot> desired, std::string_view instanceId, std::map<std::string, LinkLease, std::less<>>& leases, std::shared_ptr<const RuntimeSnapshot> current) {
    using namespace std::chrono;
    using Clock = steady_clock;

    struct Renewal {
        std::string key;
        LinkLease* lease;
        LinkLease next;
    };

    bool changed = false;
    std::optional<Clock::time_point> nextAttempt;
    const auto consider = [&nextAttempt](const LinkLease& lease) {
        if (lease.nextAttempt && (!nextAttempt || *lease.nextAttempt < *nextAttempt)) {
            nextAttempt = lease.nextAttempt;
        }
    };
    const auto began = Clock::now();
    std::vector<Renewal> due;
    for (const auto& link : desired->links) {
        auto [it, inserted] = leases.try_emplace(link.id);
        auto& state = it->second;
        if (inserted) {
            // 失败时仍在到期集合中；没有期限仅表示外部永久持有。
            state.nextAttempt = began;
        }
        if (state.nextAttempt && *state.nextAttempt <= began) {
            due.push_back({ message::collector::linkOwnerKey(link.id), &state, {} });
        } else {
            consider(state);
        }
    }

    static const ruvia::redis_script script{ kRetainLinkOwnershipScript };
    const std::string_view args[]{ instanceId };
    std::vector<std::string_view> keys;
    constexpr std::size_t limit = 256;
    keys.reserve((std::min)(limit, due.size()));
    for (std::size_t offset = 0; offset < due.size(); offset += limit) {
        const auto batch = std::span(due).subspan(offset, (std::min)(limit, due.size() - offset));
        keys.clear();
        for (const auto& renewal : batch) {
            keys.push_back(renewal.key);
        }
        const auto reply = co_await redis.eval_script(script, keys, args);
        if (!reply.is_array() || reply.array().size() != batch.size()) {
            infra::redis::throwReplyError("claim link ownership", reply);
        }
        for (std::size_t i = 0; i < batch.size(); ++i) {
            const auto& result = reply.array()[i];
            if (!result.is_integer()) {
                infra::redis::throwReplyError("claim link ownership", result);
            }
            auto& next = batch[i].next;
            next.owned = result.integer() == 0;
            const auto ttl = result.integer() - 3;
            if (next.owned) {
                next.nextAttempt = began + seconds(5);
            } else if (ttl != -1) {
                next.nextAttempt = ruvia::deadline_after(began, milliseconds(ttl < 0 ? 250 : (std::max)(std::int64_t{ 1 }, ttl)));
            }
        }
    }

    // 只有所有批次成功才推进本地所有权，避免失败重试漏掉前批的归属变化。
    for (const auto& renewal : due) {
        changed |= renewal.lease->owned != renewal.next.owned;
        *renewal.lease = renewal.next;
        consider(renewal.next);
    }
    if (leases.size() != desired->links.size()) {
        std::erase_if(leases, [&](const auto& entry) {
            if (desired->findLink(entry.first)) {
                return false;
            }
            changed |= entry.second.owned;
            return true;
        });
    }
    if (!current || changed) {
        if (std::ranges::all_of(leases, [](const auto& entry) {
                return entry.second.owned;
            })) {
            current = std::move(desired);
        } else {
            RuntimeSnapshot selected;
            for (const auto& link : desired->links) {
                if (leases.at(link.id).owned) {
                    selected.links.push_back(link);
                }
            }
            for (const auto& device : desired->devices) {
                const auto lease = leases.find(device.linkId);
                if (lease != leases.end() && lease->second.owned) {
                    selected.devices.push_back(device);
                }
            }
            selected.realtimeDevices = desired->realtimeDevices;
            current = makeRuntimeSnapshot(std::move(selected));
        }
    }
    const auto wait = nextAttempt
        ? std::optional{ (std::max)(milliseconds(1), *ruvia::operation_deadline(*nextAttempt).remaining()) }
        : std::nullopt;
    co_return OwnedSnapshot{ std::move(current), wait, changed };
}

} // namespace service::collector::ownership
