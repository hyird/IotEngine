#include "service/features/collector/ownership/ownership.processor.h"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <optional>
#include <utility>

#include <ruvia/operation_options.h>

#include "service/common/collector/collector.message.h"
#include "service/features/collector/ownership/ownership.entity.h"
#include "service/utils/redis.h"

namespace service::collector::ownership {

ruvia::task<bool> retainTarget(const ruvia::redis_executor& redis, std::string_view linkId, std::string_view targetId, std::string_view owner) {
    const auto lease = message::collector::targetOwnerKey(linkId, targetId);
    const std::string_view keys[]{ lease };
    const std::string_view args[]{ owner };
    static const ruvia::redis_script script{ kRetainTargetScript };
    const auto reply = co_await redis.eval_script(script, keys, args);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        utils::redis::throwValue("claim target ownership", reply);
    }
    co_return reply.integer() == 1;
}

ruvia::task<std::vector<bool>> renewTargetsBatch(
    const ruvia::redis_executor& redis,
    const std::vector<std::tuple<std::string, std::string, std::string>>& items
) {
    if (items.empty()) {
        co_return std::vector<bool>{};
    }
    static const ruvia::redis_script script{ kRenewTargetScript };
    const auto replies = co_await utils::redis::evalShaPipeline(
        redis,
        script,
        "renew target ownership batch",
        items.size(),
        [&](auto& batch, std::string_view sha, std::size_t index) {
            const auto& [linkId, targetId, owner] = items[index];
            const auto key = message::collector::targetOwnerKey(linkId, targetId);
            const std::string_view keys[]{ key };
            const std::string_view args[]{ owner };
            batch.eval_sha(sha, keys, args);
        }
    );
    std::vector<bool> results;
    results.reserve(replies.size());
    for (const auto& reply : replies) {
        if (reply.kind() != ruvia::redis_value::kind_type::integer) {
            utils::redis::throwValue("renew target ownership batch", reply);
        }
        results.push_back(reply.integer() == 1);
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
        utils::redis::throwValue("release target ownership", reply);
    }
}

ruvia::task<OwnedSnapshot> retain(const ruvia::redis_executor& redis, RuntimeSnapshot snapshot, std::string_view instanceId, std::map<std::string, LinkLease, std::less<>>& leases) {
    bool ownershipChanged = false;
    std::erase_if(leases, [&snapshot, &ownershipChanged](const auto& entry) {
        const bool removed = std::none_of(snapshot.links.begin(), snapshot.links.end(), [&entry](const auto& link) {
            return link.id == entry.first;
        });
        ownershipChanged = ownershipChanged || (removed && entry.second.owned);
        return removed;
    });
    std::optional<std::chrono::steady_clock::time_point> nextAttempt;
    for (const auto& link : snapshot.links) {
        auto [current, inserted] = leases.try_emplace(link.id);
        auto& state = current->second;
        const auto began = std::chrono::steady_clock::now();
        if (inserted || (state.nextAttempt && *state.nextAttempt <= began)) {
            state.nextAttempt = began;
            const auto lease = message::collector::linkOwnerKey(link.id);
            const std::string_view keys[]{ lease };
            const std::string_view args[]{ instanceId };
            static const ruvia::redis_script script{ kRetainLinkOwnershipScript };
            const auto reply = co_await redis.eval_script(script, keys, args);
            if (reply.kind() != ruvia::redis_value::kind_type::array ||
                reply.array().size() != 2 ||
                reply.array()[0].kind() != ruvia::redis_value::kind_type::integer ||
                reply.array()[1].kind() != ruvia::redis_value::kind_type::integer) {
                utils::redis::throwValue("claim link ownership", reply);
            }
            const bool owned = reply.array()[0].integer() == 1;
            ownershipChanged = ownershipChanged || state.owned != owned;
            state.owned = owned;
            const auto ttl = reply.array()[1].integer();
            // A foreign permanent lease has no expiration to wake for. A key that
            // vanished between GET and PTTL gets a bounded retry, never a busy loop.
            if (!state.owned && ttl == -1) {
                state.nextAttempt.reset();
            } else {
                const auto delay = ttl < 0 ? std::int64_t{ 250 }
                    : state.owned          ? (std::max)(std::int64_t{ 1 }, ttl / 3)
                                           : (std::max)(std::int64_t{ 1 }, ttl);
                state.nextAttempt = began + std::chrono::milliseconds(delay);
            }
        }
        if (state.nextAttempt && (!nextAttempt || *state.nextAttempt < *nextAttempt)) {
            nextAttempt = state.nextAttempt;
        }
    }
    std::erase_if(snapshot.links, [&leases](const auto& link) {
        return !leases.at(link.id).owned;
    });
    std::erase_if(snapshot.devices, [&leases](const auto& device) {
        const auto lease = leases.find(device.linkId);
        return lease == leases.end() || !lease->second.owned;
    });
    const auto wait = nextAttempt
        ? std::optional{ (std::max)(std::chrono::milliseconds(1), *ruvia::operation_deadline(*nextAttempt).remaining()) }
        : std::nullopt;
    snapshot.buildIndexes();
    co_return OwnedSnapshot{ std::move(snapshot), wait, ownershipChanged };
}

} // namespace service::collector::ownership
