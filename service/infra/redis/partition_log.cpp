#include "service/infra/redis/partition_log.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <exception>
#include <memory>
#include <optional>
#include <partition_script.h>
#include <stdexcept>
#include <utility>

#include <ruvia/decimal_text.h>
#include <ruvia/worker_timer.h>

#include "service/common/live/live.port.h"
#include "service/common/worker/identity.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/commands.h"
#include "service/infra/worker/wake.h"

namespace service::infra::redis {

const ruvia::redis_script& partitionScript() {
    static const ruvia::redis_script script{ kPartitionScript };
    return script;
}

std::string packFields(std::span<const message::StreamField> fields) {
    std::size_t size = 0;
    for (const auto& field : fields) {
        size += field.name.size() + field.value.size() + 6;
    }
    std::string out;
    out.reserve(size);
    for (const auto& field : fields) {
        out.append(field.name).append("=").append(std::to_string(field.value.size())).append(":").append(field.value);
    }
    return out;
}

namespace {
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

void unpackFields(message::StreamMessage& entry, std::string_view bytes) {
    while (!bytes.empty()) {
        const auto equal = bytes.find('=');
        const auto colon = bytes.find(':');
        if (equal == 0 || equal >= colon || colon == bytes.npos) {
            throw std::runtime_error("invalid partition log field");
        }
        const auto name = bytes.substr(0, equal);
        const auto size = ruvia::parse_integer<std::size_t>(bytes.substr(equal + 1, colon - equal - 1));
        bytes.remove_prefix(colon + 1);
        if (!size || *size > bytes.size()) {
            throw std::runtime_error("invalid partition log length");
        }
        entry.fields.push_back({ std::string(name), std::string(bytes.substr(0, *size)) });
        bytes.remove_prefix(*size);
    }
}

struct Window {
    unsigned samples = 256;
    unsigned partitions = 8;
    Clock::time_point nextClaim{};

    void adjust(std::size_t processed, Clock::duration elapsed, bool failed) {
        // Reduce simultaneous ownership on slow commits, not just rows per query.
        if (failed || elapsed > 500ms) {
            partitions = std::max(1U, partitions / 2);
            samples = std::max(32U, samples / 2);
        } else if (elapsed < 150ms) {
            if (processed >= samples) {
                samples = std::min(256U, samples + 32);
            }
            partitions = std::min(8U, partitions + 1);
        }
    }
};

ruvia::task<void> processClaim(const ruvia::redis_executor& redis, std::span<const std::string_view> keys, std::string_view group, std::string_view worker, ruvia::redis_value reply, Window& window, const ApplyBatch& apply) {
    const auto start = Clock::now();
    const auto parts = reply.array();
    constexpr std::size_t maxPartitions = 16;
    if (parts.size() < 4 || parts.size() > 3 + maxPartitions || !parts[0].is_string() || !parts[1].is_string() || !parts[2].is_array() || parts[2].array().size() != 3) {
        throw std::runtime_error("invalid partition claim");
    }
    const auto revisions = parts[2].array();
    std::size_t count = 0;
    for (const auto& part : parts.subspan(3)) {
        if (!part.is_array() || part.array().size() != 3 || !part.array()[0].is_string() || !part.array()[1].is_integer() || !part.array()[2].is_array() || part.array()[2].array().empty()) {
            throw std::runtime_error("invalid partition result");
        }
        count += part.array()[2].array().size();
    }
    std::string payload;
    std::exception_ptr failure;
    try {
        std::vector<message::StreamMessage> messages;
        messages.reserve(count);
        for (const auto& part : parts.subspan(3)) {
            const auto partition = part.array()[0].string();
            const bool reset = part.array()[1].integer() != 0;
            for (const auto& row : part.array()[2].array()) {
                if (!row.is_array() || row.array().size() != 3 || !row.array()[0].is_string() || !row.array()[1].is_string() || !row.array()[2].is_string()) {
                    throw std::runtime_error("invalid partition row");
                }
                auto& entry = messages.emplace_back();
                entry.id = row.array()[0].string();
                entry.fields.reserve(messages.size() == 1 ? 34 : 31);
                unpackFields(entry, row.array()[1].string());
                entry.fields.push_back({ "partition_version", std::string(parts[1].string()) });
                entry.fields.push_back({ "partition_id", std::string(partition) });
                if (reset) {
                    entry.fields.push_back({ "partition_reset", "1" });
                }
                if (row.array()[2].string() == "1") {
                    entry.fields.push_back({ "raw_replay", "1" });
                }
            }
        }
        auto& fields = messages.front().fields;
        fields.push_back({ "alert_revision", std::string(revisions[0].string()) });
        fields.push_back({ "sync_revision", std::string(revisions[1].string()) });
        fields.push_back({ "delivery_revision", std::string(revisions[2].string()) });
        payload = co_await apply(messages);
    } catch (...) {
        failure = std::current_exception();
    }
    window.adjust(count, Clock::now() - start, static_cast<bool>(failure));
    // Pace sparse claims from their start, never extend an existing lease.
    // A full window or a slow commit needs no additional wait.
    window.nextClaim = count < 64 ? start + 10ms : start;
    std::array<std::string_view, 5 + maxPartitions> finish{ failure ? "retry" : "ack", group, worker, parts[0].string() };
    std::size_t used = 4;
    if (!payload.empty()) {
        finish[used++] = payload;
    }
    for (const auto& part : parts.subspan(3)) {
        finish[used++] = part.array()[0].string();
    }
    const auto done = co_await redis.eval_script(partitionScript(), keys.first(payload.empty() ? 1 : 2), std::span(finish).first(used));
    if (!done.is_integer()) {
        throwReplyError("finish partition lease", done);
    }
    if (!done.integer()) {
        throw std::runtime_error("partition lease expired before commit");
    }
    if (failure) {
        std::rethrow_exception(failure);
    }
}
} // namespace

ruvia::task<void> consumePartitions(ruvia::web_worker_context& context, std::string_view root, std::string_view group, StartupSignal& ready, ruvia::stop_token stop, std::array<std::string_view, 3> revisions, std::string channel, ApplyBatch apply) {
    const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
    const auto& hub = context.worker_state<std::shared_ptr<common::LivePort>>();
    const auto worker = identity.instanceId + ':' + std::to_string(identity.index);
    const auto guard = identity.channels.name({ root, ":", group });
    const auto personal = guard + ':' + worker;
    WakeLatch wake(context.worker());
    // A new claim supersedes the queue snapshot, not the shared watchdog:
    // Redis can coalesce watchdog publications across many empty queues.
    constexpr auto never = Clock::time_point::max();
    auto watchdog = never;
    auto queueDeadline = never;
    bool notified = true;
    auto watcher = hub->watch({ personal, guard }, [&personal, &notified, &watchdog, &wake](std::string_view source, std::string_view value) {
        if (source == personal) {
            notified = true;
        } else if (const auto delay = ruvia::parse_integer<unsigned>(value); delay && *delay <= 30000) {
            watchdog = std::min(watchdog, Clock::now() + std::chrono::milliseconds(*delay));
        }
        wake.notify();
    },
                              [&notified, &wake](bool confirmed) {
                                  notified = confirmed;
                                  wake.notify();
                              });
    const std::string_view keys[]{ root, channel };
    const std::string_view claimKeys[]{ root, revisions[0], revisions[1], revisions[2] };
    Window window;
    auto backoff = 100ms;
    while (!stop.stop_requested()) {
        if (!watcher->confirmed()) {
            (void)co_await wake.wait({ .stop_token_ = stop });
            continue;
        }
        ready.markReady();
        const auto now = Clock::now();
        const auto deadline = std::min(watchdog, queueDeadline);
        if (!notified && deadline > now) {
            std::optional<std::chrono::milliseconds> timeout;
            if (deadline != never) {
                timeout = std::chrono::ceil<std::chrono::milliseconds>(deadline - now);
            }
            (void)co_await wake.wait({ .timeout_ = timeout, .stop_token_ = stop });
            continue;
        }
        notified = false;
        queueDeadline = never;
        if (watchdog <= now) {
            watchdog = never;
        }
        bool failed = false;
        try {
            const auto limit = std::to_string(window.samples);
            const auto parallel = std::to_string(window.partitions);
            const std::string_view args[]{ "claim", group, worker, limit, parallel };
            auto reply = co_await redis.eval_script(partitionScript(), claimKeys, args);
            if (reply.is_integer()) {
                if (reply.integer() > 0) {
                    queueDeadline = Clock::now() + std::chrono::milliseconds(reply.integer());
                }
            } else if (reply.is_array()) {
                co_await processClaim(redis, keys, group, worker, std::move(reply), window, apply);
                const auto remaining = window.nextClaim - Clock::now();
                if (remaining > Clock::duration::zero()) {
                    (void)co_await ruvia::sleep_for(context.worker(), std::chrono::ceil<std::chrono::milliseconds>(remaining), stop);
                }
                notified = true;
            } else {
                throwReplyError("claim partition", reply);
            }
            backoff = 100ms;
        } catch (const std::exception& error) {
            if (stop.stop_requested()) {
                break;
            }
            LOG_ERROR << "partition consumer " << group << " worker " << identity.index << ": " << error.what();
            failed = true;
        }
        if (failed) {
            (void)co_await ruvia::sleep_for(context.worker(), backoff, stop);
            backoff = std::min(5000ms, backoff * 2);
            notified = true;
        }
    }
    watcher.reset();
    // Worker shutdown cancels its Redis capability. The next init or wake
    // reaps the disconnected subscriber; component-only stops can still leave.
    if (context.worker_state<ruvia::stop_token>().stop_requested()) {
        co_return;
    }
    const std::string_view leave[]{ "leave", group, worker };
    try {
        const auto result = co_await ruvia::redis(context).with_options({ .timeout_ = 1s }).eval_script(partitionScript(), std::span(keys).first(1), leave);
        if (!result.is_integer()) {
            throwReplyError("unregister partition waiter", result);
        }
    } catch (const std::exception& error) {
        LOG_WARN << "partition waiter cleanup: " << error.what();
    }
}
} // namespace service::infra::redis
