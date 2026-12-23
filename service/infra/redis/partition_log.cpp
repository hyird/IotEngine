#include "service/infra/redis/partition_log.h"

#include <algorithm>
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
    entry.fields.reserve(28);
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
    auto parts = std::move(reply).take_array();
    if (parts.size() < 3 || !parts[0].is_string() || !parts[1].is_string()) {
        throw std::runtime_error("invalid partition claim");
    }
    std::vector<std::string_view> finish{ "ack", group, worker, parts[0].string() };
    finish.reserve(parts.size() + 2);
    std::size_t count = 0;
    for (auto& part : std::span(parts).subspan(2)) {
        if (!part.is_array() || part.array().size() != 2 || !part.array()[0].is_string() || !part.array()[1].is_array()) {
            throw std::runtime_error("invalid partition result");
        }
        finish.push_back(part.array()[0].string());
        count += part.array()[1].array().size();
    }
    std::exception_ptr failure;
    try {
        std::vector<message::StreamMessage> messages;
        messages.reserve(count);
        for (const auto& part : std::span(parts).subspan(2)) {
            for (const auto& row : part.array()[1].array()) {
                if (!row.is_array() || row.array().size() != 2 || !row.array()[0].is_string() || !row.array()[1].is_array()) {
                    throw std::runtime_error("invalid partition row");
                }
                const auto& fields = row.array()[1].array();
                if (fields.size() != 6 || !fields[1].is_string() || !fields[5].is_string()) {
                    throw std::runtime_error("invalid partition record");
                }
                if (fields[5].string() == "1" && group != "history") {
                    continue;
                }
                auto& entry = messages.emplace_back();
                entry.id = row.array()[0].string();
                unpackFields(entry, fields[1].string());
                entry.fields.push_back({ "partition_version", std::string(parts[1].string()) });
            }
        }
        if (!messages.empty()) {
            co_await apply(messages);
        }
    } catch (...) {
        failure = std::current_exception();
        finish[0] = "retry";
    }
    window.adjust(count, Clock::now() - start, static_cast<bool>(failure));
    // Pace sparse claims from their start, never extend an existing lease.
    // A full window or a slow commit needs no additional wait.
    window.nextClaim = count < 64 ? start + 10ms : start;
    const auto done = co_await redis.eval_script(partitionScript(), keys, finish);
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

ruvia::task<void> consumePartitions(ruvia::web_worker_context& context, std::string_view root, std::string_view group, StartupSignal& ready, ruvia::stop_token stop, ApplyBatch apply) {
    const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
    const auto& hub = context.worker_state<std::shared_ptr<common::LivePort>>();
    const auto worker = identity.instanceId + ':' + std::to_string(identity.index);
    const auto guard = identity.channels.name({ root, ":", group });
    const auto personal = guard + ':' + worker;
    WakeLatch wake(context.worker());
    std::optional<Clock::time_point> deadline;
    bool notified = true;
    auto watcher = hub->watch({ personal, guard }, [&personal, &notified, &deadline, &wake](std::string_view channel, std::string_view value) {
        if (channel == personal) {
            notified = true;
        } else if (const auto delay = ruvia::parse_integer<unsigned>(value); delay && *delay <= 30000) {
            const auto next = Clock::now() + std::chrono::milliseconds(*delay);
            if (!deadline || next < *deadline) {
                deadline = next;
            }
        }
        wake.notify();
    },
                              [&notified, &wake](bool confirmed) {
                                  notified = confirmed;
                                  wake.notify();
                              });
    const std::string_view keys[]{ root };
    Window window;
    auto backoff = 100ms;
    while (!stop.stop_requested()) {
        if (!watcher->confirmed()) {
            (void)co_await wake.wait({ .stop_token_ = stop });
            continue;
        }
        ready.markReady();
        if (!notified && (!deadline || *deadline > Clock::now())) {
            std::optional<std::chrono::milliseconds> timeout;
            if (deadline) {
                timeout = std::max(1ms, std::chrono::ceil<std::chrono::milliseconds>(*deadline - Clock::now()));
            }
            (void)co_await wake.wait({ .timeout_ = timeout, .stop_token_ = stop });
            continue;
        }
        notified = false;
        if (deadline && *deadline <= Clock::now()) {
            deadline.reset();
        }
        bool failed = false;
        try {
            const auto limit = std::to_string(window.samples);
            const auto parallel = std::to_string(window.partitions);
            const std::string_view args[]{ "claim", group, worker, limit, parallel };
            auto reply = co_await redis.eval_script(partitionScript(), keys, args);
            if (reply.is_integer()) {
                if (reply.integer() > 0) {
                    const auto next = Clock::now() + std::chrono::milliseconds(reply.integer());
                    if (!deadline || next < *deadline) {
                        deadline = next;
                    }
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
        const auto result = co_await ruvia::redis(context).with_options({ .timeout_ = 1s }).eval_script(partitionScript(), keys, leave);
        if (!result.is_integer()) {
            throwReplyError("unregister partition waiter", result);
        }
    } catch (const std::exception& error) {
        LOG_WARN << "partition waiter cleanup: " << error.what();
    }
}
} // namespace service::infra::redis
