#pragma once

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/common/messaging/stream.h"

namespace service::infra::redis {

[[noreturn]] inline void throwReplyError(std::string_view operation, const ruvia::redis_value& value) {
    std::string message(operation);
    message += " failed";
    if (value.is_error()) {
        message += ": ";
        message.append(value.error());
        throw ruvia::redis_error(ruvia::backend_error_code::command_failed, message);
    }
    throw std::runtime_error(message);
}

// Redis deadlines and their comparison clock are both in integral milliseconds.
inline ruvia::task<std::int64_t> clockMilliseconds(const ruvia::redis_executor& redis) {
    const auto [seconds, micros] = co_await redis.command<std::pair<std::int64_t, std::int64_t>>("TIME");
    if (seconds < 0 || micros < 0 || micros >= 1000000 || seconds > ((std::numeric_limits<std::int64_t>::max)() - micros / 1000) / 1000) {
        throw std::runtime_error("invalid Redis clock");
    }
    co_return seconds * 1000 + micros / 1000;
}

[[nodiscard]] inline std::int64_t deadlineScore(double score) {
    if (!(score >= -0x1p63 && score < 0x1p63) || std::trunc(score) != score) {
        throw std::runtime_error("invalid Redis deadline score");
    }
    return static_cast<std::int64_t>(score);
}

template <typename Replies>
void requirePipelineSuccess(std::string_view operation, const Replies& replies) {
    for (const auto& reply : replies) {
        if (reply.is_error()) {
            throwReplyError(operation, reply);
        }
    }
}

// ---- Hash 状态 ----

template <typename Redis>
ruvia::task<void> writeHashFields(const Redis& redis, std::string_view key, const std::vector<service::message::StreamField>& fields) {
    if (fields.empty()) {
        co_return;
    }
    std::vector<std::pair<std::string_view, std::string_view>> entries;
    entries.reserve(fields.size());
    for (const auto& field : fields) {
        entries.emplace_back(field.name, field.value);
    }
    (void)co_await redis.hset(key, entries);
}

template <typename Redis>
ruvia::task<std::vector<service::message::StreamField>> hashEntries(const Redis& redis, std::string_view key) {
    auto entries = co_await redis.hget_all(key);
    std::vector<service::message::StreamField> result;
    result.reserve(entries.size());
    for (auto& entry : entries) {
        result.push_back({ std::move(entry).take_key(), std::move(entry).take_value() });
    }
    co_return result;
}

// ---- SCAN ----

template <typename Redis>
ruvia::task<std::vector<std::string>> scanMatchingKeys(const Redis& redis, std::string_view pattern) {
    std::vector<std::string> result;
    ruvia::redis_scan_options options{ .match_ = pattern, .count_ = 100 };
    do {
        const auto page = co_await redis.scan(options);
        const auto entries = page.entries();
        result.insert(result.end(), entries.begin(), entries.end());
        options.cursor_ = page.next_cursor();
    } while (options.cursor_);
    co_return result;
}

// queue synchronously encodes one stable call per index. Only a NOSCRIPT slot
// is known not to have executed; a transport failure must never replay a batch.
template <typename Queue>
ruvia::task<std::vector<ruvia::redis_value>> evalShaPipeline(
    const ruvia::redis_executor& redis,
    const ruvia::redis_script& script,
    std::string_view operation,
    std::size_t count,
    Queue queue
) {
    if (count == 0) {
        co_return std::vector<ruvia::redis_value>{};
    }
    auto batch = redis.pipeline();
    for (std::size_t index = 0; index < count; ++index) {
        queue(batch, script.sha1(), index);
    }
    auto replies = co_await std::move(batch).exec();
    std::vector<std::size_t> missing;
    for (std::size_t index = 0; index < replies.size(); ++index) {
        const auto& reply = replies[index];
        if (reply.is_error()) {
            if (reply.error() != "NOSCRIPT" && !reply.error().starts_with("NOSCRIPT ")) {
                throwReplyError(operation, reply);
            }
            missing.push_back(index);
        }
    }
    if (!missing.empty()) {
        (void)co_await redis.script_load(script.body());
        auto retry = redis.pipeline();
        for (const auto index : missing) {
            queue(retry, script.sha1(), index);
        }
        auto recovered = co_await std::move(retry).exec();
        requirePipelineSuccess(operation, recovered);
        for (std::size_t slot = 0; slot < missing.size(); ++slot) {
            replies[missing[slot]] = std::move(recovered[slot]);
        }
    }
    co_return replies;
}

} // namespace service::infra::redis
