#include "service/features/collector/mqtt/session_store.processor.h"

#include <exception>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/worker_signal.h>

#include "service/features/collector/mqtt/mqtt.entity.h"
#include "service/infra/redis/commands.h"

namespace service::collector::mqtt {

ruvia::task<SessionFields> loadSession(const ruvia::redis_executor& redis, SessionIdentity identity) {
    const auto key = sessionKey(identity.brokerIdentity);
    const std::string_view keys[]{ key };
    const std::string_view args[]{ identity.connectionId, identity.binding };
    static const ruvia::redis_script script{ kLoadSession };
    auto reply = co_await redis.eval_script(script, keys, args);
    if (!reply.is_array() || reply.array().size() % 2) {
        infra::redis::throwReplyError("load MQTT session", reply);
    }
    auto fields = std::move(reply).take_array();
    SessionFields result;
    for (std::size_t i = 0; i < fields.size(); i += 2) {
        if (fields[i].string() != "connection") {
            result.emplace(std::move(fields[i]).take_string(), std::move(fields[i + 1]).take_string());
        }
    }
    co_return result;
}

struct SessionWriter::Request {
    SessionIdentity identity;
    const SessionChanges& changes;
    ruvia::worker_signal ready;
    std::string key, writes, deletes;
    std::exception_ptr error;
};

ruvia::task<void> SessionWriter::commit(SessionIdentity identity, SessionChanges changes) {
    if (changes.empty()) {
        co_return;
    }
    // 一批在写、一批等待；不为凑批延迟首条。超限由连接关闭并按协议恢复。
    constexpr std::size_t kBatchBytes = 32 * 1024 * 1024;
    constexpr std::size_t kBatchSessions = 256;
    std::size_t bytes = 128 + identity.connectionId.size() + identity.binding.size() + identity.brokerIdentity.size();
    for (const auto& [field, value] : changes.fields) {
        bytes += field.size() + value.size() + 32;
    }
    if (pending_.size() >= kBatchSessions || bytes > kBatchBytes - pendingBytes_) {
        throw std::length_error("MQTT checkpoint capacity exceeded");
    }
    // Ingress 等待 commit 到结束，故请求和身份在整个批次内有效。
    Request request{ identity, changes, ruvia::worker_signal(redis_.worker()), sessionKey(identity.brokerIdentity) };
    const bool first = pending_.empty();
    pending_.push_back(&request);
    pendingBytes_ += bytes;
    if (!first || !writing_.empty()) {
        co_await request.ready.wait();
    }
    if (first) {
        writing_.swap(pending_);
        pendingBytes_ = 0;
        try {
            co_await flush();
        } catch (...) {
            const auto error = std::current_exception();
            for (auto* item : writing_) {
                item->error = error;
            }
        }
        for (auto* item : writing_) {
            if (item != &request) {
                item->ready.notify();
            }
        }
        writing_.clear();
        if (!pending_.empty()) {
            pending_.front()->ready.notify();
        }
    }
    if (request.error) {
        std::rethrow_exception(request.error);
    }
}

ruvia::task<void> SessionWriter::flush() {
    std::vector<std::string_view> keys, args;
    keys.reserve(writing_.size());
    std::size_t count = 5 * writing_.size();
    for (const auto* item : writing_) {
        count += 2 * item->changes.fields.size();
    }
    args.reserve(count);
    for (auto* item : writing_) {
        const auto& changes = item->changes;
        keys.emplace_back(item->key);
        args.emplace_back(item->identity.connectionId);
        args.emplace_back(item->identity.binding);
        args.emplace_back(!changes.reset ? "update" : changes.fields.empty() ? "clear"
                                                                             : "reset");
        const auto counts = args.size();
        args.resize(counts + 2);
        // 绑定由会话身份提供。其余字段按写入和删除分组，每组一次提交。
        for (const auto& [field, value] : changes.fields) {
            if (field != "binding" && !value.empty()) {
                args.emplace_back(field);
                args.emplace_back(value);
            }
        }
        const auto end = args.size();
        for (const auto& [field, value] : changes.fields) {
            if (field != "binding" && value.empty()) {
                args.emplace_back(field);
            }
        }
        item->writes = std::to_string(end - counts - 2);
        item->deletes = std::to_string(args.size() - end);
        args[counts] = item->writes;
        args[counts + 1] = item->deletes;
    }
    static const ruvia::redis_script script{ kCommitSession };
    const auto reply = co_await redis_.eval_script(script, keys, args);
    if (!reply.is_array() || reply.array().size() != writing_.size()) {
        infra::redis::throwReplyError("commit MQTT sessions", reply);
    }
    for (std::size_t i = 0; i < writing_.size(); ++i) {
        const auto& result = reply.array()[i];
        if (!result.is_integer() || result.integer() != 1) {
            try {
                infra::redis::throwReplyError("commit MQTT session", result);
            } catch (...) {
                writing_[i]->error = std::current_exception();
            }
        }
    }
}

} // namespace service::collector::mqtt
