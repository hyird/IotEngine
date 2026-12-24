#include "service/features/collector/mqtt/session_store.processor.h"

#include <string_view>
#include <utility>
#include <vector>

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

ruvia::task<void> commitSession(const ruvia::redis_executor& redis, SessionIdentity identity, SessionChanges changes) {
    const auto key = sessionKey(identity.brokerIdentity);
    const std::string_view keys[]{ key };
    std::vector<std::string_view> args;
    args.reserve(3 + changes.fields.size() * 2);
    args.emplace_back(identity.connectionId);
    args.emplace_back(identity.binding);
    args.emplace_back(!changes.reset ? "update" : changes.fields.empty() ? "clear"
                                                                         : "reset");
    for (const auto& [field, value] : changes.fields) {
        // 绑定来自会话身份，保活时仅续期，不重复发送或改写绑定。
        if (field != "binding") {
            args.emplace_back(field);
            args.emplace_back(value);
        }
    }
    static const ruvia::redis_script script{ kCommitSession };
    const auto reply = co_await redis.eval_script(script, keys, args);
    if (!reply.is_integer() || reply.integer() != 1) {
        infra::redis::throwReplyError("commit MQTT session", reply);
    }
}

} // namespace service::collector::mqtt
