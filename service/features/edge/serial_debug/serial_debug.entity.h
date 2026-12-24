#pragma once
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/model_scalars.h>

namespace service::edge::serial_debug {

// Directed Pub/Sub wakes browser waiters; the ordered event backlog remains
// persisted independently of subscriber availability.

// KEYS: node session, owner, closed marker. ARGV: node session.
inline constexpr std::string_view kRegisterSessionScript = R"lua(
if redis.call('GET',KEYS[1]) ~= ARGV[1] or redis.call('EXISTS',KEYS[3]) == 1 then return 0 end
if not redis.call('SET',KEYS[2],ARGV[1],'EX',60,'NX') then return 0 end
return 1
)lua";

// KEYS: node session, owner, node input queue, closed marker.
// ARGV: node session, envelope.
inline constexpr std::string_view kEnqueueScript = R"lua(
if redis.call('GET',KEYS[1]) ~= ARGV[1] or redis.call('GET',KEYS[2]) ~= ARGV[1] then return 0 end
if redis.call('EXISTS',KEYS[4]) == 1 then return 0 end
if redis.call('LLEN',KEYS[3]) >= 64 then return 0 end
redis.call('EXPIRE',KEYS[2],60)
redis.call('RPUSH',KEYS[3],ARGV[2])
redis.call('EXPIRE',KEYS[3],15)
return 1
)lua";

// Fence commands before reading the last accepted sequence. Concurrent closes
// use that same sequence; the winner both enqueues and releases the binding.
// KEYS: browser binding, request sequence, closed marker. ARGV: binding.
inline constexpr std::string_view kBeginCloseScript = R"lua(
if redis.call('GET',KEYS[1]) ~= ARGV[1] then return 0 end
redis.call('SET',KEYS[3],'1','EX',120)
return redis.call('GET',KEYS[2])
)lua";

// KEYS: node session, owner, input, binding, sequence, output.
// ARGV: node session, binding, envelope. -1 means queue full, 0 already gone.
inline constexpr std::string_view kCloseScript = R"lua(
if redis.call('GET',KEYS[4]) ~= ARGV[2] then return 0 end
local owned=redis.call('GET',KEYS[2]) == ARGV[1]
local send=owned and redis.call('GET',KEYS[1]) == ARGV[1]
if send then
 if redis.call('LLEN',KEYS[3]) >= 64 then return -1 end
 redis.call('RPUSH',KEYS[3],ARGV[3])
 redis.call('EXPIRE',KEYS[3],15)
end
if owned then redis.call('DEL',KEYS[2],KEYS[6]) end
redis.call('DEL',KEYS[4],KEYS[5])
if send then return 1 end
return 0
)lua";

// KEYS: browser binding, request sequence, owner, closed marker.
// ARGV: binding, request sequence, node session.
inline constexpr std::string_view kAcceptCommandScript = R"lua(
if redis.call('GET',KEYS[1]) ~= ARGV[1] or redis.call('GET',KEYS[3]) ~= ARGV[3] or redis.call('EXISTS',KEYS[4]) == 1 then return 0 end
local previous=tonumber(redis.call('GET',KEYS[2]) or '0')
if tonumber(ARGV[2]) <= previous then return 0 end
redis.call('SET',KEYS[2],ARGV[2],'EX',60)
redis.call('EXPIRE',KEYS[1],60)
return 1
)lua";

// KEYS: owner, output, node session.
// ARGV: node session, event JSON, event topic.
inline constexpr std::string_view kSaveSerialEventScript = R"lua(
if redis.call('GET',KEYS[1]) ~= ARGV[1] or redis.call('GET',KEYS[3]) ~= ARGV[1] then return 0 end
redis.call('RPUSH',KEYS[2],ARGV[2])
redis.call('LTRIM',KEYS[2],-256,-1)
redis.call('EXPIRE',KEYS[2],60)
redis.call('PUBLISH', ARGV[3], '')
return 1
)lua";

// KEYS: owner, output. ARGV: node session.
inline constexpr std::string_view kReleaseScript = R"lua(
if redis.call('GET',KEYS[1]) == ARGV[1] then redis.call('DEL',KEYS[1],KEYS[2]) end
return 1
)lua";

// 目标是浏览器 Redis String 绑定记录的一部分，保留节点完整连接身份与串口路径。
struct SerialTargetRecord final {
    std::string nodeId;
    std::string nodeSession;
    std::string path;

    static std::optional<SerialTargetRecord> decode(std::string_view value) {
        const auto first = value.find('\n');
        const auto second = first == value.npos ? value.npos : value.find('\n', first + 1);
        if (first == value.npos || second == value.npos) {
            return std::nullopt;
        }
        SerialTargetRecord record{ std::string(value.substr(0, first)),
                                   std::string(value.substr(first + 1, second - first - 1)),
                                   std::string(value.substr(second + 1)) };
        if (!ruvia::uuid::try_parse(record.nodeId) || !record.path.starts_with("/dev/") ||
            record.path.size() > 96 || record.path.find_first_of("\r\n") != std::string::npos) {
            return std::nullopt;
        }
        return record;
    }
};

// 所有者与节点完整连接身份绑定，Lua 比较后续期和释放，不能用 ORM 非原子更新替代。
struct SessionRecord final {
    std::string nodeSession;

    static std::string key(std::string_view nodeId, std::string_view sessionId) {
        return "iot:edge:serial:session:" + std::string(nodeId) + ":" + std::string(sessionId);
    }
};

// 浏览器会话绑定用户及实际 WS 连接；Redis String 与 Lua 条件释放不能用 Hash ORM 替代。
struct BrowserBindingRecord final {
    std::string userId;
    std::string connectionId;
    SerialTargetRecord ticket;

    static std::string key(std::string_view id) {
        return "iot:edge:serial:browser:" + std::string(id);
    }

    static std::string sequenceKey(std::string_view id) {
        return "iot:edge:serial:sequence:" + std::string(id);
    }

    static std::string closedKey(std::string_view id) {
        return "iot:edge:serial:closed:" + std::string(id);
    }

    std::string encode() const {
        return userId + "\n" + connectionId + "\n" + ticket.nodeId + "\n" + ticket.nodeSession + "\n" + ticket.path;
    }

    static std::optional<BrowserBindingRecord> decode(std::string_view value) {
        const auto first = value.find('\n');
        const auto second = first == value.npos ? value.npos : value.find('\n', first + 1);
        if (second == value.npos) {
            return std::nullopt;
        }
        auto ticket = SerialTargetRecord::decode(value.substr(second + 1));
        if (!ticket || !ruvia::uuid::try_parse(value.substr(0, first)) ||
            !ruvia::uuid::try_parse(value.substr(first + 1, second - first - 1))) {
            return std::nullopt;
        }
        return BrowserBindingRecord{ std::string(value.substr(0, first)),
                                     std::string(value.substr(first + 1, second - first - 1)),
                                     std::move(*ticket) };
    }
};
} // namespace service::edge::serial_debug
