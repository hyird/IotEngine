#pragma once

#include <optional>
#include <string>
#include <string_view>

#include <ruvia/model_scalars.h>

namespace service::edge::terminal_state {

// Directed Pub/Sub only wakes browser waiters; frames and acknowledgements
// remain in the session's Redis state.

// KEYS: node session, owner, browser binding, closed marker, input queue.
// ARGV: node session, encoded binding, open envelope.
inline constexpr std::string_view kOpenTerminalScript = R"lua(
if redis.call('GET',KEYS[1]) ~= ARGV[1] or redis.call('EXISTS',KEYS[4]) == 1 or redis.call('EXISTS',KEYS[2]) == 1 then return 0 end
if redis.call('LLEN',KEYS[5]) >= 4096 then return 0 end
redis.call('SET',KEYS[2],ARGV[1],'EX',120)
redis.call('SET',KEYS[3],ARGV[2],'EX',120)
redis.call('RPUSH',KEYS[5],ARGV[3])
redis.call('EXPIRE',KEYS[5],120)
return 1
)lua";

// KEYS: node session, owner, browser binding, closed marker, node input queue,
// input sequence, input ACK, output ACK, output sequence, ready marker, output.
// ARGV: node session, encoded binding, envelope, kind, sequence, acknowledged frame.
inline constexpr std::string_view kEnqueueBrowserInputScript = R"lua(
if redis.call('GET',KEYS[1]) ~= ARGV[1] then return -1 end
if redis.call('GET',KEYS[2]) ~= ARGV[1] or redis.call('GET',KEYS[3]) ~= ARGV[2] then return 0 end
if redis.call('EXISTS',KEYS[4]) == 1 then return 0 end
if redis.call('LLEN',KEYS[5]) >= 4096 then return 0 end
local sequence=tonumber(ARGV[5])
if ARGV[4] == 'input' then
 if redis.call('EXISTS',KEYS[10]) == 0 or sequence <= 0 then return 0 end
 local previous=tonumber(redis.call('GET',KEYS[6]) or '0')
 if sequence ~= previous + 1 or tonumber(redis.call('GET',KEYS[7]) or '0') ~= previous then return 0 end
 redis.call('SET',KEYS[6],ARGV[5],'EX',120)
elseif ARGV[4] == 'ack' then
 local previous=tonumber(redis.call('GET',KEYS[8]) or '0')
 if sequence <= previous then return 1 end
 if sequence ~= previous + 1 or sequence > tonumber(redis.call('GET',KEYS[9]) or '0') then return 0 end
 if ARGV[6] == '' or redis.call('LREM',KEYS[11],1,ARGV[6]) ~= 1 then return 0 end
 redis.call('SET',KEYS[8],ARGV[5],'EX',120)
end
redis.call('RPUSH',KEYS[5],ARGV[3])
redis.call('EXPIRE',KEYS[5],120)
return 1
)lua";

// ARGV: lifetime in seconds of every key.
inline constexpr std::string_view kExpireKeysScript = R"lua(
for _,key in ipairs(KEYS) do redis.call('EXPIRE',key,ARGV[1]) end
return 1
)lua";

// KEYS: node lease, owner, browser, closed, input queue, output, input ACK,
// output sequence, ready, input sequence, output ACK, remote closed.
// ARGV: original lease, encoded browser binding, epoch-bound close.
inline constexpr std::string_view kCloseTerminalScript = R"lua(
local binding=redis.call('GET',KEYS[3])
if binding and binding ~= ARGV[2] then return -2 end
redis.call('SET',KEYS[4],'1','EX',600)
local queued=0
local owner=redis.call('GET',KEYS[2])
if not owner or owner == ARGV[1] then
 if owner and redis.call('GET',KEYS[1]) == ARGV[1] and redis.call('EXISTS',KEYS[12]) == 0 then
  if redis.call('LLEN',KEYS[5]) >= 4096 then
   redis.call('EXPIRE',KEYS[2],120)
   redis.call('EXPIRE',KEYS[3],120)
   return -1
  end
  redis.call('RPUSH',KEYS[5],ARGV[3])
  redis.call('EXPIRE',KEYS[5],120)
  queued=1
 end
 redis.call('DEL',KEYS[2],KEYS[6],KEYS[7],KEYS[8])
end
redis.call('DEL',KEYS[3],KEYS[9],KEYS[10],KEYS[11],KEYS[12])
return queued
)lua";

// Close only this terminal. Retain its final browser frame for the output pump.
// KEYS: owner, output, input ACK, output sequence, current node session, input queue.
// ARGV: node session, close frame, event topic, ACK topic, close envelope.
inline constexpr std::string_view kFailScript = R"lua(
if redis.call('GET', KEYS[1]) ~= ARGV[1] or redis.call('GET', KEYS[5]) ~= ARGV[1] then return 0 end
if redis.call('LLEN',KEYS[6]) >= 4096 then return -1 end
redis.call('RPUSH',KEYS[6],ARGV[5])
redis.call('EXPIRE',KEYS[6],120)
redis.call('DEL', KEYS[1], KEYS[2], KEYS[3], KEYS[4])
redis.call('RPUSH', KEYS[2], ARGV[2])
redis.call('EXPIRE', KEYS[2], 120)
redis.call('PUBLISH', ARGV[3], '')
redis.call('PUBLISH', ARGV[4], '')
return 1
)lua";

// KEYS: node session, terminal owner, output queue, input ACK, output sequence.
// Sequence state must live as long as the idle terminal, not just its last I/O.
// Check both owners atomically so an old browser cannot extend a replaced session.
inline constexpr std::string_view kRefreshScript = R"lua(
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return -1 end
if redis.call('GET', KEYS[2]) ~= ARGV[1] then return 0 end
for i = 2, 5 do
    redis.call('EXPIRE', KEYS[i], ARGV[2])
end
return 1
)lua";

// Ready, close and legacy data frames.
// KEYS: owner, output, ready marker, remote-closed marker, current node session.
// ARGV: node session, frame, lifetime, kind (ready|close|data), event topic, ACK topic.
inline constexpr std::string_view kSaveTerminalFrameScript = R"lua(
if redis.call('GET', KEYS[1]) ~= ARGV[1] or redis.call('GET', KEYS[5]) ~= ARGV[1] then return 0 end
if redis.call('LLEN',KEYS[2]) >= 64 then return -1 end
redis.call('RPUSH', KEYS[2], ARGV[2])
redis.call('EXPIRE', KEYS[1], ARGV[3])
redis.call('EXPIRE', KEYS[2], ARGV[3])
if ARGV[4] == 'ready' then redis.call('SET',KEYS[3],'1','EX',ARGV[3]) end
if ARGV[4] == 'close' then
 redis.call('SET',KEYS[4],'1','EX',ARGV[3])
 redis.call('PUBLISH', ARGV[6], '')
end
redis.call('PUBLISH', ARGV[5], '')
return 1
)lua";

// Sequenced output (protocol 5+). Returns 2 for a duplicate, -1 for a gap or a
// full backlog. KEYS: owner, output, output sequence, current node session.
// ARGV: node session, frame, sequence, lifetime, event topic.
inline constexpr std::string_view kSaveTerminalDataScript = R"lua(
if redis.call('GET', KEYS[1]) ~= ARGV[1] or redis.call('GET', KEYS[4]) ~= ARGV[1] then return 0 end
local previous = tonumber(redis.call('GET', KEYS[3]) or '0')
local sequence = tonumber(ARGV[3])
if sequence == previous then return 2 end
if sequence ~= previous + 1 then return -1 end
if redis.call('LLEN',KEYS[2]) >= 64 then return -1 end
redis.call('RPUSH', KEYS[2], ARGV[2])
redis.call('SET', KEYS[3], ARGV[3], 'EX', ARGV[4])
redis.call('EXPIRE', KEYS[1], ARGV[4])
redis.call('EXPIRE', KEYS[2], ARGV[4])
redis.call('PUBLISH', ARGV[5], '')
return 1
)lua";

// Input acknowledgement (protocol 5+). KEYS: owner, input ACK, current node session.
// ARGV: node session, sequence, lifetime, ACK topic.
inline constexpr std::string_view kSaveTerminalAckScript = R"lua(
if redis.call('GET', KEYS[1]) ~= ARGV[1] or redis.call('GET', KEYS[3]) ~= ARGV[1] then return 0 end
local previous = tonumber(redis.call('GET', KEYS[2]) or '0')
local sequence = tonumber(ARGV[2])
if sequence == previous then return 1 end
if sequence ~= previous + 1 then return -1 end
redis.call('SET', KEYS[2], ARGV[2], 'EX', ARGV[3])
redis.call('EXPIRE', KEYS[1], ARGV[3])
redis.call('PUBLISH', ARGV[4], '')
return 1
)lua";

// 所有者保存完整节点会话标识，必须逐字比较，不能只比较 epoch。
// 关联的确认和序号键由 service 与所有者原子更新；队列仍属于消息契约。
struct TerminalSessionRecord final {
    static std::string terminalSessionKey(std::string_view nodeId, std::string_view terminalId) {
        return "iot:edge:terminal:session:" + std::string(nodeId) + ":" +
            std::string(terminalId);
    }

    static std::string terminalInputAckKey(std::string_view nodeId, std::string_view terminalId) {
        return "iot:edge:terminal:in-ack:" + std::string(nodeId) + ":" +
            std::string(terminalId);
    }

    static std::string terminalOutputSequenceKey(std::string_view nodeId, std::string_view terminalId) {
        return "iot:edge:terminal:out-seq:" + std::string(nodeId) + ":" +
            std::string(terminalId);
    }
};

// Connection ownership spans several String keys and atomic Lua updates;
// a Redis Hash ORM entity cannot express the conditional queue/lease mutation.
struct TerminalBrowserRecord final {
    std::string userId;
    std::string connectionId;
    std::string nodeId;
    std::string nodeSession;

    static std::string key(std::string_view id) { return "iot:edge:terminal:browser:" + std::string(id); }

    static std::string closedKey(std::string_view id) { return "iot:edge:terminal:closed:" + std::string(id); }

    static std::string readyKey(std::string_view id) { return "iot:edge:terminal:ready:" + std::string(id); }

    static std::string remoteClosedKey(std::string_view id) { return "iot:edge:terminal:remote-closed:" + std::string(id); }

    static std::string inputSequenceKey(std::string_view id) { return "iot:edge:terminal:in-seq:" + std::string(id); }

    static std::string outputAckKey(std::string_view id) { return "iot:edge:terminal:out-ack:" + std::string(id); }

    std::string encode() const { return userId + "\n" + connectionId + "\n" + nodeId + "\n" + nodeSession; }

    static std::optional<TerminalBrowserRecord> decode(std::string_view value) {
        TerminalBrowserRecord record;
        for (auto* field : { &record.userId, &record.connectionId, &record.nodeId }) {
            const auto separator = value.find('\n');
            if (separator == value.npos || !ruvia::uuid::try_parse(value.substr(0, separator))) {
                return std::nullopt;
            }
            *field = value.substr(0, separator);
            value.remove_prefix(separator + 1);
        }
        if (value.empty() || value.find('\n') != value.npos) {
            return std::nullopt;
        }
        record.nodeSession = value;
        return record;
    }
};

} // namespace service::edge::terminal_state
