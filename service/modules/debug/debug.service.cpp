#include "service/modules/debug/debug.service.h"

#include <array>
#include <chrono>
#include <cstddef>
#include <string_view>
#include <utility>

#include <ruvia/model_json.h>

#include "service/common/live/change.port.h"
#include "service/common/packet_log/packet_log.message.h"
#include "service/infra/redis/commands.h"
#include "service/modules/debug/debug.entity.h"

namespace service::debug {

void DebugWrite::publish(middleware::RequestContext& c, std::string_view topic, std::string_view id, bool enabled) const {
    if (changed) {
        if (snapshot.empty()) {
            common::configurationChanged(c);
        }
        common::changed(c, topic, id);
    }
    // 关闭和续期开启都会由触发器直接结清上一条 debug.expire。
    const bool wasEnabled = changed ? !enabled : enabled;
    if (wasEnabled) {
        common::outboxPublished(c);
    }
    if (enabled || !snapshot.empty()) {
        common::outboxReady(c);
    }
}

ruvia::task<void> setLease(ruvia::redis_executor redis, std::string key, bool enabled) {
    if (enabled) {
        ruvia::redis_set_options options;
        options.expiration_ = ruvia::redis_set_expiration::expires_after(message::packet_log::kIdle);
        (void)co_await redis.set(key, "1", options);
    } else {
        (void)co_await redis.del(key);
    }
}

ruvia::task<void> extendLease(ruvia::redis_executor redis, std::string key) {
    // A delayed packet read or heartbeat must not revive a closed session.
    (void)co_await redis.expire(key, std::chrono::seconds(message::packet_log::kIdle));
}

ruvia::task<ruvia::model_boxed_array<DebugAcquisitionDto>> packets(ruvia::redis_executor redisExec, std::string indexKey) {
    static const ruvia::redis_script readPackets{ entities::kReadDebugPacketsScript };
    const std::array<std::string_view, 1> keys{ indexKey };
    const std::array<std::string_view, 2> args{
        message::packet_log::kAcquisitionPrefix,
        message::packet_log::kPacketPrefix
    };
    auto reply = co_await redisExec.eval_script(readPackets, keys, args);
    if (reply.kind() != ruvia::redis_value::kind_type::array) {
        service::infra::redis::throwReplyError("read debug packets", reply);
    }

    ruvia::model_boxed_array<DebugAcquisitionDto> result{};
    for (const auto& row : reply.array()) {
        if (row.kind() != ruvia::redis_value::kind_type::array || row.array().size() != 3) {
            continue;
        }
        auto& acquisition = result.emplace_back();
        acquisition.set<"id">(row.array()[0].string());
        const auto metadata = row.array()[1].array();
        for (std::size_t index = 0; index + 1 < metadata.size(); index += 2) {
            const auto field = metadata[index].string();
            const auto value = metadata[index + 1].string();
            if (field == "started_at_ms") {
                acquisition.set<"startedAtMs">(value);
            }
            if (field == "finished_at_ms") {
                acquisition.set<"finishedAtMs">(value);
            }
            if (field == "last_packet_at_ms") {
                acquisition.set<"lastPacketAtMs">(value);
            }
            if (field == "state") {
                acquisition.set<"state">(value);
            }
            if (field == "device_id") {
                acquisition.set<"deviceId">(value);
            }
        }
        ruvia::model_boxed_array<DebugPacketDto> packets{};
        for (const auto& packetRow : row.array()[2].array()) {
            const auto fields = packetRow.array()[1].array();
            std::string eventId(packetRow.array()[0].string());
            auto& packet = packets.emplace_back();
            packet.set<"id">(eventId);
            std::string_view report;
            ruvia::model_map<ruvia::json_value> points;
            for (std::size_t index = 0; index + 1 < fields.size(); index += 2) {
                const auto name = fields[index].string();
                const auto value = fields[index + 1].string();
                if (name == "acquisition_id") {
                    packet.set<"acquisitionId">(value);
                } else if (name == "device_id") {
                    packet.set<"deviceId">(value);
                } else if (name == "direction") {
                    packet.set<"direction">(value);
                } else if (name == "source") {
                    packet.set<"source">(value);
                } else if (name == "address") {
                    packet.set<"address">(value);
                } else if (name == "edge_node_id") {
                    packet.set<"edgeNodeId">(value);
                } else if (name == "edge_node_name") {
                    packet.set<"edgeNodeName">(value);
                } else if (name == "payload_hex") {
                    packet.set<"payloadHex">(value);
                } else if (name == "time_ms") {
                    packet.set<"timeMs">(value);
                } else if (name == "transport_status") {
                    packet.set<"transportStatus">(value);
                } else if (name == "response_status") {
                    packet.set<"responseStatus">(value);
                } else if (name == "parse_status") {
                    packet.set<"parseStatus">(value);
                } else if (name == "revision") {
                    packet.set<"revision">(value);
                } else if (name == "reply_to_packet_id") {
                    packet.set<"replyToPacketId">(value);
                } else if (name == "reason") {
                    packet.set<"reason">(value);
                } else if (name == "parsed_json") {
                    report = value;
                } else if (name.starts_with(message::packet_log::kParsedValuePrefix)) {
                    points.insert_or_assign(name.substr(message::packet_log::kParsedValuePrefix.size()), ruvia::json_value::parse(value).value());
                }
            }
            if (!report.empty()) {
                auto document = ruvia::parse_json<ruvia::model_map<ruvia::json_value>>(report).value();
                document.insert_or_assign("values", ruvia::json_value::parse(ruvia::to_json(points)).value());
                packet.set<"parsedJson">(ruvia::to_json(document));
            }
        }
        acquisition.set<"packets">(std::move(packets));
    }
    co_return result;
}

} // namespace service::debug
