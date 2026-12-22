#include "service/features/collector/collector.processor.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <initializer_list>
#include <optional>
#include <span>
#include <stdexcept>
#include <utility>
#include <vector>

#include <ruvia/binary_text_encoding.h>

#include "service/common/configuration/configuration.message.h"
#include "service/common/messaging/envelope.h"
#include "service/common/messaging/stream.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/common/types/uuid.h"
#include "service/features/collector/collector.config.h"
#include "service/features/collector/snapshot/snapshot.protocol.h"
#include "service/infra/redis/commands.h"
#include "service/infra/worker/uuid_v7.h"

namespace service::collector::config {

namespace {

std::string prefix(std::string_view version) {
    return std::string(service::message::projection::kRuntimeVersionPrefix) + std::string(version);
}

std::string linkKey(std::string_view version, std::string_view linkId) {
    return prefix(version) + ":link:" + std::string(linkId);
}

std::string targetKey(std::string_view version, std::string_view linkId, std::string_view targetId) {
    return linkKey(version, linkId) + ":target:" + std::string(targetId);
}

std::string deviceKey(std::string_view version, std::string_view deviceId) {
    return prefix(version) + ":device:" + std::string(deviceId);
}

auto elementFieldNames(std::size_t ordinal) {
    const auto prefix = std::to_string(ordinal) + ":";
    std::array<std::string, ElementDefinition::kFieldNames.size()> names;
    for (std::size_t index = 0; index < names.size(); ++index) {
        names[index] = prefix;
        names[index].append(ElementDefinition::kFieldNames[index]);
    }
    return names;
}

// 每条写入都与快照的清理索引一起入队；发布活动版本前必须确认所有批次。
class SnapshotWriter final {
    using Field = std::pair<std::string_view, std::string_view>;

  public:
    SnapshotWriter(const ruvia::redis_executor& redis, std::string keys)
        : redis_(redis), keys_(std::move(keys)), pipeline_(redis.pipeline()) {}

    void hash(std::string_view key, std::initializer_list<Field> fields, std::span<const message::StreamField> extra = {}) {
        if (extra.empty()) {
            pipeline_->hset(key, std::span(fields.begin(), fields.size()));
        } else {
            std::vector<Field> values;
            values.reserve(fields.size() + extra.size());
            for (const auto& field : extra) {
                values.emplace_back(field.name, field.value);
            }
            values.insert(values.end(), fields.begin(), fields.end());
            pipeline_->hset(key, values);
        }
        remember(key);
    }

    void element(std::string_view key, std::size_t ordinal, const ElementDefinition& element) {
        const auto names = elementFieldNames(ordinal);
        const auto values = element.fieldValues();
        std::array<Field, ElementDefinition::kFieldNames.size()> fields;
        for (std::size_t index = 0; index < fields.size(); ++index) {
            fields[index] = { names[index], values[index] };
        }
        pipeline_->hset(key, fields);
        remember(key);
    }

    void add(std::string_view key, std::string_view id) {
        pipeline_->sadd(key, id);
        remember(key);
    }

    void push(std::string_view key, std::string_view id) {
        pipeline_->rpush(key, id);
        remember(key);
    }

    void points(std::string_view key, const std::vector<RealtimePointDefinition>& points) {
        constexpr std::size_t chunkSize = 256;
        for (std::size_t offset = 0; offset < points.size(); offset += chunkSize) {
            const auto count = std::min(chunkSize, points.size() - offset);
            if (count == 1) {
                push(key, message::realtime::encodePoint(points[offset]));
                continue;
            }
            // 类型化 RPUSH 只支持单值；保留多点一次入队的原子边界。
            std::vector<std::string> encoded;
            encoded.reserve(count);
            std::vector<std::string_view> args;
            args.reserve(count + 2);
            args.push_back("RPUSH");
            args.push_back(key);
            for (std::size_t index = offset; index < offset + count; ++index) {
                args.push_back(encoded.emplace_back(message::realtime::encodePoint(points[index])));
            }
            pipeline_->command(args);
            hasMultiPush_ = true;
            remember(key);
        }
    }

    [[nodiscard]] bool full() const noexcept { return pending_ >= 512; }

    ruvia::task<void> flush() {
        if (!pending_) {
            co_return;
        }
        if (hasMultiPush_) {
            const auto replies = co_await std::move(*pipeline_).exec();
            for (const auto& reply : replies) {
                if (!reply.is_integer()) {
                    infra::redis::throwReplyError("runtime projection pipeline", reply);
                }
            }
        } else {
            (void)co_await std::move(*pipeline_).exec_each<std::int64_t>();
        }
        pipeline_.emplace(redis_.pipeline());
        pending_ = 0;
        hasMultiPush_ = false;
    }

  private:
    void remember(std::string_view key) {
        pipeline_->sadd(keys_, key);
        pending_ += 2;
    }

    const ruvia::redis_executor& redis_;
    std::string keys_;
    std::optional<ruvia::redis_pipeline> pipeline_;
    std::size_t pending_ = 0;
    bool hasMultiPush_ = false;
};

std::vector<message::StreamField> hashFields(std::vector<ruvia::redis_key_value>&& entries) {
    std::vector<message::StreamField> fields;
    fields.reserve(entries.size());
    for (auto& entry : entries) {
        fields.push_back({ std::move(entry).take_key(), std::move(entry).take_value() });
    }
    return fields;
}

ruvia::task<void> eraseSnapshot(const ruvia::redis_executor& redis, std::string_view version) {
    auto keysSet = prefix(version) + ":keys";
    auto keys = co_await redis.smembers(keysSet);
    keys.push_back(std::move(keysSet));
    std::array<std::string_view, 128> batch;
    for (std::size_t offset = 0; offset < keys.size(); offset += batch.size()) {
        const auto count = std::min(batch.size(), keys.size() - offset);
        for (std::size_t index = 0; index < count; ++index) {
            batch[index] = keys[offset + index];
        }
        (void)co_await redis.unlink(std::span(batch).first(count));
    }
}

} // namespace

std::string metadataKey(std::string_view version) {
    return prefix(version) + ":metadata";
}

std::string elementKey(std::string_view version, std::string_view deviceId, std::string_view elementId) {
    return deviceKey(version, deviceId) + ":element:" + std::string(elementId);
}

ruvia::task<void> eraseExpiredSnapshots(const ruvia::redis_executor& redis, std::int64_t nowMilliseconds, std::string_view preserveVersion) {
    const auto cutoff = std::to_string(nowMilliseconds - kSnapshotGraceMilliseconds);
    const auto expired = co_await redis.command<std::vector<std::string>>(
        "ZRANGEBYSCORE",
        message::projection::kRuntimeVersionsKey,
        "-inf",
        cutoff
    );
    static const ruvia::redis_script retire(kRetireRuntimeScript);
    const std::string_view keys[]{ message::projection::kRuntimeActiveVersionKey, message::projection::kRuntimeVersionsKey };
    for (const auto& candidate : expired) {
        if (candidate == preserveVersion) {
            continue;
        }
        const std::string_view args[]{ candidate, cutoff };
        const auto result = co_await redis.eval_script(retire, keys, args);
        if (result.kind() != ruvia::redis_value::kind_type::integer) {
            service::infra::redis::throwReplyError("retire runtime generation", result);
        }
        if (!result.integer()) {
            continue;
        }
        co_await eraseSnapshot(redis, candidate);
        (void)co_await redis.zrem(message::projection::kRuntimeVersionsKey, candidate);
    }
}

// Service projection. The version pointer is switched only after every readable
// Hash/Set/List has been written, so readers never observe a partial snapshot.
ruvia::task<std::optional<std::string>> project(const ruvia::redis_executor& redis, const RuntimeSnapshot& snapshot, service::common::UuidV7State& uuidState, std::string_view expectedPublication) {
    const auto version = service::infra::nextUuidV7(uuidState);
    const auto activate = [&redis, &version, expectedPublication](std::string_view target) -> ruvia::task<bool> {
        static const ruvia::redis_script script(kActivateRuntimeScript);
        const std::string_view keys[]{ message::projection::kRuntimePublicationKey, message::projection::kRuntimeActiveVersionKey, message::projection::kRuntimeVersionsKey };
        const auto switchedAt = std::to_string(message::utcNowMilliseconds());
        const std::string_view args[]{ expectedPublication, version, target, switchedAt };
        const auto result = co_await redis.eval_script(script, keys, args);
        if (result.kind() != ruvia::redis_value::kind_type::integer) {
            service::infra::redis::throwReplyError("activate runtime generation", result);
        }
        co_return result.integer() == 1;
    };
    const auto snapshotSignature = signature(snapshot);
    if (auto active = co_await redis.get(message::projection::kRuntimeActiveVersionKey)) {
        if (co_await redis.hget(metadataKey(*active), "signature") == snapshotSignature) {
            if (co_await activate(*active)) {
                co_return active;
            }
            co_return std::nullopt;
        }
    }
    const auto createdAt = message::utcNowMilliseconds();
    const auto score = static_cast<double>(createdAt);
    (void)co_await redis.zadd(message::projection::kRuntimeVersionsKey, score, version);
    const auto snapshotPrefix = prefix(version);
    const auto linksKey = snapshotPrefix + ":links";
    const auto devicesKey = snapshotPrefix + ":devices";
    SnapshotWriter writer(redis, snapshotPrefix + ":keys");
    writer.hash(metadataKey(version), { { "version", version }, { "signature", snapshotSignature }, { "created_at_ms", std::to_string(createdAt) } });

    for (const auto& link : snapshot.links) {
        const auto key = linkKey(version, link.id);
        writer.add(linksKey, link.id);
        writer.hash(key, { { "id", link.id }, { "name", link.name }, { "mode", link.mode }, { "protocol", link.protocol }, { "ip", link.ip }, { "port", std::to_string(link.port) }, { "status", link.status }, { "debug_enabled", link.debugEnabled ? "1" : "0" } });
        const auto targetsKey = key + ":targets";
        for (const auto& target : link.targets) {
            writer.add(targetsKey, target.id);
            writer.hash(targetKey(version, link.id, target.id), { { "id", target.id }, { "name", target.name }, { "ip", target.ip }, { "port", std::to_string(target.port) }, { "status", target.status }, { "mqtt_config", target.mqttConfig } });
        }
        if (writer.full()) {
            co_await writer.flush();
        }
    }

    for (const auto& device : snapshot.devices) {
        const auto key = deviceKey(version, device.id);
        writer.push(devicesKey, device.id);
        writer.hash(
            key,
            { { "id", device.id },
              { "model_id", device.modelId },
              { "code", device.code },
              { "name", device.name },
              { "link_id", device.linkId },
              { "link_mode", device.linkMode },
              { "target_id", device.targetId },
              { "protocol", device.protocol },
              { "timezone", device.timezone },
              { "online_timeout", std::to_string(device.onlineTimeout) },
              { "heartbeat_mode", device.heartbeatMode },
              { "heartbeat_hex", ruvia::encode_upper_hex(std::as_bytes(std::span(device.heartbeatBytes))) },
              { "registration_mode", device.registrationMode },
              { "registration_hex", ruvia::encode_upper_hex(std::as_bytes(std::span(device.registrationBytes))) },
              { "modbus_mode", device.modbusMode },
              { "sl651_response_mode", device.sl651ResponseMode },
              { "debug_enabled", device.debugEnabled ? "1" : "0" },
              { "slave_id", std::to_string(device.slaveId) },
              { "modbus_merge_gap", std::to_string(device.modbusMergeGap) },
              { "modbus_max_quantity", std::to_string(device.modbusMaxQuantity) },
              { "s7_connection_mode", device.s7ConnectionMode },
              { "s7_connection_type", device.s7ConnectionType },
              { "s7_rack", std::to_string(device.s7Rack) },
              { "s7_slot", std::to_string(device.s7Slot) },
              { "s7_local_tsap", device.s7LocalTsap },
              { "s7_remote_tsap", device.s7RemoteTsap },
              { "s7_handshake_timeout_ms", std::to_string(device.s7HandshakeTimeoutMs) },
              { "s7_direct_probe_timeout_ms", std::to_string(device.s7DirectProbeTimeoutMs) },
              { "s7_probe_mode", device.s7ProbeMode },
              { "read_interval", std::to_string(device.readInterval) },
              { "calculation_config", device.calculationConfig },
              { "parameters", device.parameters },
              { "storage_policy", device.storagePolicy },
              { "storage_interval_seconds", std::to_string(device.storageIntervalSeconds) },
              { "command_fast_read_duration", std::to_string(device.commandFastReadDuration) },
              { "command_fast_read_interval", std::to_string(device.commandFastReadInterval) } },
            ConnectionConfig::fields(device)
        );
        if (writer.full()) {
            co_await writer.flush();
        }
        const auto elementsKey = key + ":elements";
        for (std::size_t ordinal = 0; ordinal < device.elements.size(); ++ordinal) {
            const auto& element = device.elements[ordinal];
            const auto& configKey = element.configKey.empty() ? element.id : element.configKey;
            writer.push(elementsKey, configKey);
            writer.element(elementKey(version, device.id, configKey), ordinal, element);
            if (writer.full()) {
                co_await writer.flush();
            }
        }
    }

    for (const auto& device : snapshot.realtimeDevices) {
        writer.hash(message::projection::realtimeDeviceKey(version, device.id), { { "id", device.id }, { "code", device.code }, { "name", device.name } });
        writer.points(message::projection::realtimeDevicePointsKey(version, device.id), device.points);
        if (writer.full()) {
            co_await writer.flush();
        }
    }
    co_await writer.flush();

    if (!co_await activate(version)) {
        co_await eraseSnapshot(redis, version);
        (void)co_await redis.zrem(message::projection::kRuntimeVersionsKey, version);
        co_return std::nullopt;
    }

    // A worker may have read the previous pointer just before this switch. Keep completed
    // snapshots for a bounded grace window so its multi-key load cannot be torn down midway.
    co_await eraseExpiredSnapshots(redis, createdAt, version);
    co_return version;
}

ruvia::task<std::string> activeVersion(const ruvia::redis_executor& redis) {
    auto version = co_await redis.get(message::projection::kRuntimeActiveVersionKey);
    if (!version) {
        throw std::runtime_error("runtime is not ready");
    }
    co_return std::move(*version);
}

ruvia::task<RuntimeSnapshot> load(const ruvia::redis_executor& redis, std::string version) {
    RuntimeSnapshot snapshot;
    using Ids = std::vector<std::string>;
    using Hash = std::vector<ruvia::redis_key_value>;
    const auto snapshotPrefix = prefix(version);
    auto [linkIds, deviceIds] = co_await redis.pipeline()
                                    .smembers(snapshotPrefix + ":links")
                                    .lrange(snapshotPrefix + ":devices", 0, -1)
                                    .exec_as<Ids, Ids>();
    if (linkIds.empty() && deviceIds.empty()) {
        co_return snapshot;
    }
    std::ranges::sort(linkIds);
    // 同一不可变版本下按回复类型组批，集合排序，列表保留协议顺序。
    auto hashes = redis.pipeline();
    auto children = redis.pipeline();
    for (const auto& id : linkIds) {
        const auto key = linkKey(version, id);
        hashes.hget_all(key);
        children.smembers(key + ":targets");
    }
    for (const auto& id : deviceIds) {
        const auto key = deviceKey(version, id);
        hashes.hget_all(key);
        children.lrange(key + ":elements", 0, -1);
    }
    auto records = co_await std::move(hashes).exec_each<Hash>();
    auto childIds = co_await std::move(children).exec_each<Ids>();
    auto targets = redis.pipeline();
    std::vector<std::size_t> targetLinks;
    snapshot.links.reserve(linkIds.size());
    for (std::size_t index = 0; index < linkIds.size(); ++index) {
        auto link = SnapshotCodec::link(hashFields(std::move(records[index])));
        auto& ids = childIds[index];
        std::ranges::sort(ids);
        link.targets.reserve(ids.size());
        for (const auto& id : ids) {
            targets.hget_all(targetKey(version, link.id, id));
            targetLinks.push_back(index);
        }
        snapshot.links.push_back(std::move(link));
    }
    if (!targetLinks.empty()) {
        auto targetReplies = co_await std::move(targets).exec_each<Hash>();
        for (std::size_t index = 0; index < targetLinks.size(); ++index) {
            snapshot.links[targetLinks[index]].targets.push_back(SnapshotCodec::target(hashFields(std::move(targetReplies[index]))));
        }
    }

    constexpr std::size_t elementBatchSize = 512;
    const auto fieldCount = ElementDefinition::kFieldNames.size();
    std::vector<message::StreamField> fields;
    fields.reserve(fieldCount);
    for (const auto name : ElementDefinition::kFieldNames) {
        fields.push_back({ std::string(name), {} });
    }
    snapshot.devices.reserve(deviceIds.size());
    std::size_t deviceIndex = 0;
    std::size_t ordinal = 0;
    while (deviceIndex < deviceIds.size()) {
        auto elements = redis.pipeline();
        std::array<std::size_t, elementBatchSize> owners;
        std::size_t count = 0;
        while (deviceIndex < deviceIds.size() && count < elementBatchSize) {
            const auto index = linkIds.size() + deviceIndex;
            const auto& ids = childIds[index];
            if (ordinal == 0) {
                auto& device = snapshot.devices.emplace_back(SnapshotCodec::device(hashFields(std::move(records[index]))));
                device.elements.reserve(ids.size());
            }
            for (; ordinal < ids.size() && count < elementBatchSize; ++ordinal) {
                const auto names = elementFieldNames(ordinal);
                std::array<std::string_view, fieldCount> views;
                std::ranges::copy(names, views.begin());
                elements.hmget(elementKey(version, deviceIds[deviceIndex], ids[ordinal]), views);
                owners[count++] = deviceIndex;
            }
            if (ordinal == ids.size()) {
                ++deviceIndex;
                ordinal = 0;
            }
        }
        if (count == 0) {
            break;
        }
        auto replies = co_await std::move(elements).exec_each<std::vector<std::optional<std::string>>>();
        for (std::size_t index = 0; index < count; ++index) {
            auto& values = replies[index];
            if (values.size() != fieldCount) {
                throw std::runtime_error("ordered element config failed");
            }
            for (std::size_t field = 0; field < fieldCount; ++field) {
                if (!values[field]) {
                    throw std::runtime_error("ordered element field failed");
                }
                fields[field].value = std::move(*values[field]);
            }
            snapshot.devices[owners[index]].elements.push_back(SnapshotCodec::element(fields));
        }
    }
    snapshot.buildIndexes();
    co_return snapshot;
}

} // namespace service::collector::config
