#include "service/features/edge/acquisition/acquisition.processor.h"

#include <algorithm>
#include <cmath>
#include <iterator>
#include <limits>
#include <memory>
#include <set>
#include <utility>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/db_installer.h>
#include <ruvia/model_json.h>

#include "service/common/types/uuid.h"
#include "service/features/configuration/configuration.protocol.h"
#include "service/features/derived/derived.processor.h"
#include "service/features/edge/acquisition/acquisition.entity.h"
#include "service/features/edge/acquisition/acquisition.protocol.h"
#include "service/features/edge/config_snapshot/config_snapshot.processor.h"
#include "service/features/edge/config_snapshot/config_snapshot.protocol.h"
#include "service/features/edge/session/session.processor.h"
#include "service/infra/redis/commands.h"

namespace service::edge::acquisition {
namespace {

RUVIA_MODEL(ExternalIoKind, RUVIA_REQUIRED_FIELD(kind, ruvia::model_string));

} // namespace

pb::TelemetryRecord TelemetryUploads::assemble(const std::vector<pb::TelemetryRecord>& parts) {
    if (parts.empty() || parts.size() > 256) {
        throw InvalidTelemetry("invalid telemetry upload part count");
    }
    auto result = parts.front();
    result.set_record_id(result.report_id());
    result.clear_values();
    result.clear_raw_payloads();
    result.clear_raw_requests();
    result.clear_raw_packet_ids();
    std::set<std::string> elements;
    std::size_t rawBytes = 0;
    for (std::size_t index = 0; index < parts.size(); ++index) {
        const auto& part = parts[index];
        if (part.part_index() != index || part.part_count() != parts.size() ||
            part.report_id() != result.report_id() || part.device_id() != result.device_id() ||
            part.endpoint_id() != result.endpoint_id() || part.protocol() != result.protocol() ||
            part.observed_at_ms() != result.observed_at_ms() ||
            part.function_code() != result.function_code() || part.function_name() != result.function_name() ||
            part.direction() != result.direction() || part.model_id() != result.model_id() ||
            part.configuration_sha256() != result.configuration_sha256()) {
            throw InvalidTelemetry("inconsistent telemetry upload parts");
        }
        for (const auto& value : part.values()) {
            if (!elements.insert(value.element_id()).second) {
                throw InvalidTelemetry("duplicate element in telemetry upload");
            }
            *result.add_values() = value;
        }
        for (const auto& raw : part.raw_payloads()) {
            rawBytes += raw.size();
            if (raw.empty() || raw.size() > 4112 || rawBytes > 147456 ||
                result.raw_payloads_size() >= 4095) {
                throw InvalidTelemetry("invalid telemetry original frame array");
            }
            result.add_raw_payloads(raw);
        }
        if ((parts.front().raw_requests_size() != 0) != (part.raw_requests_size() != 0) ||
            (part.raw_requests_size() != 0 &&
             (part.raw_requests_size() != part.raw_payloads_size() || part.values_size() != 0))) {
            throw InvalidTelemetry("inconsistent telemetry business exchange parts");
        }
        for (const auto& request : part.raw_requests()) {
            rawBytes += request.size();
            if (request.size() > 4096 || rawBytes > 147456) {
                throw InvalidTelemetry("invalid telemetry business request");
            }
            result.add_raw_requests(request);
        }
        if (part.raw_packet_ids_size() != 0 && part.raw_packet_ids_size() != part.raw_payloads_size()) {
            throw InvalidTelemetry("original packet ID count mismatch");
        }
        for (const auto& id : part.raw_packet_ids()) {
            if (id.size() != 16) {
                throw InvalidTelemetry("invalid original packet ID");
            }
            result.add_raw_packet_ids(id);
        }
    }
    if (result.raw_payloads().empty()) {
        throw InvalidTelemetry("telemetry upload has no original frames");
    }
    result.clear_report_id();
    result.clear_part_count();
    result.clear_part_index();
    return result;
}

ruvia::task<std::vector<pb::TelemetryRecord>> TelemetryUploads::store(const ruvia::redis_executor& redis, std::string_view key, const pb::TelemetryRecord& record) {
    auto metadata = record;
    metadata.clear_record_id();
    metadata.clear_values();
    metadata.clear_raw_payloads();
    metadata.clear_raw_requests();
    metadata.clear_raw_packet_ids();
    metadata.clear_part_index();
    const auto signature = metadata.SerializeAsString();
    const auto wire = record.SerializeAsString();
    const auto index = std::to_string(record.part_index());
    const auto count = std::to_string(record.part_count());
    const std::string_view keys[]{ key };
    const std::string_view args[]{ signature, index, count, wire };
    static const ruvia::redis_script script{ persistence::kStoreTelemetryPartScript };
    const auto reply = co_await redis.eval_script(script, keys, args);
    if (reply.is_integer()) {
        if (reply.integer() != 0) {
            throw InvalidTelemetry("telemetry part contradicts its stored upload");
        }
        co_return std::vector<pb::TelemetryRecord>{};
    }
    if (!reply.is_array()) {
        service::infra::redis::throwReplyError("store telemetry upload", reply);
    }
    std::vector<pb::TelemetryRecord> parts;
    parts.reserve(reply.array().size());
    for (const auto& item : reply.array()) {
        auto& part = parts.emplace_back();
        if (!item.is_string() || !part.ParseFromString(item.string()) || part.record_id().size() != 16 ||
            part.report_id() != record.report_id() || part.device_id() != record.device_id() ||
            part.part_count() != record.part_count() || part.part_index() != parts.size() - 1) {
            throw std::runtime_error("corrupt stored telemetry part");
        }
    }
    co_return parts;
}

std::string TelemetryUploads::key(std::string_view nodeId, const pb::TelemetryRecord& record) {
    if (record.report_id().size() != 16 || record.record_id().size() != 16 ||
        record.device_id().size() != 16 || record.part_count() == 0 ||
        record.part_count() > 256 || record.part_index() >= record.part_count() ||
        protocol::TelemetryValues::protocolName(record.protocol()).empty() ||
        record.ByteSizeLong() > 14000) {
        throw InvalidTelemetry("invalid telemetry upload part");
    }
    return persistence::telemetryUploadKey(nodeId, service::common::uuidText(record.device_id()), service::common::uuidText(record.report_id()));
}

ruvia::task<void> TelemetryUploads::finish(const ruvia::redis_executor& redis, std::string_view key, Outcome outcome) {
    const std::string_view keys[]{ key };
    const std::string_view args[]{ outcome == Outcome::Committed ? "done" : "discarded" };
    static const ruvia::redis_script script{ persistence::kFinishTelemetryUploadScript };
    const auto reply = co_await redis.eval_script(script, keys, args);
    if (!reply.is_integer() || reply.integer() != 1) {
        service::infra::redis::throwReplyError("finish telemetry upload", reply);
    }
}

SampleDecoder::SampleDecoder(NodeConfiguration configuration, std::string digest)
    : configuration_(std::move(configuration)), digest_(std::move(digest)) {}

SampleDecoder::ExternalIo SampleDecoder::compileExternalIo(const std::string& deviceId, const DeviceProfile& profile) const {
    const auto calculation = configuration_.calculations.find(deviceId);
    const std::size_t expectedSources = profile.protocol == "ExternalIO" ? 1 : 2;
    if (calculation == configuration_.calculations.end() || calculation->second.sources.size() != expectedSources) {
        throw std::runtime_error("external IO configuration is unavailable");
    }
    const auto config = ruvia::json_value::parse(calculation->second.sources.back());
    const auto policy = config ? config->get<service::configuration::StoragePolicyConfig>() : std::nullopt;
    if (!policy) {
        throw std::runtime_error("invalid external IO storage policy");
    }
    ExternalIo result;
    result.storagePolicy = policy->get<"storagePolicy">().view();
    result.storageIntervalSeconds = ConfigSnapshotCodec::storageIntervalSeconds(*config);
    for (const auto& item : configuration_.items) {
        if (item.has_external_io() && service::common::uuidText(item.external_io().device_id()) == deviceId) {
            const auto& point = item.external_io();
            result.points.emplace(point.point_id(), ExternalIoPoint{ point, point.unit() });
        }
    }
    // AI 在线上固定以 mA 传输，入库沿用方案配置的单位。
    (void)service::configuration::visitExternalIoPoints(*config, [&](std::string_view id, const ruvia::json_value& point) {
        const auto kind = point.get<ExternalIoKind>();
        const auto bound = result.points.find(id);
        if (bound != result.points.end() && kind && kind->get<"kind">().view() == "AI") {
            bound->second.unit = service::configuration::externalIoUnit(point, true);
        }
    });
    return result;
}

message::ReportPtr SampleDecoder::externalIoValues(const ExternalIo& io, const pb::TelemetryRecord& record) {
    if (record.values_size() > 15 || record.raw_requests_size() || record.raw_payloads_size() || record.derived_update() || record.model_id().size() != 16 || record.observed_at_ms() <= 0) {
        throw std::runtime_error("invalid external IO telemetry");
    }
    auto verified = record;
    std::set<std::string_view> seen;
    for (auto& point : *verified.mutable_values()) {
        const auto bound = io.points.find(point.element_id());
        if (bound == io.points.end() || bound->second.config.model_id() != record.model_id() || !seen.insert(point.element_id()).second || point.derived()) {
            throw std::runtime_error("external IO point is not bound to this device and node");
        }
        const auto& [config, unit] = bound->second;
        if (config.kind() == pb::EXTERNAL_IO_AI) {
            if ((unit != "uA" && unit != "mA") || config.unit() != "mA") {
                throw std::runtime_error("external IO current unit mismatch");
            }
            if (point.has_value()) {
                if (point.value().kind() != pb::VALUE_DOUBLE || point.value().value_case() != pb::ScalarValue::kDoubleValue || !std::isfinite(point.value().double_value())) {
                    throw std::runtime_error("external IO scalar type mismatch");
                }
                if (unit == "uA") {
                    const double scaled = point.value().double_value() * 1000.0;
                    const double rounded = std::round(scaled);
                    if (!std::isfinite(scaled) || std::abs(scaled - rounded) > 0.000001 ||
                        rounded <= static_cast<double>(std::numeric_limits<std::int64_t>::min()) ||
                        rounded >= static_cast<double>(std::numeric_limits<std::int64_t>::max())) {
                        throw std::runtime_error("external IO current cannot be represented in the configured unit");
                    }
                    auto* value = point.mutable_value();
                    value->set_kind(pb::VALUE_SIGNED);
                    value->set_signed_value(static_cast<std::int64_t>(rounded));
                }
            }
        } else if (point.has_value() && (point.value().kind() != pb::VALUE_BOOL || point.value().value_case() != pb::ScalarValue::kBoolValue)) {
            throw std::runtime_error("external IO scalar type mismatch");
        }
        point.set_unit(unit);
        point.set_name(config.name());
        point.set_hidden(config.hidden());
    }
    return protocol::TelemetryValues::telemetry(verified);
}

std::optional<message::ParsedDeviceMessage> SampleDecoder::decode(std::string_view nodeId, std::int64_t receivedAtMs, const pb::TelemetryRecord& record) {
    auto deviceId = service::common::uuidText(record.device_id());
    const auto found = configuration_.devices.find(deviceId);
    if (found == configuration_.devices.end()) {
        return std::nullopt;
    }
    if (!record.model_id().empty() && record.model_id().size() != 16) {
        throw InvalidTelemetry("invalid edge telemetry model reference");
    }
    const auto& profile = found->second;
    auto& compiled = devices_[deviceId];
    message::ParsedDeviceMessage parsed;
    parsed.acquisitionId = service::common::uuidText(record.record_id());
    parsed.deduplicate = true;
    parsed.configurationDigest = digest_;
    if (!record.model_id().empty()) {
        parsed.modelId = service::common::uuidText(record.model_id());
    }
    parsed.linkId = profile.linkId;
    parsed.deviceCode = profile.deviceCode;
    parsed.protocol = protocol::TelemetryValues::protocolName(record.protocol());
    if (parsed.protocol.empty()) {
        parsed.protocol = profile.protocol;
    }
    parsed.connectionId = nodeId;
    parsed.occurredAtMs = receivedAtMs;
    parsed.observedAtMs = record.observed_at_ms();
    parsed.storagePolicy = profile.storagePolicy;
    parsed.storageIntervalSeconds = profile.storageIntervalSeconds;
    parsed.onlineWindowMs = profile.onlineWindowMs;
    parsed.source = record.derived_update() ? "derived" : "edge";
    const bool externalIo = record.protocol() == pb::PROTOCOL_EXTERNAL_IO;
    // 配置读取和编译失败不能归为报文错误，否则会永久丢弃本可重传的记录。
    if (externalIo && !compiled.externalIo) {
        compiled.externalIo = compileExternalIo(deviceId, profile);
    } else if (!externalIo && record.raw_requests_size() != 0 && !compiled.definition) {
        compiled.definition = RawAcquisition::device(configuration_.items, record.device_id());
    }
    try {
        if (externalIo) {
            parsed.report = externalIoValues(*compiled.externalIo, record);
            parsed.storagePolicy = compiled.externalIo->storagePolicy;
            parsed.storageIntervalSeconds = compiled.externalIo->storageIntervalSeconds;
        } else if (record.raw_requests_size() != 0) {
            if (compiled.definition->linkId != profile.linkId ||
                (record.endpoint_id().size() == 16 && service::common::uuidText(record.endpoint_id()) != profile.linkId)) {
                throw std::runtime_error("edge acquisition endpoint mismatch");
            }
            auto decoded = RawAcquisition::decode(record, *compiled.definition);
            parsed.report = std::move(decoded.report);
            parsed.observedAtMs = decoded.observedAtMs;
        } else {
            parsed.report = protocol::TelemetryValues::telemetry(record);
        }
    } catch (const std::invalid_argument& error) {
        throw InvalidTelemetry(error.what());
    } catch (const std::runtime_error& error) {
        throw InvalidTelemetry(error.what());
    }
    // 原始采集的派生值由平台计算；旧固件已在节点上算好。
    if (externalIo || record.raw_requests_size() != 0) {
        if (!compiled.plan) {
            const auto calculation = configuration_.calculations.find(deviceId);
            compiled.plan = calculation == configuration_.calculations.end()
                ? message::CalculationPlan{}
                : service::derived::DerivedPointProcessor::project(deviceId, calculation->second.config, calculation->second.sourceViews(), digest_.empty() ? std::string_view{} : configuration_.content);
        }
        parsed.plan = *compiled.plan;
    }
    if (record.raw_packet_ids_size() != 0 && record.raw_packet_ids_size() != record.raw_payloads_size()) {
        throw InvalidTelemetry("original packet ID count mismatch");
    }
    // 原文按采集记录及帧顺序保存。节点提供的可选帧 ID 只需在线协议边界校验。
    for (const auto& id : record.raw_packet_ids()) {
        if (id.size() != 16) {
            throw InvalidTelemetry("invalid original packet ID");
        }
    }
    parsed.rawPayloads.reserve(record.raw_payloads().size() + static_cast<std::size_t>(record.raw_requests_size()));
    for (int index = 0; index < record.raw_payloads_size(); ++index) {
        if (record.raw_requests_size() && !record.raw_requests(index).empty()) {
            const auto& request = record.raw_requests(index);
            parsed.rawPayloads.push_back(std::make_shared<const message::PacketBytes>(request.begin(), request.end()));
        }
        const auto& response = record.raw_payloads(index);
        parsed.rawPayloads.push_back(std::make_shared<const message::PacketBytes>(response.begin(), response.end()));
    }
    parsed.deviceId = std::move(deviceId);
    return parsed;
}

const NodeAcquisition::References& NodeAcquisition::references() const {
    static const References empty;
    return current_ || rejected_ ? candidate().references : empty;
}

void NodeAcquisition::invalidate(std::span<const std::string_view> ids) {
    if ((!current_ && !rejected_) || ids.empty() || std::ranges::any_of(ids, [this](std::string_view id) {
            return references().contains(id);
        })) {
        invalidate();
    }
}

void NodeAcquisition::adopt(DecoderConfiguration update, std::uint64_t changes, ruvia::function_ref<bool(const References&)> index) {
    if (changes != changes_) {
        return;
    }
    auto& candidate = update.candidate;
    const bool rejected = update.rejected();
    if (rejected) {
        // 保留可修复拒绝原因的引用，同时不能丢失仍在使用的设备。
        const auto* effective = update.applied ? &*update.applied : current_ ? &configuration()
                                                                             : nullptr;
        if (effective) {
            candidate.references.insert(effective->references.begin(), effective->references.end());
        }
    }
    if (index && !index(candidate.references)) {
        invalidate();
        return;
    }
    if (rejected) {
        if (update.applied) {
            current_.emplace(std::move(*update.applied), std::string{});
        } else if (update.declined && current_ && configuration().content == candidate.content) {
            // 收到节点拒绝回执但没有任何可证实的旧版本，不能拿被拒的候选解码。
            current_.reset();
        }
        auto& failure = rejected_.emplace();
        failure.content = std::move(candidate.content);
        failure.rejection = std::move(candidate.rejection);
        failure.references = std::move(candidate.references);
    } else {
        rejected_.reset();
        current_.emplace(std::move(candidate), std::string{});
    }
    loaded_ = changes;
}

void NodeAcquisition::adopt(AcquisitionSnapshot snapshot) {
    // 节点积压按时间补传，只会用到最近几个版本。
    if (snapshots_.size() == kSnapshots) {
        snapshots_.pop_front();
    }
    snapshots_.emplace_back(std::move(snapshot.configuration), std::move(snapshot.digest));
}

SampleDecoder* NodeAcquisition::snapshot(std::string_view digest) {
    const auto found = std::ranges::find(snapshots_, digest, &SampleDecoder::digest);
    return found == snapshots_.end() ? nullptr : &*found;
}

std::optional<message::ParsedDeviceMessage> NodeAcquisition::decode(std::int64_t receivedAtMs, const pb::TelemetryRecord& record) {
    const auto digest = ruvia::encode_lower_hex(record.configuration_sha256());
    auto* decoder = digest.empty() ? (current_ ? &*current_ : nullptr) : snapshot(digest);
    if (!decoder) {
        throw std::runtime_error("edge acquisition snapshot is unavailable");
    }
    auto sample = decoder->decode(nodeId_, receivedAtMs, record);
    if (!digest.empty() && !sample) {
        throw InvalidTelemetry("snapshot does not own the reported device");
    }
    if (sample) {
        sample->sessionEpoch = sessionEpoch_;
        sample->historyOnly = !digest.empty() && (!current_ || decoder->configuration().content != configuration().content);
    }
    return sample;
}

ruvia::task<void> AcquisitionProcessor::refresh(ruvia::upgraded_context& context, NodeAcquisition& node) {
    if (!node.stale()) {
        co_return;
    }
    auto& directory = *context.worker_state<std::shared_ptr<SessionDirectory>>();
    do {
        auto read = directory.beginConfigurationRead();
        const auto changes = node.changes();
        auto update = co_await ConfigSnapshotPublisher::currentConfiguration(context, node.nodeId(), node.hasDecoder());
        const auto index = [&](const NodeAcquisition::References& references) {
            return read.index(node.nodeId(), node.sessionEpoch(), references);
        };
        node.adopt(std::move(update), changes, index);
    } while (node.stale());
}

ruvia::task<const DeviceProfile*> AcquisitionProcessor::device(ruvia::upgraded_context& context, NodeAcquisition& node, std::string_view deviceId) {
    co_await refresh(context, node);
    if (!node.hasDecoder()) {
        throw std::runtime_error("edge device configuration is unavailable");
    }
    const auto& devices = node.configuration().devices;
    const auto found = devices.find(deviceId);
    co_return found == devices.end() ? nullptr : &found->second;
}

ruvia::task<message::ParsedDeviceMessage> AcquisitionProcessor::decode(ruvia::upgraded_context& context, NodeAcquisition& node, std::int64_t receivedAtMs, const pb::TelemetryRecord& record) {
    if (record.record_id().size() != 16 || record.device_id().size() != 16 ||
        (!record.configuration_sha256().empty() && record.configuration_sha256().size() != 32)) {
        throw InvalidTelemetry("invalid edge telemetry identity");
    }
    if (const auto digest = ruvia::encode_lower_hex(record.configuration_sha256()); !digest.empty() && !node.snapshot(digest)) {
        if (auto snapshot = co_await ConfigSnapshotPublisher::loadSnapshotByDigest(ruvia::db(context), node.nodeId(), digest)) {
            node.adopt(std::move(*snapshot));
        }
    }
    co_await refresh(context, node);
    auto sample = node.decode(receivedAtMs, record);
    if (!sample) {
        throw std::runtime_error("edge telemetry device configuration is unavailable");
    }
    co_return std::move(*sample);
}

} // namespace service::edge::acquisition
