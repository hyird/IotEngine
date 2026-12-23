#include "service/features/edge/acquisition/acquisition.processor.h"

#include <algorithm>
#include <array>
#include <cmath>
#include <limits>
#include <set>
#include <span>
#include <stdexcept>
#include <tuple>
#include <unordered_map>
#include <utility>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/database/expression.h"
#include "service/common/live/live.message.h"
#include "service/common/messaging/envelope.h"
#include "service/common/messaging/stream.h"
#include "service/common/telemetry/parsed.message.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/configuration/configuration.processor.h"
#include "service/features/configuration/configuration.protocol.h"
#include "service/features/derived/derived.processor.h"
#include "service/features/derived/derived.protocol.h"
#include "service/features/edge/acquisition/acquisition.entity.h"
#include "service/features/edge/acquisition/acquisition.protocol.h"
#include "service/features/edge/acquisition/acquisition.types.h"
#include "service/features/edge/config_snapshot/config_snapshot.processor.h"
#include "service/features/edge/config_snapshot/config_snapshot.protocol.h"
#include "service/features/edge/metadata/metadata.processor.h"
#include "service/features/edge/metadata/metadata.protocol.h"
#include "service/features/edge/node_snapshot/node_snapshot.processor.h"
#include "service/features/ingest/journal.processor.h"
#include "service/features/live/live.processor.h"
#include "service/features/telemetry/telemetry.processor.h"
#include "service/infra/redis/commands.h"
#include "service/infra/worker/uuid_v7.h"

namespace service::edge::projection {
namespace {

RUVIA_MODEL(ExternalIoKind, RUVIA_REQUIRED_FIELD(kind, ruvia::model_string));

// Resolve a configuration by the digest carried on the record, never by arrival order.
// The immutable catalog shares the same bounded lifetime as the decoded snapshot.
class AcquisitionSnapshots final {
  public:
    static ruvia::task<void> project(ruvia::db_executor& database, pb::DeviceStatusReport& report, ProjectionState& state, const AcquisitionConfiguration& configured, const std::string& nodeId, std::int64_t receivedAtMs, const pb::TelemetryRecord& record, std::int64_t epoch, ProjectionBatch& batch) {
        const auto digest = ruvia::encode_lower_hex(record.configuration_sha256());
        auto key = nodeId + ':' + digest;
        auto& snapshots = state.acquisitionSnapshots;
        auto found = snapshots.find(key);
        if (found == snapshots.end()) {
            auto loaded = co_await ConfigSnapshotPublisher::loadSnapshotByDigest(database, nodeId, digest);
            if (!loaded) {
                throw std::runtime_error("edge acquisition snapshot is unavailable");
            }
            auto devices = ConfigSnapshotCodec::snapshotCatalog(*loaded);
            if (snapshots.size() >= 16) {
                snapshots.erase(snapshots.begin());
            }
            found = snapshots.emplace(std::move(key), RecordedSnapshot{ std::move(*loaded), std::move(devices) }).first;
        }
        const auto& recorded = found->second;
        const auto& snapshot = recorded.configuration;
        const bool current = snapshot.epoch >= 0 && snapshot.epoch == epoch && ConfigSnapshotCodec::snapshotMatches(snapshot, configured.items, configured.calculations);
        if (current && record.has_device_status() && record.device_status().device_id() == record.device_id()) {
            *report.add_devices() = record.device_status();
        }
        const auto before = batch.telemetry.size();
        TelemetryProjection::collectTelemetry(recorded.devices, nodeId, receivedAtMs, record, batch.telemetry, snapshot.items, snapshot.calculations);
        if (batch.telemetry.size() != before + 1) {
            throw std::runtime_error("snapshot does not own the reported device");
        }
        auto& parsed = batch.telemetry.back();
        parsed.historyOnly = !current;
        parsed.configurationDigest = snapshot.digest;
        parsed.configurationEpoch = snapshot.epoch;
        if (record.raw_requests_size() || record.protocol() == pb::PROTOCOL_EXTERNAL_IO) {
            const auto calculation = snapshot.calculations.find(parsed.deviceId);
            if (calculation != snapshot.calculations.end()) {
                auto value = calculation->second;
                value.snapshotDigest = snapshot.digest;
                batch.rawCalculations[parsed.messageId] = std::move(value);
            }
        }
    }
};

using Journal = persistence::AcquisitionSampleEntity;
using Head = persistence::AcquisitionCalculationEntity;
using Segment = persistence::AcquisitionSegmentEntity;
using Input = message::ParsedDeviceMessage;
using Derived = service::derived::DerivedPointProcessor;

constexpr std::size_t kSegmentSize = 256;

template <typename Entity>
ruvia::db_predicate journalScope(const Input& sample) {
    return Entity::template column<"node_id">() == std::string_view(sample.connectionId) &&
        Entity::template column<"digest">() == std::string_view(sample.configurationDigest) &&
        Entity::template column<"device_id">() == std::string_view(sample.deviceId);
}

template <typename Entity>
Entity journalRow(const Input& sample) {
    Entity row;
    row.template set<"node_id">(sample.connectionId);
    row.template set<"digest">(sample.configurationDigest);
    row.template set<"device_id">(sample.deviceId);
    row.template set<"record_id">(sample.messageId);
    row.template set<"observed_at_ms">(sample.observedAtMs);
    return row;
}

// Replay needs neither packet bytes nor the original upload's live state.
Input replayInput(const Input& sample) {
    return {
        .acquisitionId = sample.messageId,
        .configurationDigest = sample.configurationDigest,
        .configurationEpoch = sample.configurationEpoch,
        .messageId = sample.messageId,
        .linkId = sample.linkId,
        .deviceId = sample.deviceId,
        .modelId = sample.modelId,
        .protocol = sample.protocol,
        .connectionId = sample.connectionId,
        .occurredAtMs = sample.occurredAtMs,
        .observedAtMs = sample.observedAtMs,
        .storagePolicy = sample.storagePolicy,
        .valuesJson = sample.valuesJson
    };
}

Input decodeAcquisitionSample(const Journal& row, const Input& prototype) {
    const auto document = ruvia::parse_json<AcquisitionSampleDocument>(row.get<"payload">());
    if (!document) {
        throw std::runtime_error("invalid acquisition sample document");
    }
    Input input;
    input.messageId = input.acquisitionId = row.get<"record_id">();
    input.configurationDigest = prototype.configurationDigest;
    input.configurationEpoch = prototype.configurationEpoch;
    input.deviceId = prototype.deviceId;
    input.connectionId = prototype.connectionId;
    input.linkId = document->get<"linkId">().view();
    input.modelId = document->get<"modelId">().view();
    input.protocol = document->get<"protocol">().view();
    input.occurredAtMs = document->get<"occurredAtMs">();
    input.observedAtMs = row.get<"observed_at_ms">();
    input.valuesJson = document->get<"valuesJson">().view();
    input.storagePolicy = document->get<"storagePolicy">().view();
    return input;
}

void validateReplay(const Input& sample, const Input& previous) {
    // Delivery time can change on retry; the first journaled time remains authoritative.
    const auto protectedFields = [](const Input& input) {
        return std::tie(input.observedAtMs, input.linkId, input.modelId, input.protocol, input.valuesJson, input.storagePolicy);
    };
    if (protectedFields(sample) != protectedFields(previous)) {
        throw std::runtime_error("replayed acquisition sample changed its protected payload");
    }
}

struct JournalBatch {
    std::unordered_map<std::string_view, const Input*> byId;
    std::vector<Journal> rows;

    explicit JournalBatch(const std::vector<const Input*>& samples) {
        byId.reserve(samples.size());
        rows.reserve(samples.size());
        for (const auto* sample : samples) {
            const auto [found, unique] = byId.emplace(sample->messageId, sample);
            if (!unique) {
                validateReplay(*sample, *found->second);
                continue;
            }
            AcquisitionSampleDocument document;
            document.set<"linkId">(sample->linkId).set<"modelId">(sample->modelId).set<"protocol">(sample->protocol).set<"occurredAtMs">(sample->occurredAtMs).set<"valuesJson">(sample->valuesJson).set<"storagePolicy">(sample->storagePolicy);
            const auto payload = ruvia::to_json(document);
            rows.push_back(journalRow<Journal>(*sample));
            rows.back().set<"payload">(std::string_view(payload.data(), payload.size()));
        }
    }

    ruvia::task<std::vector<const Input*>> insert(ruvia::db_transaction& transaction) const {
        const auto journal = transaction.repository<Journal>();
        auto write = journal.insert_builder(rows);
        write.on_conflict({ .do_nothing_ = true }).returning({ Journal::column<"record_id">().select() });
        auto ids = co_await write.get_scalars<std::string>();
        std::vector<const Input*> inserted;
        inserted.reserve(ids.size());
        for (const auto& id : ids) {
            inserted.push_back(byId.at(id));
        }
        if (ids.size() != rows.size()) {
            std::ranges::sort(ids);
            std::vector<std::string_view> conflicts;
            conflicts.reserve(rows.size() - ids.size());
            for (const auto& [id, sample] : byId) {
                if (!std::ranges::binary_search(ids, id)) {
                    conflicts.push_back(id);
                }
            }
            const auto previous = co_await journal.find({ .where_ = journalScope<Journal>(*byId.begin()->second) && Journal::column<"record_id">().in(conflicts) });
            if (previous.size() != conflicts.size()) {
                throw std::runtime_error("acquisition sample was not persisted");
            }
            for (const auto& row : previous) {
                const auto& sample = *byId.at(row.get<"record_id">());
                validateReplay(sample, decodeAcquisitionSample(row, sample));
            }
        }
        std::ranges::sort(inserted, {}, [](const Input* input) {
            return std::tie(input->observedAtMs, input->messageId);
        });
        co_return inserted;
    }
};

struct ReplayPage {
    std::vector<Input> inputs;
    bool final{};
};

ruvia::task<ReplayPage> loadHistoricalPage(ruvia::db_transaction& transaction, const Input& prototype, const std::optional<Input>& previous) {
    auto query = transaction.repository<Journal>().query_builder();
    query.where(journalScope<Journal>(prototype));
    if (previous) {
        const ruvia::db_tuple timeline{ Journal::column<"observed_at_ms">().to_expr(), Journal::column<"record_id">().to_expr() };
        const ruvia::db_tuple cursor{ ruvia::db_expr::value(previous->observedAtMs), common::database::uuid(previous->messageId) };
        query.and_where(timeline > cursor);
    }
    query.order_by(Journal::column<"observed_at_ms">().asc()).add_order_by(Journal::column<"record_id">().asc()).limit(kSegmentSize + 1);
    const auto rows = co_await query.get_many();
    ReplayPage page;
    page.final = rows.size() <= kSegmentSize;
    page.inputs.reserve((std::min)(rows.size(), kSegmentSize));
    for (const auto& row : rows) {
        if (page.inputs.size() == kSegmentSize) {
            break;
        }
        page.inputs.push_back(decodeAcquisitionSample(row, prototype));
    }
    co_return page;
}

struct ReplayCursor {
    service::derived::State state;
    std::optional<Input> previous;
    std::size_t segmentSamples{};
    std::optional<std::int64_t> lowerBoundMs;

    template <typename Checkpoint>
    ruvia::task<void> restore(ruvia::db_transaction& transaction, const Input& sample, const Checkpoint& checkpoint) {
        const auto row = co_await transaction.repository<Journal>().find_first({ .where_ = journalScope<Journal>(sample) && Journal::column<"record_id">() == std::string_view(checkpoint.template get<"record_id">()) });
        if (!row || row->template get<"observed_at_ms">() != checkpoint.template get<"observed_at_ms">()) {
            throw std::runtime_error("historical calculation checkpoint lost its input");
        }
        previous = decodeAcquisitionSample(*row, sample);
        state = service::derived::StateCodec::decode(checkpoint.template get<"state">());
    }

    ruvia::task<bool> resume(ruvia::db_transaction& transaction, const Input& earliest) {
        const auto head = co_await transaction.repository<Head>().find_first({ .where_ = journalScope<Head>(earliest) });
        if (head && std::tie(earliest.observedAtMs, earliest.messageId) > std::tie(head->get<"observed_at_ms">(), head->get<"record_id">())) {
            co_await restore(transaction, earliest, *head);
            segmentSamples = static_cast<std::size_t>(head->get<"segment_samples">());
            co_return true;
        }

        auto segments = transaction.repository<Segment>();
        auto invalid = journalScope<Segment>(earliest);
        if (head) {
            // replayHistory clamps future observations to reception time. Any such
            // input in the affected suffix may have produced an earlier report.
            // Missing observations sort first but report at reception: in that case
            // no timestamp cut can safely separate the prefix.
            const auto observed = Journal::column<"observed_at_ms">();
            const auto received = ruvia::pg_expr::json_get_text(Journal::column<"payload">().to_expr(), "occurredAtMs").cast(ruvia::db_data_type::big_int);
            auto bound = transaction.repository<Journal>().query_builder();
            bound.select({ { "first_report", ruvia::db_expr::min(ruvia::db_expr::least({ observed.to_expr(), received })) } })
                .where(journalScope<Journal>(earliest) && ((observed >= earliest.observedAtMs) || (observed <= std::int64_t{ 0 })));
            const auto firstReport = (co_await bound.get_scalar<std::int64_t>()).value();
            if (firstReport > 0) {
                auto prior = segments.query_builder();
                prior.where(invalid && (Segment::column<"observed_at_ms">() < firstReport))
                    .order_by(Segment::column<"observed_at_ms">().desc())
                    .add_order_by(Segment::column<"record_id">().desc());
                if (const auto segment = co_await prior.get_first()) {
                    co_await restore(transaction, earliest, *segment);
                    lowerBoundMs = firstReport;
                    invalid = invalid && (Segment::column<"observed_at_ms">() >= firstReport);
                }
            }
        }
        (void)co_await segments.delete_by(invalid);
        co_return false;
    }

    ruvia::task<void> save(ruvia::db_transaction& transaction, bool finalPage) const {
        if (segmentSamples != 0 && !finalPage) {
            co_return;
        }
        const auto encoded = service::derived::StateCodec::encode(state);
        if (segmentSamples == 0) {
            auto segment = journalRow<Segment>(*previous);
            segment.set<"state">(encoded);
            (void)co_await transaction.repository<Segment>().insert(segment);
        }
        if (finalPage) {
            auto next = journalRow<Head>(*previous);
            next.set<"state">(encoded).set<"segment_samples">(static_cast<std::int32_t>(segmentSamples));
            const std::array<ruvia::borrowed_text, 3> conflictColumns{ Head::column<"node_id">().name(), Head::column<"digest">().name(), Head::column<"device_id">().name() };
            (void)co_await transaction.repository<Head>().upsert(next, { .conflict_target_ = conflictColumns });
        }
    }
};

ruvia::task<bool> replayJournal(ruvia::web_worker_context& context, ruvia::db_transaction& transaction, std::span<const Input* const> inserted, const service::derived::DeviceCalculation& prepared) {
    const auto& sample = *inserted.front();
    ReplayCursor cursor;
    const bool append = co_await cursor.resume(transaction, sample);
    bool replace = !append;
    bool changed = false;
    for (;;) {
        ReplayPage page;
        if (append) {
            const auto chunk = inserted.first((std::min)(kSegmentSize - cursor.segmentSamples, inserted.size()));
            page.inputs.reserve(chunk.size());
            for (const auto* input : chunk) {
                page.inputs.push_back(replayInput(*input));
            }
            inserted = inserted.subspan(chunk.size());
            page.final = inserted.empty();
        } else {
            page = co_await loadHistoricalPage(transaction, sample, cursor.previous);
        }
        auto outputs = Derived::replayHistory(prepared, page.inputs, &cursor.state, cursor.previous ? &*cursor.previous : nullptr);
        // A checkpoint can split a millisecond. Advance through the remaining
        // IDs and deadlines but keep the untouched prefix in both history tables.
        if (cursor.lowerBoundMs) {
            std::erase_if(outputs, [&](const Input& output) {
                return output.observedAtMs < *cursor.lowerBoundMs;
            });
        }
        if (replace || !outputs.empty()) {
            co_await service::telemetry::TelemetryProcessor::persistSnapshotDerived(context, transaction, sample.connectionId, sample.configurationDigest, sample.deviceId, outputs, replace, cursor.lowerBoundMs);
            changed = true;
            replace = false;
        }
        cursor.previous = std::move(page.inputs.back());
        cursor.segmentSamples = (cursor.segmentSamples + page.inputs.size()) % kSegmentSize;
        co_await cursor.save(transaction, page.final);
        if (page.final) {
            co_return changed;
        }
    }
}

// Journal inputs, sparse checkpoints, derived history and the head commit together.
ruvia::task<void> recomputeHistoricalDerived(ruvia::web_worker_context& context, const ProjectionBatch& batch) {
    using Key = std::tuple<std::string_view, std::string_view, std::string_view>;
    std::map<Key, std::vector<const Input*>> groups;
    for (const auto& sample : batch.telemetry) {
        if (!sample.configurationDigest.empty() && batch.rawCalculations.contains(sample.messageId)) {
            groups[{ sample.connectionId, sample.configurationDigest, sample.deviceId }].push_back(&sample);
        }
    }
    for (const auto& [key, samples] : groups) {
        const auto& sample = *samples.front();
        const auto& config = batch.rawCalculations.at(sample.messageId);
        const auto sourceViews = config.sourceViews();
        const auto prepared = Derived::prepare(sample.deviceId, config.config, sourceViews, sample.configurationDigest);
        if (!prepared) {
            continue;
        }
        const JournalBatch journal(samples);
        const bool changed = co_await ruvia::db(context).in_transaction([&context, &sample, &journal, &prepared](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(sample.deviceId, service::message::lock::kTelemetryDeviceSeed);
            const auto inserted = co_await journal.insert(transaction);
            if (inserted.empty()) {
                co_return false;
            }
            co_return co_await replayJournal(context, transaction, inserted, *prepared);
        });
        if (changed) {
            co_await service::live::publish(ruvia::redis(context), context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, service::message::live::topic::kDeviceHistory, std::vector<std::string>{ sample.deviceId });
        }
    }
}

ruvia::task<std::optional<std::int64_t>> appendDerivedExpiry(ruvia::web_worker_context& context, service::message::ParsedDeviceMessage& parsed, const service::configuration::DerivedConfiguration& config) {
    parsed.messageId = service::infra::nextUuidV7(context.worker_state<service::common::UuidV7State>());
    parsed.acquisitionId = parsed.causationId = parsed.messageId;
    parsed.source = "derived";
    parsed.rawPayloads.clear();
    parsed.rawPacketIds.clear();
    parsed.observedAtMs = parsed.occurredAtMs = service::message::utcNowMilliseconds();
    AcquisitionValues empty;
    empty.set<"values">(ruvia::model_map<ruvia::json_value>{});
    parsed.valuesJson = ruvia::to_json(empty);
    if (!config.snapshotDigest.empty()) {
        ProjectionBatch history;
        history.telemetry.push_back(parsed);
        history.rawCalculations.emplace(parsed.messageId, config);
        co_await recomputeHistoricalDerived(context, history);
    }
    const auto sourceViews = config.sourceViews();
    const auto prepared = service::derived::DerivedPointProcessor::prepare(parsed.deviceId, config.config, sourceViews, config.snapshotDigest);
    if (!prepared) {
        co_return std::nullopt;
    }
    const auto result = (co_await service::derived::DerivedPointProcessor::append(
                             ruvia::redis(context),
                             context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels,
                             *prepared,
                             parsed,
                             true
                         ))
                            .nextDeadline;
    co_return result;
}

} // namespace

pb::TelemetryRecord TelemetryUploads::assembleTelemetryParts(const std::vector<pb::TelemetryRecord>& parts) {
    if (parts.empty() || parts.size() > 256) {
        throw std::runtime_error("invalid telemetry upload part count");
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
            throw std::runtime_error("inconsistent telemetry upload parts");
        }
        for (const auto& value : part.values()) {
            if (!elements.insert(value.element_id()).second) {
                throw std::runtime_error("duplicate element in telemetry upload");
            }
            *result.add_values() = value;
        }
        for (const auto& raw : part.raw_payloads()) {
            rawBytes += raw.size();
            if (raw.empty() || raw.size() > 4112 || rawBytes > 147456 ||
                result.raw_payloads_size() >= 4095) {
                throw std::runtime_error("invalid telemetry original frame array");
            }
            result.add_raw_payloads(raw);
        }
        if ((parts.front().raw_requests_size() != 0) != (part.raw_requests_size() != 0) ||
            (part.raw_requests_size() != 0 &&
             (part.raw_requests_size() != part.raw_payloads_size() || part.values_size() != 0))) {
            throw std::runtime_error("inconsistent telemetry business exchange parts");
        }
        for (const auto& request : part.raw_requests()) {
            rawBytes += request.size();
            if (request.size() > 4096 || rawBytes > 147456) {
                throw std::runtime_error("invalid telemetry business request");
            }
            result.add_raw_requests(request);
        }
        if (part.raw_packet_ids_size() != 0 && part.raw_packet_ids_size() != part.raw_payloads_size()) {
            throw std::runtime_error("original packet ID count mismatch");
        }
        for (const auto& id : part.raw_packet_ids()) {
            if (id.size() != 16) {
                throw std::runtime_error("invalid original packet ID");
            }
            result.add_raw_packet_ids(id);
        }
    }
    if (result.raw_payloads().empty()) {
        throw std::runtime_error("telemetry upload has no original frames");
    }
    result.clear_report_id();
    result.clear_part_count();
    result.clear_part_index();
    return result;
}

ruvia::task<std::optional<pb::TelemetryRecord>> TelemetryUploads::storeTelemetryPart(
    const ruvia::redis_executor& redis,
    std::string_view nodeId,
    const pb::TelemetryRecord& record,
    std::vector<std::string>& completedUploads
) {
    if (record.report_id().size() != 16 || record.record_id().size() != 16 ||
        record.device_id().size() != 16 || record.part_count() == 0 ||
        record.part_count() > 256 || record.part_index() >= record.part_count() ||
        (record.protocol() != pb::PROTOCOL_SL651 && record.protocol() != pb::PROTOCOL_MODBUS &&
         record.protocol() != pb::PROTOCOL_S7 && record.protocol() != pb::PROTOCOL_MC &&
         record.protocol() != pb::PROTOCOL_FINS && record.protocol() != pb::PROTOCOL_DLT645 && record.protocol() != pb::PROTOCOL_EXTERNAL_IO) ||
        record.ByteSizeLong() > 14000) {
        throw std::runtime_error("invalid telemetry upload part");
    }
    auto key = persistence::telemetryUploadKey(nodeId, service::common::uuidText(record.device_id()), service::common::uuidText(record.report_id()));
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
    if (reply.kind() == ruvia::redis_value::kind_type::integer && reply.integer() == 0) {
        co_return std::nullopt;
    }
    if (reply.kind() != ruvia::redis_value::kind_type::array) {
        service::infra::redis::throwReplyError("store telemetry upload", reply);
    }
    std::vector<pb::TelemetryRecord> parts;
    parts.reserve(reply.array().size());
    for (const auto& item : reply.array()) {
        if (!item.is_string() || item.string().size() > 14000) {
            throw std::runtime_error("invalid stored telemetry part");
        }
        auto& part = parts.emplace_back();
        if (!part.ParseFromArray(item.string().data(), static_cast<int>(item.string().size()))) {
            throw std::runtime_error("corrupt stored telemetry part");
        }
    }
    auto complete = assembleTelemetryParts(parts);
    completedUploads.push_back(std::move(key));
    co_return complete;
}

ruvia::task<void> TelemetryUploads::finishTelemetryUploads(
    const ruvia::redis_executor& redis,
    const std::vector<std::string>& uploads
) {
    for (const auto& key : uploads) {
        const std::string_view keys[]{ key };
        static const ruvia::redis_script script{ persistence::kFinishTelemetryUploadScript };
        const auto reply = co_await redis.eval_script(script, keys);
        if (reply.kind() != ruvia::redis_value::kind_type::integer || reply.integer() != 1) {
            service::infra::redis::throwReplyError("finish telemetry upload", reply);
        }
    }
}

void TelemetryProjection::collectTelemetry(const metadata::NodeSnapshot& devices, std::string_view nodeId, std::int64_t receivedAtMs, const pb::TelemetryRecord& record, std::vector<service::message::ParsedDeviceMessage>& messages, const std::vector<pb::ConfigItem>& parsingItems, const std::map<std::string, service::configuration::DerivedConfiguration>& calculations) {
    if (record.record_id().size() != 16 || record.device_id().size() != 16) {
        return;
    }
    const auto deviceId = service::common::uuidText(record.device_id());
    const auto device = devices.find(deviceId);
    if (device == devices.end()) {
        return;
    }
    message::ParsedDeviceMessage parsed;
    if (record.model_id().size() == 16) {
        parsed.modelId = service::common::uuidText(record.model_id());
    } else if (!record.model_id().empty()) {
        throw std::runtime_error("invalid edge telemetry model reference");
    }
    parsed.messageId = service::common::uuidText(record.record_id());
    parsed.acquisitionId = parsed.messageId;
    parsed.causationId = parsed.messageId;
    parsed.linkId = device->second.linkId;
    parsed.deviceId = deviceId;
    parsed.deviceCode = device->second.deviceCode;
    parsed.protocol = protocol::TelemetryValues::protocolName(record.protocol());
    if (parsed.protocol.empty()) {
        parsed.protocol = device->second.protocol;
    }
    parsed.connectionId = std::string(nodeId);
    parsed.occurredAtMs = receivedAtMs;
    parsed.observedAtMs = record.observed_at_ms();
    parsed.storagePolicy = device->second.storagePolicy;
    parsed.storageIntervalSeconds = device->second.storageIntervalSeconds;
    parsed.onlineWindowMs = device->second.onlineWindowMs;
    parsed.source = record.derived_update() ? "derived" : "edge";
    if (record.protocol() == pb::PROTOCOL_EXTERNAL_IO) {
        if (record.values_size() > 15 || record.raw_requests_size() || record.raw_payloads_size() || record.derived_update() || record.model_id().size() != 16 || record.observed_at_ms() <= 0) {
            throw std::runtime_error("invalid external IO telemetry");
        }
        const auto calculation = calculations.find(deviceId);
        const std::size_t expectedSources = device->second.protocol == "ExternalIO" ? 1 : 2;
        if (calculation == calculations.end() || calculation->second.sources.size() != expectedSources) {
            throw std::runtime_error("external IO configuration is unavailable");
        }
        const auto parsedIoConfig = ruvia::json_value::parse(calculation->second.sources.back());
        if (!parsedIoConfig.has_value()) {
            throw std::runtime_error("invalid external IO configuration");
        }
        const auto& ioConfig = parsedIoConfig.value();
        const auto policy = ioConfig.get<service::configuration::StoragePolicyConfig>();
        if (!policy) {
            throw std::runtime_error("invalid external IO storage policy");
        }
        parsed.storagePolicy = policy->get<"storagePolicy">().view();
        parsed.storageIntervalSeconds = metadata::storageIntervalSeconds(ioConfig);
        std::map<std::string, std::string, std::less<>> units;
        const bool hasPoints = service::configuration::visitExternalIoPoints(ioConfig, [&](std::string_view id, const ruvia::json_value& point) {
            const auto kind = point.get<ExternalIoKind>();
            if (kind && kind->get<"kind">().view() == "AI") {
                units.emplace(id, service::configuration::externalIoUnit(point, true));
            }
        });
        if (!hasPoints) {
            throw std::runtime_error("external IO points are unavailable");
        }
        auto verified = record;
        std::set<std::string> seen;
        for (auto& point : *verified.mutable_values()) {
            const auto binding = std::find_if(parsingItems.begin(), parsingItems.end(), [&](const pb::ConfigItem& item) {
                return item.has_external_io() && item.external_io().device_id() == record.device_id() && item.external_io().model_id() == record.model_id() && item.external_io().point_id() == point.element_id();
            });
            if (binding == parsingItems.end() || !seen.insert(point.element_id()).second || point.derived()) {
                throw std::runtime_error("external IO point is not bound to this device and node");
            }
            const auto& config = binding->external_io();
            if (config.kind() == pb::EXTERNAL_IO_AI) {
                const auto desired = units.find(point.element_id());
                if (desired == units.end() || (desired->second != "uA" && desired->second != "mA") || config.unit() != "mA") {
                    throw std::runtime_error("external IO current unit mismatch");
                }
                if (point.has_value()) {
                    if (point.value().kind() != pb::VALUE_DOUBLE || point.value().value_case() != pb::ScalarValue::kDoubleValue || !std::isfinite(point.value().double_value())) {
                        throw std::runtime_error("external IO scalar type mismatch");
                    }
                    if (desired->second == "uA") {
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
                point.set_unit(desired->second);
            } else {
                if (point.has_value() && (point.value().kind() != pb::VALUE_BOOL || point.value().value_case() != pb::ScalarValue::kBoolValue)) {
                    throw std::runtime_error("external IO scalar type mismatch");
                }
                point.set_unit(config.unit());
            }
            point.set_name(config.name());
            point.set_hidden(config.hidden());
        }
        parsed.valuesJson = protocol::TelemetryValues::telemetryJson(verified);
    } else if (record.raw_requests_size() != 0) {
        const auto configured = acquisition::RawAcquisition::device(parsingItems, record.device_id());
        if (configured.linkId != device->second.linkId ||
            (record.endpoint_id().size() == 16 && service::common::uuidText(record.endpoint_id()) != configured.linkId)) {
            throw std::runtime_error("edge acquisition endpoint mismatch");
        }
        auto decoded = acquisition::RawAcquisition::decode(record, configured);
        parsed.valuesJson = std::move(decoded.valuesJson);
        parsed.observedAtMs = decoded.observedAtMs;
    } else {
        parsed.valuesJson = protocol::TelemetryValues::telemetryJson(record);
    }
    if (record.raw_packet_ids_size() != 0 &&
        record.raw_packet_ids_size() != record.raw_payloads_size()) {
        throw std::runtime_error("original packet ID count mismatch");
    }
    for (int index = 0; index < record.raw_payloads_size(); ++index) {
        std::string packetId;
        if (record.raw_packet_ids_size()) {
            const auto& id = record.raw_packet_ids(index);
            if (id.size() != 16) {
                throw std::runtime_error("invalid original packet ID");
            }
            packetId = std::string(nodeId) + ':' + service::common::uuidText(id);
        } else {
            packetId = std::string(nodeId) + ":legacy-history:" + parsed.messageId + ':' + std::to_string(index);
        }
        if (record.raw_requests_size() && !record.raw_requests(index).empty()) {
            const auto& request = record.raw_requests(index);
            parsed.rawPayloads.emplace_back(request.begin(), request.end());
            parsed.rawPacketIds.push_back(packetId + ":request");
        }
        const auto& response = record.raw_payloads(index);
        parsed.rawPayloads.emplace_back(response.begin(), response.end());
        parsed.rawPacketIds.push_back(std::move(packetId));
    }
    messages.push_back(std::move(parsed));
}

ruvia::task<void> TelemetryProjection::project(ruvia::web_worker_context& context, ProjectionState& state, const std::string& nodeId, std::int64_t receivedAtMs, pb::TelemetryBatch& records, ProjectionBatch& batch) {
    bool versioned = false;
    bool needsConfiguration = false;
    for (auto& record : *records.mutable_records()) {
        if (record.part_count() != 0 || record.part_index() != 0 || !record.report_id().empty()) {
            auto complete = co_await TelemetryUploads::storeTelemetryPart(ruvia::redis(context), nodeId, record, batch.completedUploads);
            if (!complete) {
                continue;
            }
            record = std::move(*complete);
        }
        versioned |= !record.configuration_sha256().empty();
        needsConfiguration |= record.raw_requests_size() != 0 || record.protocol() == pb::PROTOCOL_EXTERNAL_IO;
    }
    std::int64_t epoch = -1;
    auto database = ruvia::db(context);
    auto configuration = state.acquisitionConfigurations.find(nodeId);
    if (versioned || (needsConfiguration && configuration == state.acquisitionConfigurations.end())) {
        AcquisitionConfiguration current;
        if (versioned) {
            // Notifications can lag the commit. Capture the epoch and its current
            // configuration together, then release the lock before decoding records.
            co_await service::configuration::lockAcquisition(context, [&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
                epoch = co_await service::configuration::acquisitionEpoch(transaction, nodeId);
                current.items = co_await ConfigSnapshotPublisher::loadItems(transaction, nodeId, &current.calculations);
            });
        } else {
            current.items = co_await ConfigSnapshotPublisher::loadItems(database, nodeId, &current.calculations);
        }
        configuration = state.acquisitionConfigurations.insert_or_assign(nodeId, std::move(current)).first;
    }

    pb::DeviceStatusReport report;
    const AcquisitionConfiguration empty;
    const auto& configured = configuration == state.acquisitionConfigurations.end() ? empty : configuration->second;
    const auto node = state.catalog.find(nodeId);
    for (const auto& record : records.records()) {
        // Only incomplete parts retain their nonzero part count.
        if (record.part_count() != 0) {
            continue;
        }
        if (record.configuration_sha256().empty()) {
            if (node != state.catalog.end()) {
                collectTelemetry(node->second, nodeId, receivedAtMs, record, batch.telemetry, configured.items, configured.calculations);
            }
            if ((record.raw_requests_size() || record.protocol() == pb::PROTOCOL_EXTERNAL_IO) && record.device_id().size() == 16 && record.record_id().size() == 16) {
                const auto calculation = configured.calculations.find(service::common::uuidText(record.device_id()));
                if (calculation != configured.calculations.end()) {
                    batch.rawCalculations[service::common::uuidText(record.record_id())] = calculation->second;
                }
            }
            continue;
        }
        if (record.configuration_sha256().size() != 32 || record.device_id().size() != 16 || record.record_id().size() != 16) {
            throw std::runtime_error("invalid edge acquisition snapshot identity");
        }
        co_await AcquisitionSnapshots::project(database, report, state, configured, nodeId, receivedAtMs, record, epoch, batch);
    }
    if (report.devices_size() != 0 && epoch == co_await service::configuration::acquisitionEpoch(database, nodeId)) {
        co_await NodeSnapshotProjection::saveDeviceStatus(context, nodeId, report);
    }
}

ruvia::task<std::vector<DerivedDeadline>> TelemetryProjection::publishTelemetry(ruvia::web_worker_context& context, ProjectionBatch& projected) {
    std::vector<DerivedDeadline> deadlines;
    co_await recomputeHistoricalDerived(context, projected);
    co_await service::configuration::fenceAcquisition(context, projected.telemetry);
    std::vector<service::telemetry::JournalEntry> messages;
    messages.reserve(projected.telemetry.size());
    for (auto& parsed : projected.telemetry) {
        const auto calculation = projected.rawCalculations.find(parsed.messageId);
        if (!parsed.historyOnly && calculation != projected.rawCalculations.end()) {
            const auto sourceViews = calculation->second.sourceViews();
            const auto prepared = service::derived::DerivedPointProcessor::prepare(parsed.deviceId, calculation->second.config, sourceViews, calculation->second.snapshotDigest);
            std::optional<std::int64_t> next;
            bool published = false;
            if (prepared) {
                const auto result = co_await service::derived::DerivedPointProcessor::append(
                    ruvia::redis(context),
                    context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels,
                    *prepared,
                    parsed,
                    false,
                    true
                );
                next = result.nextDeadline;
                published = result.published;
            }
            deadlines.push_back({ parsed, calculation->second, next });
            if (published) {
                continue;
            }
        }
        messages.push_back({ &parsed, true });
    }
    co_await service::telemetry::publishJournal(ruvia::redis(context), context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, messages);
    co_await TelemetryUploads::finishTelemetryUploads(ruvia::redis(context), projected.completedUploads);
    co_return deadlines;
}

ruvia::task<std::optional<std::int64_t>> TelemetryProjection::expireDerived(ruvia::web_worker_context& context, service::message::ParsedDeviceMessage& parsed, const service::configuration::DerivedConfiguration& config) {
    if (config.snapshotDigest.empty()) {
        co_return co_await appendDerivedExpiry(context, parsed, config);
    }
    const bool current = co_await service::configuration::lockAcquisition(context, [&parsed, &config](ruvia::db_transaction& fence) -> ruvia::task<bool> {
        if (parsed.configurationEpoch < 0 || parsed.configurationEpoch != co_await service::configuration::acquisitionEpoch(fence, parsed.connectionId)) {
            co_return false;
        }
        const auto snapshot = co_await ConfigSnapshotPublisher::loadSnapshotByDigest(fence, parsed.connectionId, config.snapshotDigest);
        if (!snapshot) {
            throw std::runtime_error("edge acquisition snapshot is unavailable");
        }
        std::map<std::string, service::configuration::DerivedConfiguration> calculations;
        const auto items = co_await ConfigSnapshotPublisher::loadItems(fence, parsed.connectionId, &calculations);
        co_return ConfigSnapshotCodec::snapshotMatches(*snapshot, items, calculations);
    });
    if (!current) {
        co_return std::nullopt;
    }
    co_return co_await appendDerivedExpiry(context, parsed, config);
}

} // namespace service::edge::projection
