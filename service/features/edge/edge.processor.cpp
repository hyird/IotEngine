#include "service/features/edge/edge.processor.h"

#include <algorithm>
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl_lite.h>
#include <limits>
#include <tuple>

#include "service/common/edge/edge.message.h"
#include "service/common/edge/edge.port.h"
#include "service/common/uuid.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/utils/base64.h"
#include "service/utils/log.h"

namespace service::edge {

void SessionDispatcher::activate(std::size_t index) {
    if (running_) {
        throw std::runtime_error("edge dispatcher is already running");
    }
    workerIndex_ = index;
    failed_ = false;
    running_ = true;
}

void SessionDispatcher::clear() noexcept {
    running_ = false;
    sessions_.clear();
}

std::size_t SessionDispatcher::workerIndex() const {
    if (!workerIndex_) {
        throw std::runtime_error("edge dispatcher is not ready");
    }
    return *workerIndex_;
}

void SessionDispatcher::registerSession(std::string nodeId, std::uint64_t epoch, SessionWake wake, SessionFailure failure) {
    if (!running_ || failed_ || !wake) {
        throw std::runtime_error("edge dispatcher is not ready");
    }
    sessions_.insert_or_assign(std::move(nodeId), SessionTarget{ epoch, std::move(wake), std::move(failure) });
}

void SessionDispatcher::unregisterSession(std::string_view nodeId, std::uint64_t epoch) noexcept {
    const auto current = sessions_.find(nodeId);
    if (current != sessions_.end() && current->second.epoch == epoch) {
        sessions_.erase(current);
    }
}

bool SessionDispatcher::failed() const noexcept {
    return failed_;
}

void SessionDispatcher::failSessions(std::string_view reason) noexcept {
    failed_ = true;
    for (auto& [nodeId, target] : sessions_) {
        (void)nodeId;
        try {
            if (target.failure) {
                target.failure(reason);
            }
        } catch (const std::exception& error) {
            LOG_WARN << "edge session failure notification failed: " << error.what();
        } catch (...) {
            LOG_WARN << "edge session failure notification failed: unknown error";
        }
    }
}

bool SessionDispatcher::deliver(std::string_view nodeId) {
    const auto current = sessions_.find(nodeId);
    if (current == sessions_.end()) {
        return true;
    }
    try {
        current->second.wake();
        return true;
    } catch (const std::exception& error) {
        LOG_WARN << "edge dispatch worker " << workerIndex() << " wake failed: " << error.what();
    } catch (...) {
        LOG_WARN << "edge dispatch worker " << workerIndex() << " wake failed: unknown error";
    }
    return false;
}

ruvia::db_expr config::detail::textDefault(ruvia::db_expr value, std::string_view fallback) {
    return ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(std::move(value), ruvia::db_expr::value(std::string_view{})), (ruvia::db_expr::value(fallback)).cast(ruvia::db_data_type::text) });
}

ruvia::db_expr config::detail::booleanText(ruvia::db_expr value) {
    const auto lower = ruvia::db_expr::call(
        "lower",
        { ruvia::db_expr::coalesce({ std::move(value), (ruvia::db_expr::value(std::string_view{})).cast(ruvia::db_data_type::text) }) }
    );
    return ruvia::db_expr::case_when(
        { { lower == ruvia::db_expr::value("true").cast(ruvia::db_data_type::text),
            (ruvia::db_expr::value(true)).cast(ruvia::db_data_type::boolean) },
          { lower == ruvia::db_expr::value("t").cast(ruvia::db_data_type::text),
            (ruvia::db_expr::value(true)).cast(ruvia::db_data_type::boolean) },
          { lower == ruvia::db_expr::value("1").cast(ruvia::db_data_type::text),
            (ruvia::db_expr::value(true)).cast(ruvia::db_data_type::boolean) } },
        (ruvia::db_expr::value(false)).cast(ruvia::db_data_type::boolean)
    );
}

ruvia::db_expr config::detail::configVersion(const ruvia::db_expr& status, std::string_view key) {
    const auto text = ruvia::pg_expr::json_path_text(status, { "config", key });
    const auto valid = ruvia::pg_expr::regex(
        text,
        "^-?[0-9]{1,18}$"
    );
    return ruvia::db_expr::coalesce(
        { ruvia::db_expr::case_when({ { valid, (text).cast(ruvia::db_data_type::big_int) } }),
          ruvia::db_expr::value(std::int64_t{ 0 }) }
    );
}

ruvia::db_expr config::detail::configState(const ruvia::db_expr& status) {
    return ruvia::db_expr::coalesce(
        { ruvia::pg_expr::json_path_text(status, { "config", "state" }),
          (ruvia::db_expr::value(std::string_view{ "idle" })).cast(ruvia::db_data_type::text) }
    );
}

bool config::detail::needsConfigurationReplay(std::uint64_t desiredRevision, std::uint64_t activeRevision, std::string_view state, std::string_view message) {
    if (desiredRevision == 0 || desiredRevision <= activeRevision) {
        return false;
    }
    if (state != "rejected") {
        return true;
    }
    std::string_view protocol;
    if (message.starts_with(kMissingProtocolCode)) {
        protocol = message.substr(kMissingProtocolCode.size());
    } else if (message.starts_with(kMissingProtocolMessage)) {
        protocol = message.substr(kMissingProtocolMessage.size());
    } else {
        return false;
    }
    return protocol == "MC" || protocol == "FINS" || protocol == "DLT645" || protocol == "ExternalIO";
}

ruvia::db_predicate config::detail::capabilityEnabled() {
    return booleanText(ruvia::pg_expr::json_get_text(service::edge_node::entities::EdgeNodeEntity::column<"capability">().to_expr(), "deviceConfig")).is_true();
}

ruvia::db_expr config::detail::snapshotEpochIsStale() {
    using Snapshot = persistence::EdgeAcquisitionSnapshotEntity;
    using Epoch = service::edge_node::entities::AcquisitionEpochEntity;
    using ruvia::db_expr;
    const auto snapshotEpoch = db_expr::coalesce({
        ruvia::pg_expr::json_get_text(Snapshot::column<"payload">("snapshot").to_expr(), "epoch").cast(ruvia::db_data_type::big_int),
        db_expr::value(std::int64_t{ -1 }),
    });
    return snapshotEpoch < Epoch::column<"epoch">("epoch").to_expr();
}

std::int64_t metadata::onlineWindowMilliseconds(std::int64_t seconds) noexcept {
    if (seconds < 1) {
        seconds = 300;
    }
    if (seconds > std::numeric_limits<std::int64_t>::max() / 1000) {
        return std::numeric_limits<std::int64_t>::max();
    }
    return seconds * 1000;
}

std::int64_t metadata::storageIntervalSeconds(std::string_view field) {
    const auto value = service::utils::parseInt64(field);
    return std::clamp<std::int64_t>(value.value_or(0), 0, service::message::kStorageIntervalSecondsMaximum);
}

std::int64_t metadata::storageIntervalSeconds(const ruvia::json_value& config) {
    const auto value = config.get<std::int64_t>("storageIntervalSeconds").take_value();
    return value ? std::clamp<std::int64_t>(*value, 0, service::message::kStorageIntervalSecondsMaximum) : 0;
}

ruvia::task<std::string> ConfigService::stageSnapshot(ruvia::db_transaction& transaction, service::common::UuidV7State& ids, std::string_view nodeId, std::string_view actorId, bool manual) {
    if (nodeId.empty()) {
        co_return std::string{};
    }
    if (!ruvia::uuid::try_parse(nodeId)) {
        service::common::fail(17001, "边缘节点不存在", 404);
    }
    if (!ruvia::uuid::try_parse(actorId)) {
        service::common::fail(10002, "invalid edge snapshot actor", 400);
    }
    SnapshotRequest request;
    request.set<"actorId">(actorId).set<"manual">(manual);
    co_return co_await insertRequest(transaction, ids, nodeId, request);
}

ruvia::task<void> ConfigService::recordReplay(ruvia::db_transaction& fence, std::string_view nodeId, std::uint64_t revision, const Snapshot& snapshot) {
    auto insert = revisionInsert(fence, nodeId, revision, snapshot, std::nullopt);
    using Revision = persistence::EdgeConfigRevisionEntity;
    ruvia::db_conflict_options conflict;

    const std::array<ruvia::borrowed_text, 2> sourceColumns1{ { Revision::column<"node_id">().name(), Revision::column<"revision">().name() } };
    conflict.conflict_target_ = sourceColumns1;

    const std::array<ruvia::db_assignment, 5> conflictUpdates2{ { Revision::column<"sha256">().set_excluded(), Revision::column<"item_count">().set_excluded(), Revision::column<"status">().set(std::string_view{ "pending" }), Revision::column<"message">().set(std::string_view{}), Revision::column<"completed_at">().set_null() } };
    const std::array<ruvia::borrowed_text, 5> updatedColumns{ { Revision::column<"sha256">().name(), Revision::column<"item_count">().name(), Revision::column<"status">().name(), Revision::column<"message">().name(), Revision::column<"completed_at">().name() } };
    conflict.update_columns_ = updatedColumns;
    conflict.update_set_ = conflictUpdates2;

    insert.on_conflict(conflict);
    (void)co_await insert.execute();
}

ruvia::task<std::string> ConfigService::insertRequest(ruvia::db_transaction& transaction, service::common::UuidV7State& ids, std::string_view nodeId, const SnapshotRequest& request) {
    using ruvia::db_data_type;
    using ruvia::db_expr;
    auto eventId = service::utils::nextUuid(ids);
    const auto payload = ruvia::to_json(request);
    // Give the synchronous path first delivery. The stored deadline also
    // covers a crash before that caller gets as far as acquiring the event.
    const std::array<ruvia::pg_named_argument, 1> delay{ { { "secs", db_expr::value(1) } } };
    const std::array<std::string_view, 8> columns{
        Outbox::column_name<"id">(),
        Outbox::column_name<"event_type">(),
        Outbox::column_name<"aggregate_type">(),
        Outbox::column_name<"aggregate_id">(),
        Outbox::column_name<"action">(),
        Outbox::column_name<"schema_version">(),
        Outbox::column_name<"payload">(),
        Outbox::column_name<"available_at">()
    };
    ruvia::db_values_builder values(columns);
    values.row({ db_expr::value(eventId).cast(db_data_type::uuid), db_expr::value(service::common::kEdgeSnapshotEvent), db_expr::value("edge_node"), db_expr::value(nodeId), db_expr::value("sync"), db_expr::value(1), db_expr::value(payload).cast(db_data_type::jsonb), ruvia::pg_expr::clock_timestamp() + ruvia::pg_expr::call("make_interval", {}, delay) });
    auto insert = transaction.repository<Outbox>().insert_builder();
    insert.insert_from(columns, values.query());
    (void)co_await insert.execute();
    co_return eventId;
}

void ConfigService::bindRevision(SnapshotRequest& request, const Delivery& delivery) {
    if (delivery.revision != 0) {
        request.set<"revision">(delivery.revision);
    }
    if (delivery.errorCode != 0) {
        request.set<"errorCode">(delivery.errorCode);
    } else if (delivery.snapshot && delivery.snapshot->items.empty()) {
        request.set<"emptySnapshot">(snapshotDocument(*delivery.snapshot));
    }
}

std::string ConfigService::snapshotDocument(const Snapshot& snapshot) {
    SnapshotDocument document;
    document.set<"epoch">(snapshot.epoch);
    auto& wires = document.ensure<"wires">();
    wires.reserve(snapshot.wires.size());
    for (const auto& wire : snapshot.wires) {
        wires.emplace_back(ruvia::base64_encode(wire));
    }
    auto& calculations = document.ensure<"calculations">();
    calculations.reserve(snapshot.calculations.size());
    for (const auto& [deviceId, definition] : snapshot.calculations) {
        auto& calculation = calculations.emplace_back();
        calculation.set<"deviceId">(deviceId).set<"config">(definition.config);
        auto& sources = calculation.ensure<"sources">();
        sources.reserve(definition.sources.size());
        for (const auto& source : definition.sources) {
            sources.emplace_back(source);
        }
    }
    return ruvia::to_json(document);
}

ConfigService::Snapshot ConfigService::decodeSnapshot(std::string_view nodeId, std::uint64_t revision, std::string_view digest, std::string_view payload) {
    const auto parsedDocument = ruvia::parse_json<SnapshotDocument>(payload);
    if (!parsedDocument.has_value()) {
        throw std::runtime_error("invalid persisted edge acquisition snapshot");
    }
    const auto& document = parsedDocument.value();
    const auto& wires = document.get<"wires">();
    if (wires.size() < 2 || wires.size() > 514 || digest.size() != 64) {
        throw std::runtime_error("invalid persisted edge acquisition snapshot");
    }
    Snapshot snapshot;
    snapshot.revision = revision;
    snapshot.epoch = document.get<"epoch">().value_or(-1);
    snapshot.digest = digest;
    snapshot.itemCount = wires.size() - 2;
    ruvia::sha256 itemDigests;
    std::array<char, 2 * ruvia::sha256_digest_size> hex;
    snapshot.wires.reserve(wires.size());
    snapshot.items.reserve(snapshot.itemCount);
    for (std::size_t index = 0; index < wires.size(); ++index) {
        auto wire = service::utils::decode_base64(wires[index].view(), service::message::edge::kMaxMessageSize);
        pb::Envelope envelope;
        if (!protocol::decode(wire, envelope) || envelope.node_id().size() != 16 || service::common::uuidText(envelope.node_id()) != nodeId) {
            throw std::runtime_error("invalid persisted edge snapshot envelope");
        }
        if (index == 0) {
            if (!envelope.has_config_begin() || envelope.config_begin().revision() != revision || envelope.config_begin().item_count() != snapshot.itemCount ||
                envelope.config_begin().sha256().size() != ruvia::sha256_digest_size || ruvia::encode_lower_hex(hex, envelope.config_begin().sha256()) != digest) {
                throw std::runtime_error("invalid persisted edge snapshot begin");
            }
        } else if (index + 1 == wires.size()) {
            if (!envelope.has_config_commit() || envelope.config_commit().revision() != revision || envelope.config_commit().sha256().size() != ruvia::sha256_digest_size ||
                ruvia::encode_lower_hex(hex, envelope.config_commit().sha256()) != digest) {
                throw std::runtime_error("invalid persisted edge snapshot commit");
            }
        } else {
            if (!envelope.has_config_item() || envelope.config_item().revision() != revision || envelope.config_item().index() != index - 1 || envelope.config_item().sha256().size() != 32) {
                throw std::runtime_error("invalid persisted edge snapshot item");
            }
            auto& item = *envelope.mutable_config_item();
            auto expected = std::move(*item.mutable_sha256());
            item.clear_sha256();
            std::string canonical;
            if (!encodeItem(item, canonical)) {
                throw std::runtime_error("invalid persisted edge snapshot encoding");
            }
            const auto actual = itemDigest(canonical);
            if (expected != ruvia::as_chars(actual)) {
                throw std::runtime_error("edge snapshot item digest mismatch");
            }
            itemDigests.update(actual);
            item.set_sha256(std::move(expected));
            snapshot.items.push_back(std::move(item));
        }
        snapshot.wires.push_back(std::move(wire));
    }
    if (ruvia::encode_lower_hex(hex, itemDigests.finish()) != digest) {
        throw std::runtime_error("edge snapshot digest mismatch");
    }
    for (const auto& calculation : document.get<"calculations">()) {
        service::configuration::DerivedConfiguration value;
        value.config = calculation.get<"config">().view();
        for (const auto& source : calculation.get<"sources">()) {
            value.sources.emplace_back(source.view());
        }
        if (value.sources.size() > 2 || !snapshot.calculations.emplace(std::string(calculation.get<"deviceId">().view()), std::move(value)).second) {
            throw std::runtime_error("invalid persisted edge calculation snapshot");
        }
    }
    return snapshot;
}

ruvia::task<ConfigService::Snapshot> ConfigService::storeSnapshot(ruvia::db_transaction& fence, std::string_view nodeId, Snapshot snapshot) {
    // An empty configuration has no devices that can produce samples. Its
    // digest is constant across revisions, so there is nothing to retain.
    if (snapshot.items.empty()) {
        co_return snapshot;
    }
    using Entity = persistence::EdgeAcquisitionSnapshotEntity;
    Entity row;
    const auto revision = snapshot.revision;
    auto document = snapshotDocument(snapshot);
    row.template set<"node_id">(nodeId).template set<"revision">(static_cast<std::int64_t>(revision)).template set<"digest">(snapshot.digest);
    row.template set<"payload">(std::move(document));
    const auto upsertResult = co_await fence.repository<Entity>().upsert(row, { .do_nothing_ = true });
    if (upsertResult.affected_rows() == 0) {
        auto stored = co_await loadSnapshotByRevision(fence, nodeId, revision);
        if (!stored) {
            throw std::runtime_error("edge acquisition snapshot was not persisted");
        }
        co_return std::move(*stored);
    }
    co_return snapshot;
}

pb::Protocol ConfigService::protocolValue(std::string_view value) {
    if (value == "Modbus") {
        return pb::PROTOCOL_MODBUS;
    }
    if (value == "S7") {
        return pb::PROTOCOL_S7;
    }
    if (value == "SL651") {
        return pb::PROTOCOL_SL651;
    }
    if (value == "MC") {
        return pb::PROTOCOL_MC;
    }
    if (value == "FINS") {
        return pb::PROTOCOL_FINS;
    }
    if (value == "DLT645") {
        return pb::PROTOCOL_DLT645;
    }
    if (value == "ExternalIO") {
        return pb::PROTOCOL_EXTERNAL_IO;
    }
    return pb::PROTOCOL_UNSPECIFIED;
}

bool ConfigService::setUuid(std::string* field, std::string_view text) {
    const auto uuid = ruvia::uuid::try_parse(text);
    if (!uuid) {
        return false;
    }
    field->assign(ruvia::as_chars(uuid->bytes()));
    return true;
}

bool ConfigService::encodeItem(const pb::ConfigItem& item, std::string& output) {
    const auto size = item.ByteSizeLong();
    if (size > static_cast<std::size_t>(std::numeric_limits<int>::max())) {
        return false;
    }
    output.assign(size, '\0');
    google::protobuf::io::ArrayOutputStream raw(output.data(), static_cast<int>(size));
    google::protobuf::io::CodedOutputStream coded(&raw);
    coded.SetSerializationDeterministic(true);
    return item.SerializeToCodedStream(&coded) && !coded.HadError();
}

ruvia::sha256_digest ConfigService::itemDigest(std::string_view canonical) {
    ruvia::sha256_digest digest;
    if (!ruvia::compute_sha256(ruvia::as_bytes(canonical), digest)) {
        throw std::runtime_error("SHA-256 failed");
    }
    return digest;
}

void ConfigService::appendWire(std::vector<std::string>& output, const pb::Envelope& envelope) {
    auto wire = protocol::encode(envelope);
    if (wire.empty()) {
        throw std::runtime_error("cannot encode edge configuration envelope");
    }
    output.push_back(std::move(wire));
}

bool ConfigService::snapshotMatches(const AcquisitionSnapshot& snapshot, const std::vector<pb::ConfigItem>& current, const std::map<std::string, service::configuration::DerivedConfiguration>& calculations) {
    if (snapshot.items.size() != current.size() || snapshot.calculations.size() != calculations.size()) {
        return false;
    }
    for (std::size_t index = 0; index < current.size(); ++index) {
        auto previous = snapshot.items[index];
        auto now = current[index];
        previous.clear_revision();
        previous.clear_index();
        previous.clear_sha256();
        now.clear_revision();
        now.clear_index();
        now.clear_sha256();
        if (previous.SerializeAsString() != now.SerializeAsString()) {
            return false;
        }
    }
    for (const auto& [id, previous] : snapshot.calculations) {
        const auto found = calculations.find(id);
        if (found == calculations.end() || previous.config != found->second.config || previous.sources != found->second.sources) {
            return false;
        }
    }
    return true;
}

metadata::NodeSnapshot ConfigService::snapshotCatalog(const AcquisitionSnapshot& snapshot) {
    metadata::NodeSnapshot result;
    for (const auto& item : snapshot.items) {
        if (!item.has_device()) {
            continue;
        }
        const auto& device = item.device();
        if (device.device_id().size() != 16 || device.endpoint_id().size() != 16) {
            throw std::runtime_error("invalid snapshot device identity");
        }
        const auto id = service::common::uuidText(device.device_id());
        const auto calculation = snapshot.calculations.find(id);
        if (calculation == snapshot.calculations.end()) {
            throw std::runtime_error("snapshot device calculation is missing");
        }
        const auto& primary = calculation->second.sources.empty() ? calculation->second.config : calculation->second.sources.front();
        const auto parsedConfig = ruvia::json_value::parse(primary);
        if (!parsedConfig.has_value()) {
            throw std::runtime_error("invalid snapshot device policy");
        }
        const auto& config = parsedConfig.value();
        const auto policy = config.get<ruvia::model_string>("storagePolicy").take_value();
        const auto protocol = protocol::TelemetryValues::protocolName(device.protocol());
        if (!policy || (policy->view() != "report" && policy->view() != "change") || protocol.empty()) {
            throw std::runtime_error("invalid snapshot device policy");
        }
        result.emplace(id, metadata::Device{ service::common::uuidText(device.endpoint_id()), device.device_code(), protocol, std::string(policy->view()), metadata::onlineWindowMilliseconds(device.online_timeout_sec()), metadata::storageIntervalSeconds(config) });
    }
    return result;
}

void ConfigService::appendConfiguredDevices(std::vector<pb::ConfigItem>& items, const std::vector<service::configuration::DeviceModel>& devices, unsigned derivedFunctionLevel, bool externalIoSupported, bool derivedOutputTypes) {
    std::set<std::string> endpoints;
    for (const auto& model : devices) {
        const auto& definition = model.device;
        const auto& link = model.endpoint;
        const auto protocol = protocolValue(definition.protocol);
        if (protocol == pb::PROTOCOL_UNSPECIFIED) {
            throw std::invalid_argument("unsupported edge device protocol: " + definition.protocol);
        }
        if (endpoints.emplace(definition.linkId).second) {
            pb::ConfigItem item;
            item.set_kind(pb::CONFIG_ITEM_ENDPOINT);
            auto* value = item.mutable_endpoint();
            if (!setUuid(value->mutable_endpoint_id(), definition.linkId)) {
                throw std::runtime_error("invalid edge link UUID");
            }
            value->set_name(link.name);
            value->set_interface_name(link.interfaceName);
            value->set_protocol(protocol);
            value->set_debug_enabled(link.debugEnabled);
            value->set_enabled(link.enabled);
            if (link.transport == "io") {
                if (protocol != pb::PROTOCOL_EXTERNAL_IO || !externalIoSupported) {
                    throw std::invalid_argument("external IO endpoint requires node capability");
                }
                value->set_transport(pb::TRANSPORT_EXTERNAL_IO);
            } else if (link.transport == "serial") {
                value->set_transport(pb::TRANSPORT_SERIAL);
                value->set_mode(pb::LINK_MODE_SERIAL);
                auto* serial = value->mutable_serial();
                serial->set_channel(link.interfaceName);
                serial->set_baud_rate(static_cast<std::uint32_t>(link.baudRate));
                serial->set_data_bits(static_cast<std::uint32_t>(link.dataBits));
                serial->set_stop_bits(static_cast<std::uint32_t>(link.stopBits));
                serial->set_parity(link.parity);
            } else {
                value->set_transport(pb::TRANSPORT_ETHERNET);
                value->set_mode(link.mode == "TCP Server" ? pb::LINK_MODE_TCP_SERVER : pb::LINK_MODE_TCP_CLIENT);
                value->set_ip(link.ip);
                value->set_port(static_cast<std::uint32_t>(link.port));
            }
            items.push_back(std::move(item));
        }
        pb::ConfigItem device;
        device.set_kind(pb::CONFIG_ITEM_DEVICE);
        auto* value = device.mutable_device();
        setUuid(value->mutable_device_id(), definition.id);
        setUuid(value->mutable_endpoint_id(), definition.linkId);
        value->set_device_code(definition.code);
        value->set_name(definition.name);
        value->set_protocol(protocol);
        value->set_debug_enabled(definition.debugEnabled);
        value->set_timezone(definition.timezone);
        if (protocol == pb::PROTOCOL_MC || protocol == pb::PROTOCOL_FINS || protocol == pb::PROTOCOL_DLT645) {
            auto* connection = value->mutable_industrial();
            const auto& mc = definition.mcConnection;
            const auto& fins = definition.finsConnection;
            const auto& dlt = definition.dlt645Connection;
            connection->set_mc_four_e(mc.frame == service::collector::mc::FrameFormat::Binary4E);
            connection->set_mc_network(mc.network);
            connection->set_mc_station(mc.station);
            connection->set_mc_module_io(mc.moduleIo);
            connection->set_mc_multidrop(mc.multidrop);
            connection->set_mc_monitoring_timer(mc.monitoringTimer);
            connection->set_fins_destination_network(fins.destinationNetwork);
            connection->set_fins_destination_node(fins.destinationNode);
            connection->set_fins_destination_unit(fins.destinationUnit);
            connection->set_fins_source_network(fins.sourceNetwork);
            connection->set_fins_source_node(fins.sourceNode);
            connection->set_fins_source_unit(fins.sourceUnit);
            connection->set_dlt645_version(dlt.version == service::collector::dlt645::Version::V1997 ? 1997 : 2007);
            connection->set_dlt645_wakeup_bytes(dlt.wakeupBytes);
            protocol::packet(connection->mutable_dlt645_write_password(), "HEX", dlt.writePassword, "meter password");
            protocol::packet(connection->mutable_dlt645_operator_code(), "HEX", dlt.operatorCode, "meter operator");
        }
        if (protocol == pb::PROTOCOL_SL651) {
            const auto& mode = definition.sl651ResponseMode;
            if (mode.size() != 2 || mode[0] != 'M' || mode[1] < '1' || mode[1] > '4') {
                throw std::invalid_argument("invalid SL651 response mode");
            }
            value->set_sl651_response_mode(static_cast<std::uint32_t>(mode[1] - '0'));
        }
        // 新固件 0 跟随 report_interval_sec；旧固件保留其兼容的一秒调度。
        value->set_io_interval_ms(0);
        value->set_report_interval_sec(static_cast<std::uint32_t>(definition.readInterval));
        value->set_online_timeout_sec(static_cast<std::uint32_t>(definition.onlineTimeout));
        value->set_modbus_slave_id(definition.slaveId);
        value->set_modbus_mode(definition.modbusMode);
        value->set_modbus_merge_gap(static_cast<std::uint32_t>(definition.modbusMergeGap));
        value->set_modbus_max_quantity(static_cast<std::uint32_t>(definition.modbusMaxQuantity));
        value->set_s7_connection_mode(definition.s7ConnectionMode);
        value->set_s7_connection_type(definition.s7ConnectionType);
        value->set_s7_rack(static_cast<std::uint32_t>(definition.s7Rack));
        value->set_s7_slot(static_cast<std::uint32_t>(definition.s7Slot));
        value->set_s7_local_tsap(definition.s7LocalTsap);
        value->set_s7_remote_tsap(definition.s7RemoteTsap);
        value->set_command_fast_read_duration_sec(static_cast<std::uint32_t>(definition.commandFastReadDuration));
        value->set_command_fast_read_interval_sec(static_cast<std::uint32_t>(definition.commandFastReadInterval));
        value->set_heartbeat_payload(protocol::bytes(definition.heartbeatBytes.data(), definition.heartbeatBytes.size()));
        value->set_enabled(model.enabled);
        items.push_back(std::move(device));
        if (externalIoSupported && model.enabled) {
            for (const auto& point : model.externalIo) {
                pb::ConfigItem io;
                io.set_kind(pb::CONFIG_ITEM_EXTERNAL_IO);
                auto* target = io.mutable_external_io();
                setUuid(target->mutable_device_id(), definition.id);
                setUuid(target->mutable_model_id(), model.externalIoModelId);
                target->set_point_id(point.id);
                target->set_channel(point.channel);
                target->set_kind(point.kind == "DI" ? pb::EXTERNAL_IO_DI : point.kind == "DO" ? pb::EXTERNAL_IO_DO
                                                                                              : pb::EXTERNAL_IO_AI);
                target->set_name(point.name);
                target->set_unit(point.kind == "AI" ? "mA" : point.unit);
                target->set_hidden(!point.visible);
                items.push_back(std::move(io));
            }
        }
        for (const auto& point : model.derivedPoints) {
            // 停用时外部 IO 点不下发，派生定义也不能引用被省略的输入。
            if (!model.enabled && !model.externalIo.empty()) {
                continue;
            }
            if (derivedFunctionLevel == 0) {
                throw DerivedFunctionsUnsupported("边缘固件尚不支持派生点，请先升级固件");
            }
            const auto required = service::common::derivedFunctionRequirements(point, derivedFunctionLevel);
            if (required.level > derivedFunctionLevel) {
                throw DerivedFunctionsUnsupported("设备「" + definition.name + "」的派生点「" + point.name + "」使用的 " + required.names + " 需要公式函数级别 " + std::to_string(required.level) + "，固件仅支持级别 " + std::to_string(derivedFunctionLevel) + "，请先升级边缘固件");
            }
            if (!derivedOutputTypes && service::common::hasExtendedDerivedOutput(point)) {
                throw DerivedFunctionsUnsupported("设备「" + definition.name + "」的派生点「" + point.name + "」的输出数据类型需要升级边缘固件至 0.3.89 或更新版本");
            }
            pb::ConfigItem item;
            item.set_kind(pb::CONFIG_ITEM_DERIVED_POINT);
            auto* target = item.mutable_derived_point();
            setUuid(target->mutable_device_id(), definition.id);
            target->set_point_id(point.id);
            target->set_name(point.name);
            target->set_unit(point.unit);
            target->set_kind(point.kind);
            target->set_expression(point.expression);
            target->set_boolean_result(point.valueType == "boolean");
            if (derivedOutputTypes) {
                target->set_data_type(std::string(service::common::derivedDataType(point)));
                target->set_rounding(point.rounding);
            }
            target->set_source_alias(point.sourceAlias);
            target->set_window_seconds(static_cast<std::uint32_t>(point.windowSeconds));
            target->set_max_age_seconds(static_cast<std::uint32_t>(point.maxAgeSeconds));
            target->set_hidden(!point.visible);
            for (const auto& [alias, id] : point.inputs) {
                auto* input = target->add_inputs();
                input->set_alias(alias);
                input->set_point_id(id);
            }
            for (const auto& rule : point.unitRules) {
                auto* unit = target->add_unit_rules();
                unit->set_condition(rule.condition);
                unit->set_unit(rule.unit);
            }
            items.push_back(std::move(item));
        }
        for (const auto& function : model.functions) {
            pb::ConfigItem item;
            item.set_kind(pb::CONFIG_ITEM_SL651_FUNCTION);
            auto* target = item.mutable_sl651_function();
            setUuid(target->mutable_device_id(), definition.id);
            target->set_function_code(function.code);
            target->set_name(function.name);
            target->set_direction(function.direction);
            items.push_back(std::move(item));
        }
        for (const auto& element : definition.elements) {
            pb::ConfigItem item;
            if (protocol == pb::PROTOCOL_MODBUS) {
                item.set_kind(pb::CONFIG_ITEM_MODBUS_REGISTER);
                auto* target = item.mutable_modbus_register();
                setUuid(target->mutable_device_id(), definition.id);
                target->set_element_id(element.id);
                target->set_name(element.name);
                target->set_unit(element.unit);
                target->set_register_type(element.registerType);
                target->set_data_type(element.dataType);
                target->set_byte_order(element.byteOrder);
                target->set_address(static_cast<std::uint32_t>(element.address));
                target->set_quantity(static_cast<std::uint32_t>(element.quantity));
                target->set_scale(1.0);
                target->set_decimals(static_cast<std::int32_t>(element.decimals));
                target->set_writable(element.writable);
            } else if (protocol == pb::PROTOCOL_S7) {
                item.set_kind(pb::CONFIG_ITEM_S7_AREA);
                auto* target = item.mutable_s7_area();
                setUuid(target->mutable_device_id(), definition.id);
                target->set_element_id(element.id);
                target->set_name(element.name);
                target->set_unit(element.unit);
                target->set_area(element.area);
                target->set_db_number(static_cast<std::uint32_t>(element.dbNumber));
                target->set_start(static_cast<std::uint32_t>(element.start));
                target->set_start_bit(static_cast<std::uint32_t>(element.startBit));
                target->set_size(static_cast<std::uint32_t>(element.size));
                target->set_data_type(element.dataType);
                target->set_scale(1.0);
                target->set_decimals(static_cast<std::int32_t>(element.decimals));
                target->set_writable(element.writable);
            } else if (protocol == pb::PROTOCOL_SL651) {
                item.set_kind(pb::CONFIG_ITEM_SL651_ELEMENT);
                auto* target = item.mutable_sl651_element();
                setUuid(target->mutable_device_id(), definition.id);
                target->set_function_code(element.functionCode);
                target->set_element_id(element.id);
                target->set_name(element.name);
                target->set_unit(element.unit);
                target->set_encoding(element.encoding);
                target->set_length(static_cast<std::uint32_t>(element.length));
                target->set_digits(static_cast<std::uint32_t>(element.digits));
                const auto guide = protocol::packetBytes("HEX", element.guideHex, "sl651_guide");
                target->set_guide(protocol::bytes(guide.data(), guide.size()));
                target->set_fixed_position(element.positionMode == "OFFSET");
                target->set_byte_offset(static_cast<std::uint32_t>(element.byteOffset));
                target->set_response_element(element.responseElement);
                target->set_writable(element.writable);
            } else {
                item.set_kind(pb::CONFIG_ITEM_INDUSTRIAL_POINT);
                auto* target = item.mutable_industrial_point();
                setUuid(target->mutable_device_id(), definition.id);
                target->set_element_id(element.id);
                target->set_name(element.name);
                target->set_unit(element.unit);
                target->set_area(element.area);
                target->set_data_type(element.dataType);
                target->set_byte_order(element.byteOrder);
                target->set_address(static_cast<std::uint32_t>(element.address));
                target->set_bit(static_cast<std::uint32_t>(element.startBit));
                target->set_scale(1.0);
                target->set_decimals(static_cast<std::int32_t>(element.decimals));
                target->set_identifier(element.guideHex);
                target->set_length(static_cast<std::uint32_t>(element.length));
                target->set_digits(static_cast<std::uint32_t>(element.digits));
                target->set_writable(element.writable);
            }
            items.push_back(std::move(item));
        }
    }
}

ruvia::task<std::optional<std::chrono::milliseconds>> EdgeControlService::expirePendingIo(ruvia::web_worker_context& context) {
    using Task = service::edge_node::entities::EdgeTaskEntity;
    const auto pending = (Task::column<"task_type">() == service::message::edge::kIoTaskType && Task::column<"status">() == std::string_view("pending"));
    const auto deadline = ruvia::pg_expr::json_get_text(Task::column<"request">().to_expr(), "startBeforeMs").cast(ruvia::db_data_type::big_int);
    const auto now = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ruvia::pg_expr::clock_timestamp()) * ruvia::db_expr::value(std::int64_t{ 1000 });
    auto expired = ruvia::db(context).repository<Task>().update_builder();
    expired.set(Task::column<"status">().set("failed")).set(Task::column<"result">().set((ruvia::db_expr::value(R"({"message":"控制发送期限已过，未执行"})")).cast(ruvia::db_data_type::jsonb))).set(Task::column<"updated_at">().set_now()).set(Task::column<"completed_at">().set_now()).where(pending).and_where(deadline <= now);
    if ((co_await expired.execute()).affected_rows() > 0) {
        co_await service::live::notifyOutboxIfWorker(context);
    }
    auto next = ruvia::db(context).repository<Task>().query_builder();
    next.select({ { "delay", ((ruvia::db_expr::min)(deadline)-now).cast(ruvia::db_data_type::big_int) } }).where(pending);
    const auto delay = co_await next.get_scalar<std::int64_t>();
    if (!delay) {
        co_return std::nullopt;
    }
    co_return std::chrono::milliseconds(*delay);
}

} // namespace service::edge
