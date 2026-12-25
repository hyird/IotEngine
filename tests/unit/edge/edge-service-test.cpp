#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <iterator>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/event_loop_ref.h>
#include <ruvia/worker_pool.h>

#include "service/common/edge/edge.message.h"
#include "service/common/types/uuid.h"
#include "service/entities/edge_node.entity.h"
#include "service/features/edge/gateway/gateway.processor.h"
#include "service/features/edge/gateway/gateway.protocol.h"
#include "service/features/edge/session/session.processor.h"
#include "service/modules/edge_node/debug/events.internal.h"
#include "service/modules/edge_node/enrollment.internal.h"
#include "service/modules/edge_node/logs/logs.service.h"

#include "tests/fixtures/database/database.fixture.h"

namespace {

void testSessionDispatch() {
    using namespace service::edge;
    using service::infra::WakeLatch;
    ruvia::worker_pool pool({ .loop_count_ = 2 });
    pool.start();
    const auto run = [&](std::size_t index, auto operation) {
        pool.loop(index).submit(operation()).take_value().take_value();
    };
    SessionDirectory directory;
    std::array<SessionDispatcher, 2> dispatchers;
    std::array<std::shared_ptr<WakeLatch>, 2> signals;
    std::array<unsigned, 300> deliveries{};
    std::array<unsigned, 300> changes{};
    std::array<QueueSet, 300> received{};
    std::array<unsigned, 2> replacements{};
    bool wrongWorker = false;
    const auto callback = [&](std::size_t owner, std::size_t node) {
        const auto loop = pool.loop(owner);
        return SessionCallbacks{
            .wake = [&, worker = loop.worker(), node](QueueSet queues) {
                wrongWorker |= !worker.is_current();
                received[node] |= queues;
                ++deliveries[node];
            },
            .changed = [&, worker = loop.worker(), node] {
                wrongWorker |= !worker.is_current();
                ++changes[node];
            },
            .replaced = [&, worker = loop.worker(), owner] {
                if (!worker.is_current()) {
                    throw std::runtime_error("edge replacement ran on the incoming worker");
                }
                ++replacements[owner];
                signals[owner]->notify();
            },
        };
    };
    const auto drain = [&](std::size_t worker) -> ruvia::task<void> {
        if (co_await signals[worker]->wait({ .timeout_ = std::chrono::seconds(2) }) != ruvia::wait_status::value) {
            throw std::runtime_error("queued edge work did not wake the session owner");
        }
        dispatchers[worker].drain();
    };
    for (std::size_t owner = 0; owner < dispatchers.size(); ++owner) {
        run(owner, [&]() -> ruvia::task<void> {
            const auto loop = pool.loop(owner);
            signals[owner] = std::make_shared<WakeLatch>(loop.worker());
            dispatchers[owner].activate(directory, loop.worker(), signals[owner]);
            co_return;
        });
    }
    run(1, [&]() -> ruvia::task<void> {
        for (std::size_t node = 0; node < deliveries.size(); ++node) {
            if (dispatchers[1].tryRegisterSession(std::to_string(node), 1, callback(1, node), 0)) {
                throw std::runtime_error("distinct edge sessions collided");
            }
        }
        co_return;
    });
    run(0, [&]() -> ruvia::task<void> {
        if (!directory.connected("0") || directory.connected("missing")) {
            throw std::runtime_error("edge presence did not follow the other worker's registered sessions");
        }
        for (std::size_t i = 0; i < 1000; ++i) {
            directory.notify(dispatchers[0], "0", i % 2 ? Queue::Command : Queue::Terminal);
        }
        co_return;
    });
    pool.loop(1).submit(drain(1)).take_value().take_value();
    if (deliveries[0] != 1 || std::ranges::count(deliveries, 0U) != std::ssize(deliveries) - 1) {
        throw std::runtime_error("repeated wakes were lost, broadcast or not coalesced");
    }
    if (received[0].count() != 2 || !received[0].test(queueIndex(Queue::Command)) || !received[0].test(queueIndex(Queue::Terminal))) {
        throw std::runtime_error("merged edge wake lost its queue kinds or drained unrelated queues");
    }
    {
        auto read = directory.beginConfigurationRead();
        directory.configurationChanged("link");
        if (read.index("0", 1, { "link", "model" }) || !read.index("2", 1, { "other" })) {
            throw std::runtime_error("a configuration change raced the initial reverse index");
        }
    }
    {
        auto read = directory.beginConfigurationRead();
        if (!read.index("0", 1, { "link", "model" }) || !read.index("1", 1, { "model" })) {
            throw std::runtime_error("current configuration could not be indexed");
        }
    }
    directory.configurationChanged("link,model,model");
    pool.loop(1).submit(drain(1)).take_value().take_value();
    if (changes[0] != 1 || changes[1] != 1 || std::ranges::count(changes, 0U) != std::ssize(changes) - 2 || deliveries[0] != 1) {
        throw std::runtime_error("configuration change was broadcast, duplicated or woke the downlink");
    }
    directory.configurationChanged({});
    pool.loop(1).submit(drain(1)).take_value().take_value();
    if (changes[0] != 2 || changes[1] != 2 || changes[2] != 1 || std::ranges::count(changes, 0U) != std::ssize(changes) - 3) {
        throw std::runtime_error("global configuration change missed references or touched sessions without any");
    }
    deliveries.fill(0);
    run(0, [&]() -> ruvia::task<void> {
        for (std::size_t node = 0; node < deliveries.size(); ++node) {
            directory.notify(dispatchers[0], std::to_string(node), Queue::Task);
        }
        co_return;
    });
    pool.loop(1).submit(drain(1)).take_value().take_value();
    if (!std::ranges::all_of(deliveries, [](unsigned count) {
            return count == 1;
        })) {
        throw std::runtime_error("edge wake overflow stranded real work");
    }
    run(0, [&]() -> ruvia::task<void> {
        auto next = callback(0, 0);
        const auto previous = dispatchers[0].tryRegisterSession("0", 2, std::move(next), 0);
        if (previous != 1 || dispatchers[0].tryRegisterSession("0", 2, std::move(next), previous)) {
            throw std::runtime_error("replacement lost its callback or bypassed the current epoch");
        }
        directory.notify(dispatchers[0], "0", Queue::Vpn);
        if (deliveries[0] != 2) {
            throw std::runtime_error("worker-local edge wake was not direct");
        }
        co_return;
    });
    run(1, [&]() -> ruvia::task<void> {
        if (co_await signals[1]->wait({ .timeout_ = std::chrono::seconds(2) }) != ruvia::wait_status::value || replacements[1] != 1) {
            throw std::runtime_error("replaced edge connection kept accepting telemetry");
        }
        if (dispatchers[1].unregisterSession("0", 1) || !directory.connected("0")) {
            throw std::runtime_error("retired edge worker reported its successor offline");
        }
        directory.configurationChanged("link");
        directory.notify(dispatchers[1], "0", Queue::SerialDebug);
        co_return;
    });
    pool.loop(0).submit(drain(0)).take_value().take_value();
    run(0, [&]() -> ruvia::task<void> {
        if (!dispatchers[0].unregisterSession("0", 2) || directory.connected("0") || dispatchers[0].unregisterSession("0", 2)) {
            throw std::runtime_error("current edge close did not withdraw presence exactly once");
        }
        co_return;
    });
    for (std::size_t owner = 0; owner < dispatchers.size(); ++owner) {
        run(owner, [&]() -> ruvia::task<void> {
            dispatchers[owner].clear();
            signals[owner].reset();
            co_return;
        });
    }
    pool.request_stop();
    pool.join();
    if (deliveries[0] != 3 || changes[0] != 2 || wrongWorker || replacements[0] != 0) {
        throw std::runtime_error("late edge close displaced the new session or ran a callback on a foreign worker");
    }
}

} // namespace

int main() {
    try {
        testSessionDispatch();
        {
            const service::edge::gateway::ConnectionIdentity session{ "00000000-0000-7000-8000-000000000002", 42, 3, {}, {} };
            service::edge::pb::Envelope envelope;
            std::uint8_t node[16]{};
            if (!service::common::uuidBytes(session.nodeId, node)) {
                throw std::runtime_error("failed to encode test node uuid");
            }
            envelope.set_node_id(node, sizeof(node));
            envelope.mutable_serial_debug_request();
            envelope.set_session_epoch(session.epoch);
            envelope.set_protocol_version(service::message::edge::kProtocolVersion);
            envelope.set_created_at_ms(100000);
            const auto current = [&](std::uint64_t now) {
                return service::edge::gateway::GatewayProcessor::queuedEnvelopeIsCurrent(envelope, session, now);
            };
            if (!current(100000) || !current(115000) || current(115001) || current(99999)) {
                throw std::runtime_error("serial debug queue freshness boundary changed");
            }
            envelope.set_session_epoch(session.epoch + 1);
            if (current(100000)) {
                throw std::runtime_error("serial debug request from a replaced session was accepted");
            }
            envelope.set_session_epoch(session.epoch);
            envelope.set_protocol_version(service::message::edge::kProtocolVersion - 1);
            if (current(100000)) {
                throw std::runtime_error("serial debug request from a different protocol session was accepted");
            }
            envelope.mutable_ping();
            if (!current(115001)) {
                throw std::runtime_error("ordinary queued task incorrectly acquired serial debug expiry");
            }
            envelope.set_protocol_version(service::message::edge::kProtocolVersion);
            const auto checkEpoch = [&] {
                envelope.set_session_epoch(0);
                if (current(100000)) {
                    throw std::runtime_error("a session-bound operation omitted its epoch");
                }
                envelope.set_session_epoch(session.epoch + 1);
                if (current(100000)) {
                    throw std::runtime_error("a session-bound operation crossed a reconnect");
                }
                envelope.set_session_epoch(session.epoch);
                if (!current(100000)) {
                    throw std::runtime_error("the owner could not receive its current operation");
                }
            };
            envelope.mutable_terminal_open();
            checkEpoch();
            envelope.mutable_terminal_data();
            checkEpoch();
            envelope.mutable_terminal_resize();
            checkEpoch();
            envelope.mutable_terminal_close();
            checkEpoch();
            envelope.mutable_terminal_data_ack();
            checkEpoch();
            const auto checkControl = [&] {
                checkEpoch();
                if (current(99999) || !current(109999) || current(110000)) {
                    throw std::runtime_error("short edge control escaped its 10 second request window");
                }
            };
            envelope.mutable_log_request();
            checkControl();
            envelope.mutable_log_level_request();
            checkControl();
            envelope.set_node_id(std::string(16, 'x'));
            if (current(100000)) {
                throw std::runtime_error("gateway rebound a control from another node");
            }
            envelope.set_node_id(node, sizeof(node));
            envelope.mutable_modbus_gateway_request();
            checkControl();
            auto& io = *envelope.mutable_command_request();
            io.set_external_io(true);
            io.set_node_io_channel("do0");
            io.set_start_before_ms(102000);
            checkEpoch();
            if (!current(101999) || current(102000)) {
                throw std::runtime_error("gateway ignored the IO task's actual start deadline");
            }
        }
        {
            auto session = service::edge::gateway::GatewayProtocol::makeSession(
                "00000000-0000-7000-8000-000000000002",
                std::string(16, '\x01'),
                42
            );
            service::edge::pb::Envelope input;
            input.set_protocol_version(6);
            input.set_platform_id(std::string(16, '\x01'));
            input.mutable_hello()->set_imei("490154203237518");
            if (!service::edge::gateway::GatewayProtocol::validHello(input)) {
                throw std::runtime_error("gateway rejected a valid deployed hello");
            }
            input.mutable_hello()->set_imei("490154203237519");
            if (service::edge::gateway::GatewayProtocol::validHello(input)) {
                throw std::runtime_error("gateway accepted an invalid IMEI");
            }
            input.mutable_heartbeat()->set_nonce(9);
            input.set_sequence(1);
            if (!service::edge::gateway::GatewayProtocol::validPendingHeartbeat(input, session)) {
                throw std::runtime_error("gateway rejected a correlated pending heartbeat");
            }
            input.mutable_heartbeat()->set_nonce(0);
            if (service::edge::gateway::GatewayProtocol::validPendingHeartbeat(input, session)) {
                throw std::runtime_error("gateway accepted an uncorrelated pending heartbeat");
            }
            using service::edge::gateway::GatewayProtocol;
            using Admission = GatewayProtocol::Admission;
            {
                using Inbound = GatewayProtocol::Inbound;
                auto pending = session;
                pending.inboundSequence = 7;
                pending.activeRevision = 42;
                auto approved = GatewayProtocol::approveSession(pending, pending.nodeId, 43);
                service::edge::pb::Envelope decoded;
                const auto receive = [&](auto& peer) {
                    return GatewayProtocol::decodeInbound(GatewayProtocol::serialize(input), decoded, peer);
                };
                input.mutable_heartbeat()->set_nonce(10);
                input.set_sequence(8);
                if (receive(approved) != Inbound::IgnorePendingHeartbeat || approved.inboundSequence != 0 || approved.activeRevision != 42) {
                    throw std::runtime_error("an in-flight pending heartbeat disturbed the approved session");
                }
                input.set_sequence(9);
                if (receive(approved) != Inbound::Reject || receive(session) != Inbound::Reject) {
                    throw std::runtime_error("gateway allowed pending traffic outside the approval boundary");
                }
                auto stale = GatewayProtocol::approveSession(pending, pending.nodeId, 44);
                input.set_sequence(7);
                if (receive(stale) != Inbound::Reject) {
                    throw std::runtime_error("approval accepted a replayed pending heartbeat");
                }
                auto direct = GatewayProtocol::approveSession(pending, pending.nodeId, 45);
                auto sender = direct;
                GatewayProtocol::stampEnvelope(sender, input, "00000000-0000-7000-8000-000000000003", 1000);
                if (receive(direct) != Inbound::Accept || receive(direct) != Inbound::Reject) {
                    throw std::runtime_error("approval broke formal session sequence checks");
                }
                input.clear_node_id();
                input.set_session_epoch(0);
                input.set_sequence(10);
                if (receive(direct) != Inbound::Reject) {
                    throw std::runtime_error("pending heartbeat accepted after the first formal frame");
                }
            }
            input.Clear();
            {
                const std::string id(16, 'q');
                service::edge::pb::Envelope request;
                request.set_created_at_ms(1000);
                request.mutable_log_request()->set_request_id(id);
                GatewayProtocol::trackControl(session, request, 1100);
                service::edge::pb::Envelope result;
                result.mutable_log_level_result()->set_request_id(id);
                if (GatewayProtocol::admit(session, result, 1200) != Admission::Ignore) {
                    throw std::runtime_error("a reply of the wrong kind consumed the log request");
                }
                result.mutable_log_result()->set_request_id(id);
                auto next = GatewayProtocol::approveSession(session, session.nodeId, 43);
                if (GatewayProtocol::admit(next, result, 1200) != Admission::Ignore ||
                    GatewayProtocol::admit(session, result, 1200) != Admission::Process ||
                    GatewayProtocol::admit(session, result, 1201) != Admission::Ignore) {
                    throw std::runtime_error("log snapshot was not tied to a single issued request on its original connection");
                }
                request.mutable_modbus_gateway_request()->set_request_id(id);
                GatewayProtocol::trackControl(session, request, 10999);
                result.mutable_modbus_gateway_result()->set_request_id(id);
                if (GatewayProtocol::admit(session, result, 11000) != Admission::Ignore) {
                    throw std::runtime_error("late Modbus response outlived the issuing request");
                }
            }
            auto sender = session;
            GatewayProtocol::stampEnvelope(sender, input, "00000000-0000-7000-8000-000000000003", 1000);
            auto* record = input.mutable_telemetry_batch()->add_records();
            if (GatewayProtocol::validInbound(input, session)) {
                throw std::runtime_error("gateway accepted telemetry without a record ID");
            }
            record->set_record_id(std::string(16, '\x04'));
            record->set_report_id(std::string(16, '\x05'));
            record->set_part_count(3);
            record->set_part_index(1);
            if (!GatewayProtocol::validInbound(input, session)) {
                throw std::runtime_error("gateway rejected a single telemetry part");
            }
            auto multiple = input;
            multiple.mutable_telemetry_batch()->add_records()->set_record_id(std::string(16, '\x06'));
            if (GatewayProtocol::validInbound(multiple, session)) {
                throw std::runtime_error("gateway accepted a batch it could only partially acknowledge");
            }
            if (GatewayProtocol::admit(session, input, 1000) != Admission::Process) {
                throw std::runtime_error("gateway did not process a fresh telemetry record");
            }
            if (GatewayProtocol::admit(session, input, 60000) != Admission::Ignore) {
                throw std::runtime_error("gateway acknowledged or resubmitted a record that is still being committed");
            }
            GatewayProtocol::commitTelemetry(session, record->record_id(), 61000);
            if (GatewayProtocol::admit(session, input, 61999) != Admission::Ignore ||
                GatewayProtocol::admit(session, input, 62000) != Admission::Acknowledge ||
                GatewayProtocol::admit(session, input, 62999) != Admission::Ignore) {
                throw std::runtime_error("gateway telemetry retry acknowledgement semantics changed");
            }
            {
                // 在途记录不受确认回执数量限制，淘汰只发生在已提交的记录上。
                auto crowded = session;
                service::edge::pb::Envelope next;
                auto* identity = next.mutable_telemetry_batch()->add_records();
                const auto admit = [&](std::size_t index) {
                    std::string id(16, '\x05');
                    id[0] = static_cast<char>(index >> 8U);
                    id[1] = static_cast<char>(index);
                    identity->set_record_id(id);
                    return GatewayProtocol::admit(crowded, next, 100000);
                };
                for (std::size_t index = 0; index < 256; ++index) {
                    if (admit(index) != Admission::Process) {
                        throw std::runtime_error("gateway confused distinct telemetry records");
                    }
                }
                for (std::size_t index = 0; index < 255; ++index) {
                    (void)admit(index);
                    GatewayProtocol::commitTelemetry(crowded, std::string(identity->record_id()), 100000);
                }
                if (crowded.telemetryReceipts.size() != GatewayProtocol::kTelemetryReceipts + 1 || admit(255) != Admission::Ignore ||
                    admit(254) != Admission::Ignore || admit(0) != Admission::Process) {
                    throw std::runtime_error("gateway evicted an uncommitted telemetry record");
                }
            }
            service::edge::pb::Envelope reply;
            if (!service::edge::gateway::GatewayProtocol::acknowledgePayload(session, input, reply, 3000) ||
                reply.telemetry_ack().accepted_record_ids_size() != 1 ||
                reply.telemetry_ack().accepted_record_ids(0) != record->record_id()) {
                throw std::runtime_error("gateway lost the telemetry acknowledgement record identity");
            }
            service::edge::gateway::GatewayProtocol::stampEnvelope(
                session,
                reply,
                "00000000-0000-7000-8000-000000000003",
                3000
            );
            service::edge::gateway::GatewayProtocol::enqueue(session, reply);
            service::edge::pb::Envelope decoded;
            if (session.outbound.size() != 1 ||
                !service::edge::protocol::decode(session.outbound.front().wire, decoded) ||
                decoded.session_epoch() != 42 || decoded.sequence() != 1 ||
                decoded.protocol_version() != 6 || decoded.created_at_ms() != 3000 ||
                decoded.telemetry_ack().accepted_record_ids(0) != std::string(16, '\x04')) {
                throw std::runtime_error("gateway changed acknowledgement wire/session binding");
            }
            input.Clear();
            input.mutable_capability_report();
            reply.Clear();
            if (service::edge::gateway::GatewayProtocol::acknowledgePayload(session, input, reply, 4000) ||
                !session.capabilitySeen || session.outboundSequence != 1) {
                throw std::runtime_error("capability reporting consumed an acknowledgement sequence");
            }
            input.mutable_ping()->set_nonce(0);
            if (!service::edge::gateway::GatewayProtocol::acknowledgePayload(session, input, reply, 4000) ||
                !reply.has_pong() || reply.pong().nonce() != 0) {
                throw std::runtime_error("gateway no longer acknowledges legacy zero-nonce terminal pings");
            }
            input.mutable_hello()->set_supports_raw_telemetry(true);
            reply.Clear();
            service::edge::gateway::GatewayProtocol::helloAcknowledgement(session, input, reply, 5000);
            if (reply.hello_ack().heartbeat_interval_sec() != 900 ||
                !reply.hello_ack().raw_telemetry() || reply.hello_ack().negotiated_protocol_version() != 6 ||
                reply.hello_ack().session_epoch() != 42 ||
                reply.hello_ack().max_message_size() != service::message::edge::kMaxMessageSize) {
                throw std::runtime_error("gateway changed the deployed hello acknowledgement contract");
            }
            input.mutable_hello()->set_supports_external_io(true);
            input.mutable_hello()->set_supports_node_io(true);
            reply.Clear();
            service::edge::gateway::GatewayProtocol::helloAcknowledgement(session, input, reply, 5000);
            if (reply.hello_ack().external_io() || reply.hello_ack().node_io()) {
                throw std::runtime_error("gateway enabled the old external IO wire format");
            }
            input.mutable_hello()->set_supports_external_io_milliamps(true);
            reply.Clear();
            service::edge::gateway::GatewayProtocol::helloAcknowledgement(session, input, reply, 5000);
            if (!reply.hello_ack().external_io() || !reply.hello_ack().node_io()) {
                throw std::runtime_error("gateway failed to negotiate mA external IO");
            }
        }
        service::edge::pb::CommandRequest capableCommand;
        capableCommand.set_timeout_ms(5000);
        constexpr std::int64_t persistedDeadlineMs = 1780000000123;
        service::edge::gateway::GatewayProcessor::applyCommandDeadline(
            capableCommand,
            persistedDeadlineMs
        );
        if (!capableCommand.has_start_before_ms() ||
            capableCommand.start_before_ms() != persistedDeadlineMs ||
            capableCommand.timeout_ms() != 5000) {
            throw std::runtime_error("negotiated command deadline did not preserve the persisted millisecond value");
        }
        bool rejectedPrepopulatedField = false;
        try {
            service::edge::gateway::GatewayProcessor::applyCommandDeadline(
                capableCommand,
                persistedDeadlineMs
            );
        } catch (const std::invalid_argument&) {
            rejectedPrepopulatedField = true;
        }
        if (!rejectedPrepopulatedField) {
            throw std::runtime_error("gateway accepted a pre-populated command start deadline");
        }
        bool rejectedMissingDeadline = false;
        try {
            service::edge::pb::CommandRequest invalidCommand;
            service::edge::gateway::GatewayProcessor::applyCommandDeadline(
                invalidCommand,
                std::nullopt
            );
        } catch (const std::invalid_argument&) {
            rejectedMissingDeadline = true;
        }
        if (!rejectedMissingDeadline) {
            throw std::runtime_error("negotiated command deadline silently proceeded without its database value");
        }
        {
            constexpr std::string_view nodeId = "00000000-0000-4000-8000-0000000000aa";
            const auto statement = test::compileDatabaseStatement([nodeId](auto& database) {
                return service::edge_node::pendingEnrollmentRemoval(database.template repository<service::entities::EdgeNodeEntity>(), nodeId);
            });
            const auto& sql = statement.sql;
            const auto where = sql.find("WHERE");
            if (sql.find("DELETE FROM") == std::string::npos || sql.find("edge_node") == std::string::npos) {
                throw std::runtime_error("pending enrollment removal is not a DELETE on edge_node");
            }
            if (where == std::string::npos || sql.find("enrollment_status", where) == std::string::npos ||
                statement.parameterCount != 2 ||
                sql.find(" AND ", where) == std::string::npos) {
                throw std::runtime_error("pending enrollment removal does not restrict deletion to the pending node");
            }
        }
        {
            namespace debug = service::edge_node::debug;
            debug::ReplyEnvelope previous;
            previous.set<"id">("session");
            const ruvia::json_value null;
            if (debug::matchesReply(previous, null)) {
                throw std::runtime_error("first null reply would be suppressed");
            }
            previous.set<"data">(ruvia::json_value{});
            if (!debug::matchesReply(previous, null) || ruvia::to_json(previous) != R"({"id":"session","data":null})") {
                throw std::runtime_error("empty debug result lost its explicit null");
            }
            previous.set<"data">(ruvia::json_value::parse(R"({"cursor":4,"events":[]})").value());
            const auto same = ruvia::json_value::parse(R"({"cursor":4,"events":[]})").value();
            const auto changed = ruvia::json_value::parse(R"({"cursor":5,"events":[]})").value();
            if (!debug::matchesReply(previous, same) || debug::matchesReply(previous, changed) || debug::matchesReply(previous, null)) {
                throw std::runtime_error("debug subscription failed to distinguish a changed cursor from a repeated snapshot");
            }
        }
        {
            const service::edge_node::LogsQuery defaultQuery;
            if (service::edge_node::LogService::resolveLogsLimit(defaultQuery) != service::edge_node::kDefaultLogsLimit) {
                throw std::runtime_error("default-constructed LogsQuery did not resolve to the default log limit");
            }
            service::edge_node::LogsQuery explicitQuery;
            explicitQuery.set<"limit">(12);
            if (service::edge_node::LogService::resolveLogsLimit(explicitQuery) != 12) {
                throw std::runtime_error("explicit LogsQuery limit was ignored");
            }
        }
        {
            using service::edge::gateway::GatewayProtocol;
            if (GatewayProtocol::commandInFlightTimeout(0) != std::chrono::milliseconds(7000) ||
                GatewayProtocol::commandInFlightTimeout(500) != std::chrono::milliseconds(3000) ||
                GatewayProtocol::commandInFlightTimeout(5000) != std::chrono::milliseconds(7000) ||
                GatewayProtocol::commandInFlightTimeout(60000) != std::chrono::milliseconds(17000)) {
                throw std::runtime_error("edge in-flight command timeout clamping changed");
            }
            const std::string commandId(16, '\x09');
            service::edge::pb::Envelope resultEnvelope;
            auto* result = resultEnvelope.mutable_command_result();
            result->set_command_id(commandId);
            result->set_state(service::edge::pb::COMMAND_STATE_RUNNING);
            if (GatewayProtocol::completesInFlightCommand(resultEnvelope, commandId)) {
                throw std::runtime_error("non-terminal command result released the in-flight command slot");
            }
            result->set_state(service::edge::pb::COMMAND_STATE_SUCCEEDED);
            if (!GatewayProtocol::completesInFlightCommand(resultEnvelope, commandId) ||
                GatewayProtocol::completesInFlightCommand(resultEnvelope, std::string(16, '\x0a'))) {
                throw std::runtime_error("terminal command result failed to match its in-flight command id");
            }
        }
        std::cout << "edge service tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "edge service test failed: " << error.what() << '\n';
        return 1;
    }
}
