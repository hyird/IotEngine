#include <iostream>

#include "service/common/types/timestamp.h"
#include "service/features/collector/collector.processor.h"
#include "service/features/collector/mqtt/mqtt.protocol.h"

using namespace service::collector;

namespace {
void require(bool value, const char* message) {
    if (!value) {
        throw std::runtime_error(message);
    }
}

using JsonFields = ruvia::model_map<ruvia::json_value>;

std::optional<ruvia::json_value> jsonField(const ruvia::json_value_view& root, std::string_view path) {
    std::optional<ruvia::json_value> result;
    service::utils::visitJsonField(root, path, [&](const ruvia::json_value_view& value) {
        result = value.get<ruvia::json_value>();
    });
    return result;
}

RUVIA_MODEL(DeviceReplyResult, RUVIA_REQUIRED_FIELD(code, int), RUVIA_REQUIRED_FIELD(response_hex, ruvia::model_string, RUVIA_NULLABLE));
RUVIA_MODEL(DeviceReply, RUVIA_REQUIRED_FIELD(id, ruvia::json_value), RUVIA_REQUIRED_FIELD(route, ruvia::model_string), RUVIA_REQUIRED_FIELD(operation, ruvia::model_string), RUVIA_REQUIRED_FIELD(result, DeviceReplyResult));

std::unique_ptr<ProtocolSession> userSession(const std::shared_ptr<RuntimeSnapshot>& snapshot) {
    for (auto& device : snapshot->devices) {
        auto config = ruvia::parse_json<JsonFields>(device.calculationConfig).value();
        if (!config.contains("identityProperty")) {
            config.insert_or_assign("identityProperty", ruvia::json_value::from("serial"));
        }
        if (device.calculationConfig.find("$point:请求编号") != std::string::npos && std::none_of(device.elements.begin(), device.elements.end(), [](const auto& point) {
                return point.id == "request";
            })) {
            device.elements.push_back({ .id = "request", .name = "请求编号", .dataType = "DOUBLE", .writable = true });
            auto points = config.at("points").get<ruvia::model_array<mqtt::Point>>().value();
            points.emplace_back().set<"id">("request").set<"name">("请求编号").set<"field">("").set<"dataType">("DOUBLE").set<"writable">(true);
            config.insert_or_assign("points", ruvia::json_value::from(points));
        }
        device.calculationConfig = ruvia::to_json(config);
        auto properties = ruvia::parse_json<JsonFields>(device.parameters).value();
        properties.insert_or_assign("serial", ruvia::json_value::from(device.code));
        properties.insert_or_assign("uuid", ruvia::json_value::from(device.id));
        device.parameters = ruvia::to_json(properties);
    }
    return mqtt::Factory{}.createSession(snapshot->links.front(), "connection", "broker", snapshot);
}

struct Fixture {
    std::shared_ptr<RuntimeSnapshot> snapshot = std::make_shared<RuntimeSnapshot>();
    std::unique_ptr<ProtocolSession> session;
    unsigned packetSequence = 0;
    unsigned requestSequence = 1000;

    explicit Fixture(bool shared = false) {
        LinkDefinition link{ .id = "link", .mode = "TCP Client", .protocol = "MQTT", .status = "enabled" };
        link.targets.push_back({ .id = "broker", .ip = "127.0.0.1", .port = 1883, .status = "enabled", .mqttConfig = R"({"clientId":"platform-test","keepAliveSeconds":60})" });
        snapshot->links.push_back(link);
        for (int i = 0; i < (shared ? 2 : 1); ++i) {
            DeviceDefinition device{ .calculationConfig = R"({"topic":"devices", "deviceCodeField":"deviceCode", "commandTopic":"commands","qos":2,"points":[{"id":"temperature","name":"温度","field":"temperature","dataType":"DOUBLE"}]})",
                                     .id = std::to_string(i),
                                     .code = std::to_string(i),
                                     .linkId = "link",
                                     .targetId = "broker",
                                     .protocol = "MQTT" };
            if (!shared) {
                device.calculationConfig = R"({"topic":"devices/0","commandTopic":"commands/0","qos":2,"points":[{"id":"temperature","name":"温度","field":"temperature","dataType":"DOUBLE"}]})";
            }
            device.elements.push_back({ .id = "temperature", .name = "温度", .dataType = "DOUBLE", .mqttField = "temperature", .writable = true });
            snapshot->devices.push_back(std::move(device));
        }
        session = userSession(snapshot);
    }

    std::vector<ProtocolAction> receive(const mqtt::Bytes& bytes) {
        const auto id = "packet-" + std::to_string(++packetSequence);
        return session->consume({ .messageId = id, .connectionId = "connection", .receivedAtMs = 1000, .bytes = bytes });
    }

    std::vector<ProtocolAction> execute(ProtocolCommand command) {
        if (snapshot->devices.front().calculationConfig.find("$point:请求编号") != std::string::npos && std::none_of(command.elements.begin(), command.elements.end(), [](const auto& point) {
                return point.elementId == "request";
            })) {
            command.elements.push_back({ "request", std::to_string(++requestSequence) });
        }
        return dynamic_cast<CommandCapabilitySession*>(session.get())->execute(std::move(command));
    }

    void start() {
        const auto connect = session->connected();
        require(connect.front().bytes == mqtt::Bytes({ 0x10, 25, 0, 4, 'M', 'Q', 'T', 'T', 4, 0, 0, 60, 0, 13, 'p', 'l', 'a', 't', 'f', 'o', 'r', 'm', '-', 't', 'e', 's', 't' }), "CONNECT golden frame mismatch");
        const auto subscribe = receive({ 0x20, 2, 0, 0 });
        require(subscribe.front().bytes.front() == 0x82, "missing SUBSCRIBE");
        const auto suback = receive({ 0x90, 3, 0, 1, 2 });
        require(!suback.empty() && suback.front().kind == ProtocolActionKind::CancelDeadline, "SUBACK rejected");
    }
};

mqtt::Bytes publication(std::string_view topic, std::string_view payload, unsigned qos, std::uint16_t id = 7, bool duplicate = false) {
    mqtt::Bytes body;
    mqtt::text(body, topic);
    if (qos) {
        mqtt::word(body, id);
    }
    body.insert(body.end(), payload.begin(), payload.end());
    return mqtt::packet(0x30 | (qos << 1) | (duplicate ? 8 : 0), body);
}

void testConflictingSnapshot() {
    Fixture fixture(true);
    SnapshotStore store(1);
    unsigned changes = 0;
    store.setNotify([&] {
        ++changes;
    });
    store.publish(*fixture.snapshot);
    const auto live = store.current();
    fixture.session = mqtt::Factory{}.createSession(live->links.front(), "connection", "broker", live);
    fixture.start();

    auto candidate = *live;
    const auto reject = [&] {
        try {
            store.publish(candidate);
            throw std::runtime_error("conflicting MQTT identity replaced a live snapshot");
        } catch (const std::invalid_argument&) {
            require(store.current() == live && changes == 0, "rejected MQTT target notified readers or changed the snapshot");
        }
    };
    candidate.devices.back().calculationConfig = R"({"identityProperty":"serial","topic":"devices","points":[{"id":"temperature","name":"温度","field":"temperature","dataType":"DOUBLE"}]})";
    reject();
    candidate.devices.back().calculationConfig = live->devices.back().calculationConfig;
    candidate.devices.back().parameters = candidate.devices.front().parameters;
    reject();
    const auto report = fixture.receive(publication("devices", R"({"deviceCode":"1","temperature":8})", 1));
    require(report.size() == 2 && report.front().deviceId == "1", "conflicting candidate interrupted the old MQTT route");
    const auto ack = fixture.session->parsedPublished(report.front().publicationToken);
    require(ack.size() == 1 && ack.front().bytes == mqtt::acknowledgement(0x40, 7), "old MQTT session did not acknowledge its committed sample");

    candidate.links.front().targets.push_back({ .id = "other", .ip = "127.0.0.1", .port = 1883, .status = "enabled", .mqttConfig = R"({"clientId":"other"})" });
    candidate.devices.back().targetId = "other";
    store.publish(std::move(candidate));
    require(changes == 1 && store.current()->devices.back().targetId == "other", "independent MQTT targets shared an identity namespace");
}

void testFramingAndRouting() {
    Fixture fixture(true);
    fixture.start();
    const auto packet = publication("devices", R"({"deviceCode":"1","temperature":23.5})", 1);
    std::vector<ProtocolAction> actions;
    for (const auto byte : packet) {
        const auto next = fixture.receive({ byte });
        actions.insert(actions.end(), next.begin(), next.end());
    }
    require(actions.size() == 2 && actions.front().kind == ProtocolActionKind::PublishParsed && actions.front().deviceId == "1", "shared topic routing failed");
    require(ruvia::to_json(*actions.front().parsed.report).find("23.5") != std::string::npos, "mapped value lost");
    require(fixture.receive(publication("devices", R"({"deviceCode":"1","temperature":23.5})", 1, 7, true)).empty(), "pending QoS1 duplicate was published");
    const auto ack = fixture.session->parsedPublished(actions.front().publicationToken);
    require(ack.size() == 1 && ack.front().bytes == mqtt::Bytes({ 0x40, 2, 0, 7 }), "PUBACK before/after publication incorrect");
    require(fixture.receive(publication("devices", R"({"deviceCode":"unknown","temperature":25})", 1, 8)).front().bytes == mqtt::Bytes({ 0x40, 2, 0, 8 }), "unknown device not acknowledged");
    auto coalesced = publication("devices", R"({"deviceCode":"0","temperature":10})", 0);
    const auto second = publication("devices", R"({"deviceCode":"1","temperature":11})", 0);
    coalesced.insert(coalesced.end(), second.begin(), second.end());
    require(fixture.receive(coalesced).size() == 4, "coalesced publications lost");
}

void testQos2AndCommand() {
    Fixture fixture;
    fixture.start();
    const auto packet = publication("devices/0", R"({"temperature":8})", 2);
    require(fixture.receive(packet).front().bytes == mqtt::Bytes({ 0x50, 2, 0, 7 }), "QoS2 missing PUBREC");
    const auto released = fixture.receive({ 0x62, 2, 0, 7 });
    require(released.front().kind == ProtocolActionKind::PublishParsed, "QoS2 publication missing");
    require(fixture.receive({ 0x62, 2, 0, 7 }).empty(), "QoS2 duplicate release republished");
    require(fixture.session->parsedPublished(released.front().publicationToken).front().bytes == mqtt::Bytes({ 0x70, 2, 0, 7 }), "QoS2 missing PUBCOMP");
    require(fixture.receive({ 0x62, 2, 0, 7 }).front().bytes == mqtt::Bytes({ 0x70, 2, 0, 7 }), "completed QoS2 release not acknowledged");
    const auto command = dynamic_cast<CommandCapabilitySession*>(fixture.session.get())->execute({ .id = "command", .deviceId = "0", .elements = { { "temperature", "12.5" } } });
    require(command.front().bytes.front() == 0x34, "outbound QoS2 missing PUBLISH");
    require(fixture.receive({ 0x50, 2, 0, 2 }).front().bytes == mqtt::Bytes({ 0x62, 2, 0, 2 }), "outbound QoS2 missing PUBREL");
    const auto complete = fixture.receive({ 0x70, 2, 0, 2 });
    require(complete.back().kind == ProtocolActionKind::CompleteCommand, "outbound QoS2 did not complete");
}

void testPersistentSession() {
    Fixture first;
    first.start();
    auto& session = dynamic_cast<mqtt::Session&>(*first.session);
    const auto incoming = publication("devices/0", R"({"temperature":15})", 1, 9);
    const auto original = first.receive(incoming);
    require(first.receive(publication("devices/0", R"({"temperature":10})", 2)).front().bytes == mqtt::acknowledgement(0x50, 7), "missing initial PUBREC");
    const auto command = first.execute({ .id = "outgoing", .deviceId = "0", .elements = { { "temperature", "1" } } });
    require(command.front().bytes.front() == 0x34 && first.receive({ 0x50, 2, 0, 2 }).front().bytes == mqtt::acknowledgement(0x62, 2), "missing initial PUBREL");
    const auto journal = session.takeChanges().fields;
    first.session.reset();

    Fixture next;
    auto& resumed = dynamic_cast<mqtt::Session&>(*next.session);
    require(!resumed.restore(journal), "same target retired its own session");
    (void)resumed.connected();
    const auto handshake = next.receive({ 0x20, 2, 1, 0 });
    require(handshake.front().bytes == mqtt::acknowledgement(0x62, 2) && std::ranges::count(handshake, ProtocolActionKind::Send, &ProtocolAction::kind) == 1, "recovery should only repeat PUBREL");
    const auto recovery = std::ranges::find(handshake, ProtocolActionKind::ScheduleDeadline, &ProtocolAction::kind);
    require(recovery != handshake.end() && recovery->deadlineAfter.count() > 0, "recovered PUBREL has no response deadline");
    const auto finished = next.receive({ 0x70, 2, 0, 2 });
    require(finished.size() == 1 && finished.front().kind == ProtocolActionKind::CancelDeadline && finished.front().deadlineToken == recovery->deadlineToken && resumed.deadline(recovery->deadlineToken).empty(), "old PUBCOMP resolved a new command or left a recovery deadline active");
    auto duplicate = incoming;
    duplicate[0] |= 8;
    const auto retry = next.receive(duplicate);
    require(retry.size() == 2 && retry[0].parsed.acquisitionId == original[0].parsed.acquisitionId, "lost identity of partially committed publish");
    require(resumed.parsedPublished(retry[0].publicationToken).front().bytes == mqtt::acknowledgement(0x40, 9), "retry did not finish");
    require(next.receive(duplicate).front().bytes == mqtt::acknowledgement(0x40, 9), "completed DUP was republished");
    const auto reused = next.receive(incoming);
    require(reused.size() == 2 && reused.front().parsed.acquisitionId != original.front().parsed.acquisitionId, "new publication reusing a packet ID was suppressed");
    const auto release = next.receive({ 0x62, 2, 0, 7 });
    require(release.size() == 2 && ruvia::to_json(*release.front().parsed.report).find("10") != std::string::npos, "restart lost the QoS 2 payload");

    Fixture lost;
    require(!dynamic_cast<mqtt::Session&>(*lost.session).restore(journal), "unexpected MQTT binding mismatch");
    (void)lost.session->connected();
    require(lost.receive({ 0x20, 2, 0, 0 }).front().bytes.front() == 0x82, "new broker session did not resubscribe");
    require(lost.receive({ 0x62, 2, 0, 7 }).front().bytes == mqtt::acknowledgement(0x70, 7), "stale release replayed a previous session");
    require(lost.receive({ 0x90, 3, 0, 1, 0 }).back().kind == ProtocolActionKind::Close, "accepted QoS 0 subscription");

    Fixture replacement;
    replacement.snapshot->links.front().id = "another-link";
    replacement.snapshot->devices.front().linkId = "another-link";
    replacement.session = userSession(replacement.snapshot);
    auto& reassigned = dynamic_cast<mqtt::Session&>(*replacement.session);
    require(reassigned.restore(journal) && reassigned.connected().front().bytes.at(9) == 2, "reassigned target inherited another link's offline queue");
    require(replacement.receive({ 0x20, 2, 0, 0 }).front().kind == ProtocolActionKind::Close && reassigned.takeChanges().reset, "retired session accepted traffic");
}

void testRecoveryTimeout() {
    Fixture fixture;
    auto& session = dynamic_cast<mqtt::Session&>(*fixture.session);
    mqtt::SessionFields journal{ { "binding", "link:broker" }, { "t:devices/0", "2" }, { "s7", "1" }, { "s8", "1" } };
    require(!session.restore(journal), "recovery retired a live binding");
    (void)session.connected();
    const auto actions = fixture.receive({ 0x20, 2, 1, 0 });
    require(actions.size() >= 3 && actions[0].bytes == mqtt::acknowledgement(0x62, 7) && actions[1].bytes == mqtt::acknowledgement(0x62, 8) && std::ranges::count(actions, ProtocolActionKind::Send, &ProtocolAction::kind) == 2, "recovery replayed a command or omitted PUBREL");
    const auto due = std::ranges::find(actions, ProtocolActionKind::ScheduleDeadline, &ProtocolAction::kind);
    require(due != actions.end() && due->deadlineAfter.count() > 0, "recovery did not arm a handshake deadline");
    require(fixture.receive(mqtt::acknowledgement(0x70, 7)).empty(), "first PUBCOMP cancelled recovery of another command");
    const auto duplicate = fixture.receive(mqtt::acknowledgement(0x50, 8));
    require(duplicate.size() == 1 && duplicate.front().bytes == mqtt::acknowledgement(0x62, 8), "duplicate PUBREC replayed the payload or postponed the deadline");
    const auto expired = session.deadline(due->deadlineToken);
    require(!expired.empty() && expired.back().kind == ProtocolActionKind::Close && std::ranges::all_of(expired, [](const auto& action) {
        return action.kind == ProtocolActionKind::Close || action.kind == ProtocolActionKind::CancelDeadline;
    }),
            "missing PUBCOMP retained capacity or retried a physical command");
    const auto changes = session.takeChanges();
    require(!changes.reset && changes.fields.at("s7").empty() && !changes.fields.contains("s8"), "timeout discarded the unfinished handshake");
    journal.erase("s7");
    Fixture retry;
    require(!dynamic_cast<mqtt::Session&>(*retry.session).restore(std::move(journal)), "reconnect retired the recovery journal");
    (void)retry.session->connected();
    const auto resumed = retry.receive({ 0x20, 2, 1, 0 });
    require(resumed.front().bytes == mqtt::acknowledgement(0x62, 8) && std::ranges::count(resumed, ProtocolActionKind::Send, &ProtocolAction::kind) == 1, "reconnect did not resume only the outstanding PUBREL");
}

void testCheckpointBoundaries() {
    Fixture fixture;
    fixture.start();
    auto& session = dynamic_cast<mqtt::Session&>(*fixture.session);
    const auto initial = session.takeChanges();
    require(initial.reset && !session.hasChanges(), "initial MQTT session not checkpointed");
    (void)fixture.receive({ 0xd0, 0 });
    (void)fixture.receive(publication("devices/0", R"({"temperature":1})", 0));
    require(!session.hasChanges(), "ordinary keepalive or QoS 0 dirtied the journal");

    auto input = publication("devices/0", R"({"temperature":11})", 1, 7);
    const auto second = publication("devices/0", R"({"temperature":12})", 2, 8);
    input.insert(input.end(), second.begin(), second.end());
    const auto actions = fixture.receive(input);
    require(actions.size() == 3 && actions.back().bytes == mqtt::acknowledgement(0x50, 8), "mixed PUBLISH did not defer PUBACK");
    const auto pending = session.takeChanges();
    require(!pending.reset && pending.fields.size() == 2 && pending.fields.contains("d7") && pending.fields.contains("r8"), "pre-publication checkpoint lost a delivery");
    require(fixture.receive(publication("devices/0", R"({"temperature":11})", 1, 7, true)).empty(), "in-flight DUP was republished");
    require(fixture.receive(publication("devices/0", R"({"temperature":12})", 2, 8, true)).front().bytes == mqtt::acknowledgement(0x50, 8), "DUP lost PUBREC");
    const auto released = fixture.receive(mqtt::acknowledgement(0x62, 8));
    require(!session.hasChanges(), "DUP or PUBREL rewrote the recovery record");
    require(session.parsedPublished(released.front().publicationToken).empty() && !session.hasChanges(), "later QoS 2 commit overtook the first PUBACK");
    const auto replies = session.parsedPublished(actions.front().publicationToken);
    require(replies.size() == 2 && replies[0].bytes == mqtt::acknowledgement(0x40, 7) && replies[1].bytes == mqtt::acknowledgement(0x70, 8), "MQTT commits lost order");
    const auto completed = session.takeChanges();
    require(completed.fields.size() == 2 && completed.fields.at("r8").empty(), "QoS 2 cleanup did not join completed QoS 1");

    auto journal = initial.fields;
    journal["d7"] = completed.fields.at("d7");
    Fixture resumed;
    auto& restored = dynamic_cast<mqtt::Session&>(*resumed.session);
    require(!restored.restore(std::move(journal)), "unexpected session retirement");
    (void)restored.connected();
    (void)resumed.receive({ 0x20, 2, 1, 0 });
    (void)restored.takeChanges();
    require(resumed.receive(publication("devices/0", R"({"temperature":11})", 1, 7, true)).front().bytes == mqtt::acknowledgement(0x40, 7), "lost PUBACK caused a second publication after reconnect");
    require(resumed.receive(mqtt::acknowledgement(0x62, 8)).front().bytes == mqtt::acknowledgement(0x70, 8) && !restored.hasChanges(), "lost PUBCOMP dirtied the journal");
}

void testDataTimeSelection() {
    for (const bool payloadTime : { true, false }) {
        Fixture fixture;
        auto& device = fixture.snapshot->devices.front();
        const auto report = payloadTime ? R"({"temperature":"$point:温度","clock":"$time"})" : R"({"temperature":"$point:温度","clock":0})";
        auto config = ruvia::parse_json<mqtt::Config>(device.calculationConfig).value();
        config.set<"timeFormat">("unix_s").set<"timeSource">(payloadTime ? "payload" : "received").set<"reportTemplate">(report);
        device.calculationConfig = ruvia::to_json(config);
        fixture.session = userSession(fixture.snapshot);
        fixture.start();
        const auto actions = fixture.receive(publication("devices/0", R"({"temperature":8,"clock":1767225600})", 0));
        require(actions.size() == 2 && actions.front().kind == ProtocolActionKind::PublishParsed, "timed report was not published");
        require(actions.front().parsed.observedAtMs == (payloadTime ? 1767225600000LL : 1000LL), "data time selection did not control telemetry timestamp");
        require(actions.front().parsed.occurredAtMs == 1000, "data time changed reception timestamp");
    }
}

void testIsoReportTime() {
    Fixture fixture;
    auto& device = fixture.snapshot->devices.front();
    device.timezone = "+08:00";
    auto config = ruvia::parse_json<mqtt::Config>(device.calculationConfig).value();
    config.set<"timeFormat">("iso8601").set<"timeSource">("payload").set<"reportTemplate">(R"({"temperature":"$point:温度","clock":"$time"})");
    device.calculationConfig = ruvia::to_json(config);
    fixture.session = userSession(fixture.snapshot);
    fixture.start();
    const auto batch = fixture.receive(publication("devices/0", R"([
        {"temperature":1,"clock":"2026-01-01 08:00:00.1239999"},
        {"temperature":2,"clock":"2026-01-01T08:00:00.4+08"},
        {"temperature":3,"clock":"2025-12-31T20:30:00.05-0330"},
        {"temperature":4,"clock":"2026-01-01T00:00:00.999Z"},
        {"temperature":5,"clock":"9999-12-31T23:59:59.999999Z"},
        {"temperature":6,"clock":"1969-12-31T23:59:59.999999Z"},
        {"temperature":7,"clock":"9999-12-31T23:59:59-00:01"}
    ])",
                                                   0));
    require(batch.size() == 10, "invalid or out-of-range ISO times were published");
    require(batch[0].parsed.observedAtMs == 1767225600123LL && batch[2].parsed.observedAtMs == 1767225600400LL && batch[4].parsed.observedAtMs == 1767225600050LL && batch[6].parsed.observedAtMs == 1767225600999LL && batch[8].parsed.observedAtMs == 253402300799999LL, "ISO report lost precision, ignored a zone or overflowed the host clock");
    for (const auto bad : { "2026-02-29T08:00:00Z", "2026-01-01T08:00:00.", "2026-01-01T08:00:00+08:", "2026-01-01T08:00:00+0x", "2026-01-01T08:00:00+080x", "2026-01-01T08:00:00+08:0x", "2026-01-01T08:00:00+08:60", "2026-01-01T08:00:00Zjunk", "2026-01-01T-1:00:00Z" }) {
        require(!service::utils::payloadTimestamp(std::string(bad), "iso8601", "+08:00"), "partial ISO field accepted");
    }
    require(!service::utils::payloadTimestamp(std::string("2026-01-01T08:00:00"), "iso8601", "+-1:00"), "signed device zone hour accepted");
    require(service::common::canonicalUtcTimestamp("2026-01-01 08:00:00.999+0800") == "2026-01-01T00:00:00Z", "public timestamp must omit fractions");
}

void testFailuresAndKeepAlive() {
    Fixture fixture;
    fixture.start();
    const auto ping = dynamic_cast<DeadlineCapabilitySession*>(fixture.session.get())->deadline(2);
    require(ping.front().bytes == mqtt::Bytes({ 0xc0, 0 }), "missing keep alive PINGREQ");
    require(fixture.receive({ 0xd0, 0 }).size() == 2, "PINGRESP did not rearm keep alive");
    require(dynamic_cast<DeadlineCapabilitySession*>(fixture.session.get())->deadline(3).back().kind == ProtocolActionKind::Close, "ping timeout did not close");
    for (const mqtt::Bytes malformed : { mqtt::Bytes{ 0x20, 2, 0, 5 }, mqtt::Bytes{ 0x21, 2, 0, 0 }, mqtt::Bytes{ 0x20, 0xff, 0xff, 0xff, 0xff } }) {
        Fixture rejected;
        (void)rejected.session->connected();
        require(rejected.receive(malformed).back().kind == ProtocolActionKind::Close, "malformed MQTT accepted");
    }
    require(!mqtt::validText(std::string("a\0b", 3)) && !mqtt::validText("\xed\xa0\x80"), "invalid UTF-8 accepted");
    const auto longText = std::string(65531, 'a') + "\xf0\x90\x80\x80"
                                                    "b";
    require(mqtt::validText(std::string_view(longText).substr(0, 65535)) && !mqtt::validText(longText), "MQTT text limit must count encoded bytes");
    const std::string_view truncated = "中\xf0\x9f\x8c";
    require(!mqtt::validText(truncated), "MQTT accepted truncated UTF-8");
    require(mqtt::Factory{}.packetForLogging({ mqtt::Bytes{ 0x10, 3, 'x', 'y', 'z' } }) == mqtt::Bytes({ 0x10, 0 }), "CONNECT credentials leaked");
}

void testBatchPathsAndRetries() {
    Fixture fixture(true);
    for (auto& device : fixture.snapshot->devices) {
        device.calculationConfig = R"({"topic":"devices","recordsPath":"/payload/devices","deviceCodeField":"/meta/code","commandTopic":"commands","qos":2,"points":[{"id":"temperature","name":"温度","field":"/metrics/temperature","dataType":"DOUBLE"}]})";
        device.elements.front().mqttField = "/metrics/temperature";
    }
    fixture.session = userSession(fixture.snapshot);
    fixture.start();
    const auto bytes = publication("devices", R"({"payload":{"devices":[{"meta":{"code":"0"},"metrics":{"temperature":20}},{"meta":{"code":"1"},"metrics":{"temperature":21}}]}})", 1);
    const ProtocolInput input{ .messageId = "durable-input", .receivedAtMs = 1000, .bytes = bytes };
    const auto actions = fixture.session->consume(input);
    require(actions.size() == 4 && actions[0].deviceId == "0" && actions[2].deviceId == "1", "nested batch route failed");
    require(actions[0].parsed.acquisitionId != actions[2].parsed.acquisitionId, "batch records share a history identity");
    const auto& scope = actions[0].parsed.packetScope;
    require(scope && scope == actions[2].parsed.packetScope && scope->devices.size() == 2 && actions[0].parsed.rawPayloads.front() == actions[2].parsed.rawPayloads.front(), "one PUBLISH did not share its bytes and full device scope");
    const auto unknown = fixture.receive(publication("devices", R"({"payload":{"devices":[{"meta":{"code":"0"},"metrics":{"temperature":20}},{"meta":{"code":"unknown"},"metrics":{"temperature":21}}]}})", 0));
    require(unknown.size() == 2 && unknown.front().parsed.packetScope && unknown.front().parsed.packetScope->devices.empty(), "an unmapped device was exposed in a shared payload");
    require(fixture.session->parsedPublished(actions[0].publicationToken).empty(), "batch acknowledged before all devices were published");
    const auto ack = fixture.session->parsedPublished(actions[2].publicationToken);
    require(ack.front().bytes == mqtt::Bytes({ 0x40, 2, 0, 7 }), "batch did not acknowledge after publication");
    require(fixture.session->parsedPublished(actions[2].publicationToken).front().bytes == ack.front().bytes, "ack publication retry lost acknowledgement");
    const auto next = fixture.receive(publication("devices", R"({"payload":{"devices":[{"meta":{"code":"1"},"metrics":{"temperature":20}},{"meta":{"code":"1"},"metrics":{"temperature":21}}]}})", 1, 8));
    require(next.size() == 4 && next[0].parsed.acquisitionId != next[2].parsed.acquisitionId && ruvia::uuid::try_parse(next[2].parsed.acquisitionId).has_value(), "same-device batch lost an acquisition UUID");
    require(fixture.receive(publication("devices", R"({"payload":{"devices":[]}})", 1, 9)).empty(), "empty MQTT report overtook an earlier uncommitted PUBACK");
    require(fixture.session->parsedPublished(next[2].publicationToken).empty() && fixture.session->parsedPublished(next[2].publicationToken).empty(), "duplicate commit counted twice");
    const auto ordered = fixture.session->parsedPublished(next[0].publicationToken);
    require(ordered.size() == 2 && ordered.front().bytes == mqtt::acknowledgement(0x40, 8) && ordered.back().bytes == mqtt::acknowledgement(0x40, 9), "deferred MQTT confirmations not in PUBLISH order");
    const auto request = dynamic_cast<CommandCapabilitySession*>(fixture.session.get())->execute({ .id = "nested-command", .deviceId = "1", .elements = { { "temperature", "12" } } });
    const std::string encoded(request.front().bytes.begin(), request.front().bytes.end());
    require(encoded.find(R"({"meta":{"code":"1"},"metrics":{"temperature":12}})") != std::string::npos, "command did not encode nested paths");
    Fixture array(true);
    array.start();
    require(array.receive(publication("devices", R"([{"deviceCode":"0","temperature":1},{"deviceCode":"1","temperature":2}])", 0)).size() == 4, "top-level array failed");
    const std::string json = R"({"a/b":{"~name":[false,42]}})";
    const auto object = ruvia::json_value_view::parse(json).value();
    const auto selected = jsonField(object, "/a~1b/~0name/1");
    require(selected && selected->view() == "42", "JSON Pointer escape or index failed");
    const auto rootSelection = jsonField(object, "");
    require(rootSelection && rootSelection->view() == json, "empty selector did not select the root");
    const auto literalRoot = ruvia::json_value_view::parse(R"({"a/b~1~x":"literal","x":1,"\u0078":2})").value();
    const service::utils::PayloadRecord literal(literalRoot);
    require(literal.field("a/b~1~x") == service::utils::PayloadScalar{ std::string("literal") }, "bare key was split or unescaped");
    require(!literal.field("x") && !literal.field("/x"), "ambiguous JSON key matched a single occurrence");
    const auto numbersRoot = ruvia::json_value_view::parse("[0,42]").value();
    const service::utils::PayloadRecord numbers(numbersRoot);
    require(numbers.field("1") == service::utils::PayloadScalar{ 42.0 } && !numbers.field("01") && !numbers.field("2"), "bare array index handling changed");
    const auto nestedRoot = ruvia::json_value_view::parse(R"([{"x":42}])").value();
    const service::utils::PayloadRecord nested(nestedRoot);
    require(!nested.field("0/x") && nested.field("/0/x") == service::utils::PayloadScalar{ 42.0 }, "bare array index accepted a nested path");
    const auto reject = [&](std::string_view path, std::string_view message) {
        try {
            (void)jsonField(object, path);
        } catch (const std::invalid_argument& error) {
            require(message == error.what(), "wrong JSON Pointer error");
            return;
        }
        require(false, "invalid JSON Pointer treated as a missing field");
    };
    reject("/missing/bad~2", "invalid JSON Pointer escape");
    require(!jsonField(object, std::string(32, '/')), "valid missing 32-level path was found");
    reject(std::string(33, '/'), "JSON Pointer exceeds 32 levels");
    const auto retained = [] {
        std::string source = R"({"payload":{"value":"a retained MQTT string longer than small-string storage"}})";
        auto value = jsonField(ruvia::json_value_view::parse(source).value(), "/payload/value");
        std::fill(source.begin(), source.end(), 'x');
        require(value && value->view() == R"("a retained MQTT string longer than small-string storage")", "selected MQTT value still borrows the source payload");
        return value;
    }();
    require(retained && retained->view() == R"("a retained MQTT string longer than small-string storage")", "selected MQTT value did not survive source destruction");
}

void testTextAndBinaryCommands() {
    std::string bytes;
    std::vector<bool> occupied;
    service::utils::writeBinaryPayloadField(bytes, occupied, "1:2:HEX", std::string("0aff"));
    require(bytes == std::string("\0\x0a\xff", 3), "MQTT HEX command did not write bytes at the selected offset");
    const service::utils::PayloadRecord hex(bytes);
    require(hex.field("1:2:HEX") == service::utils::PayloadScalar{ std::string("0AFF") }, "MQTT HEX field did not use uppercase digits");
    for (const bool binary : { false, true }) {
        Fixture fixture;
        auto& device = fixture.snapshot->devices.front();
        device.calculationConfig = binary
            ? R"({"topic":"devices/0","identitySource":"payload","deviceCodeField":"0:4:UTF8","payloadFormat":"binary","recordLength":6,"commandTopic":"commands/0","qos":2,"points":[{"id":"temperature","name":"温度","field":"4:2:UINT:LE","dataType":"DOUBLE"}]})"
            : R"({"topic":"devices/0","identitySource":"payload","deviceCodeField":"0","payloadFormat":"text","delimiter":",","recordDelimiter":";","commandTopic":"commands/0","qos":2,"points":[{"id":"temperature","name":"温度","field":"1","dataType":"DOUBLE"}]})";
        device.elements.front().mqttField = binary ? "4:2:UINT:LE" : "1";
        fixture.session = userSession(fixture.snapshot);
        fixture.start();
        const auto payload = binary ? std::string("0\0\0\0\0\1", 6) : "0,256;unknown,100";
        const auto actions = fixture.receive(publication("devices/0", payload, 0));
        require(actions.size() == 2 && actions.front().kind == ProtocolActionKind::PublishParsed && ruvia::to_json(*actions.front().parsed.report).find("256") != std::string::npos, "configured text/binary report failed");
        const auto command = dynamic_cast<CommandCapabilitySession*>(fixture.session.get())->execute({ .id = "encoded-command", .deviceId = "0", .elements = { { "temperature", "15" } } });
        require(command.front().kind == ProtocolActionKind::Send, "configured text/binary command rejected");
        const auto expected = binary ? std::string("0\0\0\0\x0f\0", 6) : "0,15";
        require(command.front().bytes.size() >= expected.size() && std::equal(expected.begin(), expected.end(), command.front().bytes.end() - expected.size(), [](char left, std::uint8_t right) {
                    return static_cast<std::uint8_t>(left) == right;
                }),
                "text/binary command must preserve raw values");
    }
}

std::string publishedPayload(const std::vector<ProtocolAction>& actions) {
    if (actions.empty() || actions.front().kind != ProtocolActionKind::Send) {
        throw std::runtime_error("command did not publish: " + (actions.empty() ? std::string("no actions") : actions.front().reason));
    }
    const auto& bytes = actions.front().bytes;
    require((bytes.front() >> 4) == 3, "command frame is not PUBLISH");
    std::size_t offset = 1;
    while (bytes.at(offset++) & 128) {
    }
    const auto topicLength = (bytes.at(offset) << 8) | bytes.at(offset + 1);
    offset += 2 + topicLength;
    if ((bytes.front() >> 1) & 3) {
        offset += 2;
    }
    return std::string(bytes.begin() + static_cast<std::ptrdiff_t>(offset), bytes.end());
}

void testSparseCommandPaths() {
    Fixture fixture;
    auto& device = fixture.snapshot->devices.front();
    device.elements.front().mqttField = "/values/2/a~1b";
    auto config = ruvia::parse_json<mqtt::Config>(device.calculationConfig).value();
    config.ensure<"points">().front().set<"field">(device.elements.front().mqttField);
    device.calculationConfig = ruvia::to_json(config);
    fixture.session = userSession(fixture.snapshot);
    fixture.start();
    const auto sent = fixture.execute({ .id = "sparse", .deviceId = "0", .elements = { { "temperature", "12.5" } } });
    require(publishedPayload(sent) == R"({"values":[null,null,{"a/b":12.5}]})", "sparse MQTT command shifted an index or lost a JSON pointer escape");
}

void configureNamed(Fixture& fixture, std::string_view commandTemplate) {
    auto& device = fixture.snapshot->devices.front();
    device.code = "device\"\\code";
    auto config = ruvia::parse_json<mqtt::Config>(R"({
        "identityProperty":"serial","topic":"devices/0","commandTopic":"commands/0","qos":2,"identitySource":"payload","deviceCodeField":"/report/code",
        "points":[
            {"id":"temperature","name":"温度","field":"/report/temperature","dataType":"DOUBLE","writable":true},
            {"id":"enabled","name":"开关","field":"/report/enabled","dataType":"BOOL","writable":true},
            {"id":"label","name":"名称","field":"/report/label","dataType":"STRING","writable":true},
            {"id":"mode","name":"模式","field":"/report/mode","dataType":"BOOL","writable":true,"enumValues":[{"input":"ON","output":"true"},{"input":"OFF","output":"false"}]},
            {"id":"other","name":"其他","field":"/report/other","dataType":"DOUBLE","writable":true}
        ]
    })")
                      .value();
    config.set<"commandTemplate">(commandTemplate);
    device.calculationConfig = ruvia::to_json(config);
    device.elements = {
        { .id = "temperature", .name = "温度", .dataType = "DOUBLE", .mqttField = "/report/temperature", .writable = true },
        { .id = "enabled", .name = "开关", .dataType = "BOOL", .mqttField = "/report/enabled", .writable = true },
        { .id = "label", .name = "名称", .dataType = "STRING", .mqttField = "/report/label", .size = 256, .writable = true },
        { .id = "mode", .name = "模式", .dataType = "BOOL", .mqttField = "/report/mode", .writable = true },
        { .id = "other", .name = "其他", .dataType = "DOUBLE", .mqttField = "/report/other", .writable = true }
    };
    fixture.session = userSession(fixture.snapshot);
}

void requireCommandFailure(const std::vector<ProtocolAction>& actions) {
    require(actions.size() == 1 && actions.front().kind == ProtocolActionKind::FailCommand && actions.front().bytes.empty(), "failed command sent an MQTT frame");
}

void testNamedTemplates() {
    constexpr std::string_view templateJson = R"({"device":"$param:serial","set":{"temperature":"$point:温度","enabled":"$point:开关","label":"$point:名称","mode":"$point:模式"},"again":"$point:温度","constant":[7,false,null,"prefix $point:温度"],"$param:serial":"literal"})";
    Fixture fixture;
    configureNamed(fixture, templateJson);
    fixture.start();
    const auto report = fixture.receive(publication("devices/0", R"({"report":{"code":"device\"\\code","temperature":7,"enabled":true,"label":"x","mode":"ON","other":1}})", 0));
    require(report.front().kind == ProtocolActionKind::PublishParsed && ruvia::to_json(*report.front().parsed.report).find("7") != std::string::npos, "named command changed canonical report mapping");
    const std::string label = "quote\" slash\\ line\nnext";
    const auto command = fixture.execute({ .id = "named", .deviceId = "0", .elements = { { "temperature", "15" }, { "enabled", "1" }, { "label", label }, { "mode", "1" } } });
    const auto payload = publishedPayload(command);
    constexpr std::string_view expected = R"({"device":"device\"\\code","set":{"temperature":15,"enabled":true,"label":"quote\" slash\\ line\nnext","mode":"ON"},"again":15,"constant":[7,false,null,"prefix $point:温度"],"$param:serial":"literal"})";
    require(payload == expected, "named template typed raw values, escaping or constants incorrect");
    require(payload.find("\"report\"") == std::string::npos && payload.find("\"other\"") == std::string::npos, "report paths leaked into command");
    const auto partial = publishedPayload(fixture.execute({ .id = "partial", .deviceId = "0", .elements = { { "enabled", "0" } } }));
    require(partial == R"({"device":"device\"\\code","set":{"enabled":false},"constant":[7,false,null,"prefix $point:温度"],"$param:serial":"literal"})", "partial command filled absent fields or unresolved placeholders");
    requireCommandFailure(fixture.execute({ .id = "unrepresented", .deviceId = "0", .elements = { { "other", "1" } } }));
    requireCommandFailure(fixture.execute({ .id = "invalid-value", .deviceId = "0", .elements = { { "enabled", "invalid" } } }));
    fixture.snapshot->devices.front().elements[1].writable = false;
    requireCommandFailure(fixture.execute({ .id = "permission", .deviceId = "0", .elements = { { "enabled", "1" } } }));

    Fixture array;
    configureNamed(array, R"({"set":["$point:温度","$point:开关"]})");
    array.start();
    requireCommandFailure(array.execute({ .id = "missing-slot", .deviceId = "0", .elements = { { "temperature", "15" } } }));
    require(publishedPayload(array.execute({ .id = "all-slots", .deviceId = "0", .elements = { { "temperature", "15" }, { "enabled", "0" } } })) == R"({"set":[15,false]})", "fixed array template shifted slots");

    Fixture legacy;
    configureNamed(legacy, R"({"device":"$param:serial","body":{"report":{"temperature":"$point:温度"}}})");
    legacy.start();
    const auto legacyPayloadText = publishedPayload(legacy.execute({ .id = "legacy", .deviceId = "0", .elements = { { "temperature", "15" } } }));
    const auto legacyPayload = ruvia::json_value_view::parse(legacyPayloadText).value();
    const auto legacyTemperature = jsonField(legacyPayload, "/body/report/temperature");
    require(legacyTemperature && legacyTemperature->view() == "15", "legacy $values API behavior regressed");

    for (const auto invalid : { R"({"x":"$unknown"})", R"({"x":"$time"})", R"({"x":"$point:不存在"})", R"({"x":1,"x":"$point:温度"})", R"(["$point:温度"])" }) {
        bool rejected = false;
        try {
            Fixture bad;
            configureNamed(bad, invalid);
        } catch (const std::invalid_argument&) {
            rejected = true;
        }
        require(rejected, "invalid named template accepted by runtime");
    }
}

void testMultipleMessagesAndRequiredPoints() {
    Fixture fixture;
    auto& device = fixture.snapshot->devices.front();
    device.calculationConfig = R"({"topic":"devices/0","qos":2,"reportTemplate":"{\"temperature\":\"$point:温度\"}","commands":[{"id":"set","name":"设置","topic":"devices/{param:serial}/settings/{point:通道}","template":"{\"action\":\"set\",\"values\":{\"temperature\":\"$point:温度\",\"enabled\":\"$point:开关\"}}","requiredPointIds":["temperature","channel"]},{"id":"switch","name":"切换","topic":"devices/{param:serial}/switch","template":"{\"switch\":\"$point:开关\"}","requiredPointIds":["enabled"]}],"points":[{"id":"temperature","name":"温度","field":"temperature","dataType":"DOUBLE","writable":true},{"id":"enabled","name":"开关","field":"","dataType":"BOOL","writable":true},{"id":"channel","name":"通道","field":"","dataType":"STRING","writable":true}]})";
    device.elements = {
        { .id = "temperature", .name = "温度", .dataType = "DOUBLE", .mqttField = "temperature", .writable = true },
        { .id = "enabled", .name = "开关", .dataType = "BOOL", .writable = true },
        { .id = "channel", .name = "通道", .dataType = "STRING", .size = 256, .writable = true },
    };
    fixture.session = userSession(fixture.snapshot);
    fixture.start();
    const auto selected = fixture.execute({ .id = "set-1", .deviceId = "0", .elements = { { "temperature", "15" }, { "channel", "zone-a" } }, .mqttMessageId = "set" });
    require(publishedPayload(selected) == R"({"action":"set","values":{"temperature":15}})", "optional property was filled or required value not converted");
    const std::string wire(selected.front().bytes.begin(), selected.front().bytes.end());
    require(wire.find("devices/0/settings/zone-a") != std::string::npos, "selected command Topic was not rendered from properties");
    require(publishedPayload(fixture.execute({ .id = "switch-1", .deviceId = "0", .elements = { { "enabled", "0" } }, .mqttMessageId = "switch" })) == R"({"switch":false})", "other message payload was used or false value omitted");
    require(publishedPayload(fixture.execute({ .id = "set-2", .deviceId = "0", .elements = { { "temperature", "0" }, { "enabled", "0" }, { "channel", "zone-b" } }, .mqttMessageId = "set" })) == R"({"action":"set","values":{"temperature":0,"enabled":false}})", "zero or false optional control value was lost");
    for (const auto& command : std::vector<ProtocolCommand>{
             { .id = "missing-choice", .deviceId = "0", .elements = { { "temperature", "15" }, { "channel", "zone-a" } } },
             { .id = "unknown-choice", .deviceId = "0", .elements = { { "enabled", "1" } }, .mqttMessageId = "unknown" },
             { .id = "missing-required", .deviceId = "0", .elements = { { "enabled", "1" }, { "channel", "zone-a" } }, .mqttMessageId = "set" },
             { .id = "missing-topic", .deviceId = "0", .elements = { { "temperature", "15" } }, .mqttMessageId = "set" },
             { .id = "wrong-membership", .deviceId = "0", .elements = { { "temperature", "15" }, { "enabled", "1" } }, .mqttMessageId = "switch" },
             { .id = "blank-required", .deviceId = "0", .elements = { { "temperature", " " }, { "channel", "zone-a" } }, .mqttMessageId = "set" },
             { .id = "topic-injection", .deviceId = "0", .elements = { { "temperature", "15" }, { "channel", "zone/#" } }, .mqttMessageId = "set" },
         }) {
        requireCommandFailure(fixture.execute(command));
    }
    // 准备阶段也必须拒绝缺少必填值，不能仅依靠实际发送阶段。
    bool rejected = false;
    try {
        (void)command::resolve(device, std::vector<CommandElementValue>{ { "enabled", "1" } }, "set");
    } catch (const std::invalid_argument&) {
        rejected = true;
    }
    require(rejected, "command preparation did not enforce required points");
}
} // namespace

void testConfiguredCommandResponses() {
    Fixture fixture(true);
    const std::string config = R"({"topic":"devices/{param:serial}/up","qos":1,"reportTemplate":"{\"value\":\"$point:温度\"}","points":[{"id":"temperature","name":"温度","field":"value","dataType":"DOUBLE","writable":true}],"commands":[{"id":"set","name":"设置","topic":"devices/{param:serial}/down","template":"{\"id\":\"$point:请求编号\",\"route\":\"$param:route\",\"uuid\":\"$param:uuid\",\"code\":\"$param:serial\",\"channel\":\"$param:channel\",\"enabled\":\"$param:enabled\",\"meta\":\"$param:meta\",\"operation\":\"set\",\"value\":\"$point:温度\"}","requiredPointIds":["temperature"],"response":{"topic":"devices/{param:serial}/result","matchFields":["/id","/route","/operation"],"codeField":"/result/code","successCode":0,"timeoutMs":10000}}]})";
    for (auto& device : fixture.snapshot->devices) {
        device.calculationConfig = config;
        auto parameters = ruvia::parse_json<JsonFields>(R"({"channel":2,"enabled":true,"meta":{"type":"water"}})").value();
        parameters.insert_or_assign("route", ruvia::json_value::from("A" + device.code));
        device.parameters = ruvia::to_json(parameters);
    }
    fixture.session = userSession(fixture.snapshot);
    (void)fixture.session->connected();
    const auto subscriptions = fixture.receive({ 0x20, 2, 0, 0 });
    const std::string subscriptionBytes(subscriptions.front().bytes.begin(), subscriptions.front().bytes.end());
    require(subscriptionBytes.find("devices/0/result") != std::string::npos && subscriptionBytes.find("devices/1/result") != std::string::npos, "device result topics were not subscribed");
    (void)fixture.receive({ 0x90, 6, 0, 1, 1, 1, 1, 1 });
    auto issue = [&](std::string id, std::string device = "0") {
        return fixture.execute({ .id = std::move(id), .deviceId = std::move(device), .elements = { { "temperature", "12.5" } }, .mqttMessageId = "set" });
    };
    auto requestId = [](const std::vector<ProtocolAction>& actions) {
        const std::string frame(actions.front().bytes.begin(), actions.front().bytes.end());
        require((actions.front().bytes.front() & 1) == 0, "control message must never be retained");
        const auto payload = std::string_view(frame).substr(frame.find('{'));
        const auto root = ruvia::json_value_view::parse(payload).value();
        const service::utils::PayloadRecord sent(root);
        const auto id = sent.field("id");
        require(id && std::holds_alternative<double>(*id) && std::get<double>(*id) > 0 && std::get<double>(*id) <= 9007199254740991., "command ID is not a safe positive JSON integer");
        require(sent.field("uuid") == service::utils::PayloadScalar{ "0" } && sent.field("code") == service::utils::PayloadScalar{ "0" }, "device identity was not substituted");
        require(sent.field("channel") == service::utils::PayloadScalar{ 2.0 } && sent.field("enabled") == service::utils::PayloadScalar{ true }, "parameter JSON types were changed");
        require(sent.field("route") == service::utils::PayloadScalar{ "A0" }, "device parameter was not substituted");
        return service::utils::payloadScalarJson(*id);
    };
    const auto first = issue("business-1");
    const auto firstId = requestId(first);
    const auto ack = fixture.receive({ 0x40, 2, 0, 2 });
    require(std::none_of(ack.begin(), ack.end(), [](const auto& action) {
                return action.kind == ProtocolActionKind::CompleteCommand;
            }),
            "broker PUBACK reported device success");
    auto result = [&](const std::string& id, std::string route = "A0", std::string operation = "set", int code = 0) {
        DeviceReply reply;
        reply.set<"id">(ruvia::json_value::parse(id).value()).set<"route">(std::move(route)).set<"operation">(std::move(operation));
        reply.ensure<"result">().set<"code">(code).set_null<"response_hex">();
        return ruvia::to_json(reply);
    };
    auto completed = [](const auto& actions) {
        return std::count_if(actions.begin(), actions.end(), [](const auto& action) {
            return action.kind == ProtocolActionKind::CompleteCommand || action.kind == ProtocolActionKind::FailCommand;
        });
    };
    for (const auto& payload : { result("1"), result(firstId, "A1"), result(firstId, "A0", "other") }) {
        require(completed(fixture.receive(publication("devices/0/result", payload, 1))) == 0, "unmatched result completed command");
    }
    require(completed(fixture.receive(publication("devices/1/result", result(firstId), 1))) == 0, "other device completed command");
    auto retained = publication("devices/0/result", result(firstId), 1);
    retained.front() |= 1;
    require(completed(fixture.receive(retained)) == 0, "retained result completed command");
    const auto success = fixture.receive(publication("devices/0/result", result(firstId), 1));
    require(completed(success) == 1 && success.front().commandId == "business-1" && success.front().kind == ProtocolActionKind::CompleteCommand, "matched device success missing");
    require(completed(fixture.receive(publication("devices/0/result", result(firstId), 1))) == 0, "duplicate result completed command twice");
    const auto second = issue("business-2");
    const auto secondId = requestId(second);
    require(secondId != firstId, "new command reused numeric ID");
    const auto failure = fixture.receive(publication("devices/0/result", result(secondId, "A0", "set", 1), 1));
    require(completed(failure) == 1 && failure.front().kind == ProtocolActionKind::FailCommand && failure.front().reason.find("response_hex") != std::string::npos, "device failure or raw result lost");
    require(completed(fixture.receive({ 0x40, 2, 0, 3 })) == 0, "late PUBACK completed failed command");
    const auto third = issue("business-3");
    (void)fixture.receive({ 0x40, 2, 0, 4 });
    const auto timeout = dynamic_cast<DeadlineCapabilitySession*>(fixture.session.get())->deadline(third.back().deadlineToken);
    require(timeout.size() == 1 && timeout.front().kind == ProtocolActionKind::FailCommand && timeout.front().reason == "mqtt_device_response_timeout", "response timeout retried or closed unrelated devices");
    const auto other = issue("device-two", "1");
    const std::string frame(other.front().bytes.begin(), other.front().bytes.end());
    const auto payload = std::string_view(frame).substr(frame.find('{'));
    const auto root = ruvia::json_value_view::parse(payload).value();
    const service::utils::PayloadRecord otherSent(root);
    require(otherSent.field("route") == service::utils::PayloadScalar{ "A1" } && otherSent.field("uuid") == service::utils::PayloadScalar{ "1" }, "another device reused parameters or identity");
    fixture.snapshot->devices.front().parameters = "{}";
    fixture.session = userSession(fixture.snapshot);
    (void)fixture.session->connected();
    (void)fixture.receive({ 0x20, 2, 0, 0 });
    (void)fixture.receive({ 0x90, 6, 0, 1, 1, 1, 1, 1 });
    const auto missing = issue("missing-parameter");
    require(missing.size() == 1 && missing.front().kind == ProtocolActionKind::FailCommand && missing.front().reason.find("$param:") != std::string::npos, "missing parameter published an incomplete command");
}

void testSharedResponseTopic() {
    Fixture fixture(true);
    for (auto& device : fixture.snapshot->devices) {
        device.calculationConfig = R"({
            "topic":"devices","deviceCodeField":"device","qos":2,
            "points":[{"id":"temperature","name":"温度","field":"value","dataType":"DOUBLE","writable":true}],
            "commands":[
                {"id":"set","name":"设置","topic":"down/{param:serial}","template":"{\"id\":\"$point:温度\"}","requiredPointIds":["temperature"],
                 "response":{"topic":"devices","matchFields":["id"],"codeField":"/code","successCode":0}},
                {"id":"extra","name":"扩展","topic":"down/{param:serial}","template":"{\"id\":\"$point:温度\",\"device\":\"$param:serial\"}","requiredPointIds":["temperature"],
                 "response":{"topic":"devices","matchFields":["/device","/id"],"codeField":"/code","successCode":0}},
                {"id":"other","name":"其他","topic":"down/{param:serial}","template":"{\"other\":\"$point:温度\"}","requiredPointIds":["temperature"],
                 "response":{"topic":"devices","matchFields":["/other"],"codeField":"/code","successCode":0}}
            ]
        })";
    }
    fixture.session = userSession(fixture.snapshot);
    fixture.start();
    const auto issue = [&](std::string id, std::string device, std::string message, std::string value) {
        return fixture.execute({ .id = std::move(id), .deviceId = std::move(device), .elements = { { "temperature", std::move(value) } }, .mqttMessageId = std::move(message) });
    };
    require(issue("first", "0", "set", "15").front().kind == ProtocolActionKind::Send, "first shared command was not sent");
    requireCommandFailure(issue("same", "1", "set", "15"));
    requireCommandFailure(issue("superset", "1", "extra", "15"));
    requireCommandFailure(issue("disjoint", "1", "other", "16"));
    require(issue("second", "1", "extra", "16").front().kind == ProtocolActionKind::Send, "distinct shared field did not permit concurrent commands");

    const auto reports = fixture.receive(publication("devices", R"({"id":15,"device":"1","other":16,"value":8,"code":0})", 1));
    require(reports.size() == 3 && reports.front().kind == ProtocolActionKind::PublishParsed && reports.front().deviceId == "1" && reports.back().kind == ProtocolActionKind::CancelDeadline, "shared reply bypassed telemetry commit or matched multiple commands");
    requireCommandFailure(issue("committing", "1", "set", "15"));
    const auto first = fixture.session->parsedPublished(reports.front().publicationToken);
    require(first.size() == 3 && first.front().kind == ProtocolActionKind::CompleteCommand && first.front().commandId == "first" && first.front().deviceId == "0" && first[1].kind == ProtocolActionKind::ScheduleDeadline && first.back().bytes == mqtt::acknowledgement(0x40, 7), "shared reply settled another device or failed to ACK after commit");
    const auto second = fixture.receive(publication("devices", R"({"id":16,"device":"1","code":1})", 1, 8));
    require(second.size() == 2 && second.front().kind == ProtocolActionKind::FailCommand && second.front().commandId == "second" && second.back().bytes == mqtt::acknowledgement(0x40, 8), "distinct negative reply did not settle exactly its own command");
}

void testCommandReportCommit() {
    for (const unsigned qos : { 0U, 1U, 2U }) {
        Fixture fixture;
        auto& device = fixture.snapshot->devices.front();
        device.calculationConfig = R"({
            "topic":"devices/0","recordsPath":"/samples","qos":2,
            "points":[{"id":"temperature","name":"温度","field":"value","dataType":"DOUBLE","writable":true}],
            "commands":[{"id":"set","name":"设置","topic":"commands/0","template":"{\"id\":\"$point:温度\"}","requiredPointIds":["temperature"],
                "response":{"topic":"devices/0","matchFields":["/id"],"codeField":"/code","successCode":0}}]
        })";
        fixture.session = userSession(fixture.snapshot);
        fixture.start();
        const auto command = fixture.execute({ .id = "set-temperature", .deviceId = "0", .elements = { { "temperature", "15" } }, .mqttMessageId = "set" });
        require(command.front().kind == ProtocolActionKind::Send, "combined command/report setup failed");
        const auto deadline = command.back().deadlineToken;
        const auto brokerAck = [&] {
            require(fixture.receive({ 0x50, 2, 0, 2 }).front().bytes == mqtt::acknowledgement(0x62, 2), "outbound control not released");
            require(fixture.receive({ 0x70, 2, 0, 2 }).empty(), "broker acknowledgement completed the device command");
            auto& session = dynamic_cast<mqtt::Session&>(*fixture.session);
            require(session.takeChanges().fields.at("s2").empty(), "broker completion retained the outgoing handshake");
            require(fixture.receive({ 0x70, 2, 0, 2 }).empty() && !session.hasChanges(), "duplicate PUBCOMP rewrote the command journal");
        };
        if (qos == 1) {
            brokerAck();
        }
        auto reports = fixture.receive(publication("devices/0", R"({"id":15,"code":0,"samples":[{"value":15},{"value":16}]})", qos));
        if (qos == 2) {
            require(reports.size() == 1 && reports.front().bytes == mqtt::acknowledgement(0x50, 7), "QoS2 command result did not wait for PUBREL");
            reports = fixture.receive({ 0x62, 2, 0, 7 });
        }
        std::vector<std::uint64_t> tokens;
        bool cancelled = false;
        for (const auto& action : reports) {
            if (action.kind == ProtocolActionKind::PublishParsed) {
                tokens.push_back(action.publicationToken);
            } else if (action.kind == ProtocolActionKind::CancelDeadline) {
                cancelled = action.deadlineToken == deadline;
            } else {
                require(action.kind == ProtocolActionKind::BindDevice, "MQTT confirmed a command or report before its commit");
            }
        }
        require(tokens.size() == 2 && tokens[0] && tokens[1] && cancelled && fixture.session->deadlineCapability()->deadline(deadline).empty(), "MQTT command timeout remained active while committing a batch");
        if (qos != 1) {
            brokerAck();
        }
        require(fixture.session->parsedPublished(tokens[1]).empty(), "partial batch completed a command");
        if (!qos) {
            const auto rejected = fixture.session->disconnected("publication_rejected");
            require(std::ranges::count(rejected, ProtocolActionKind::FailCommand, &ProtocolAction::kind) == 1 && fixture.session->parsedPublished(tokens[0]).empty(), "MQTT lost a command on rejection or completed a stale publication");
            continue;
        }
        const auto committed = fixture.session->parsedPublished(tokens[0]);
        require(committed.size() == 2 && committed.front().kind == ProtocolActionKind::CompleteCommand && committed.front().commandId == "set-temperature" && committed.back().bytes == mqtt::acknowledgement(qos == 1 ? 0x40 : 0x70, 7), "MQTT did not finish the command and ACK the committed batch");
        const auto retry = fixture.session->parsedPublished(tokens[0]);
        require(retry.size() == 1 && retry.front().bytes == committed.back().bytes, "MQTT repeated the command result on ACK retry");
        (void)fixture.session->disconnected("closed");
        require(fixture.session->parsedPublished(tokens[0]).empty(), "MQTT replayed a cached ACK after disconnect");
    }
}

void testMultipleReports() {
    Fixture fixture;
    auto& device = fixture.snapshot->devices.front();
    device.calculationConfig = R"json({
        "topic":"ignored","payloadFormat":"binary","timeSource":"payload","timeField":"ignored-clock","qos":2,
        "reports":[
            {"id":"00000000-0000-4000-8000-000000000001","name":"温度","topic":"devices/{param:serial}/temperature","qos":1,"reportTemplate":"{\"value\":\"$point:温度\"}","pointFields":[{"pointId":"temperature","field":"/value"}]},
            {"id":"00000000-0000-4000-8000-000000000002","name":"状态","topic":"devices/{param:serial}/state","qos":1,"reportTemplate":"{\"enabled\":\"$point:开关\"}","pointFields":[{"pointId":"enabled","field":"/enabled"}]}
        ],
        "points":[{"id":"temperature","name":"温度","field":"","dataType":"DOUBLE"},{"id":"enabled","name":"开关","field":"","dataType":"BOOL"}]
    })json";
    fixture.session = userSession(fixture.snapshot);
    (void)fixture.session->connected();
    const auto subscribe = fixture.receive({ 0x20, 2, 0, 0 });
    require(subscribe.front().bytes.front() == 0x82, "multiple report topics not subscribed");
    const auto subscribed = fixture.receive({ 0x90, 4, 0, 1, 1, 1 });
    require(subscribed.front().kind == ProtocolActionKind::CancelDeadline, "multiple report SUBACK rejected");
    const auto temperature = fixture.receive(publication("devices/0/temperature", R"({"value":25,"enabled":false})", 0));
    require(temperature.size() == 2 && ruvia::to_json(*temperature.front().parsed.report).find("25") != std::string::npos && ruvia::to_json(*temperature.front().parsed.report).find("enabled") == std::string::npos, "first report used another message mapping");
    const auto state = fixture.receive(publication("devices/0/state", R"({"enabled":true,"value":100})", 0));
    require(state.size() == 2 && ruvia::to_json(*state.front().parsed.report).find("true") != std::string::npos && ruvia::to_json(*state.front().parsed.report).find("temperature") == std::string::npos, "second report used another message mapping");
    auto config = ruvia::parse_json<JsonFields>(device.calculationConfig).value();
    auto reports = config.at("reports").get<ruvia::model_array<service::common::MqttReport>>().value();
    reports.back().ensure<"pointFields">().front().set<"pointId">("unknown");
    config.insert_or_assign("reports", ruvia::json_value::from(reports));
    device.calculationConfig = ruvia::to_json(config);
    bool rejected = false;
    try {
        (void)userSession(fixture.snapshot);
    } catch (const std::invalid_argument&) {
        rejected = true;
    }
    require(rejected, "collector accepted a report binding an unknown point");
}

void testUserDefinedIdentity() {
    Fixture fixture;
    auto& device = fixture.snapshot->devices.front();
    device.code = "management-code";
    device.parameters = R"({"硬件序列号":"hardware-7"})";
    device.calculationConfig = R"({"identityProperty":"硬件序列号","topic":"factory/{param:硬件序列号}/up","qos":1,"commandTopic":"factory/{param:硬件序列号}/set","commandTemplate":"{\"my_device\":\"$param:硬件序列号\",\"value\":\"$point:温度\"}","points":[{"id":"temperature","name":"温度","field":"reading","dataType":"DOUBLE","writable":true}]})";
    fixture.session = mqtt::Factory{}.createSession(fixture.snapshot->links.front(), "connection", "broker", fixture.snapshot);
    (void)fixture.session->connected();
    (void)fixture.receive({ 0x20, 2, 0, 0 });
    (void)fixture.receive({ 0x90, 3, 0, 1, 1 });
    require(fixture.receive(publication("factory/management-code/up", R"({"reading":8})", 0)).empty(), "management code identified a custom device");
    const auto report = fixture.receive(publication("factory/hardware-7/up", R"({"reading":8})", 0));
    require(report.size() == 2 && report.front().deviceId == device.id && report.front().parsed.deviceCode == "management-code", "custom identifier failed or overwrote platform metadata");
    const auto command = fixture.execute({ .id = "custom", .deviceId = device.id, .elements = { { "temperature", "12" } } });
    require(publishedPayload(command) == R"({"my_device":"hardware-7","value":12})", "user property was not encoded");
    device.parameters = R"({"硬件序列号":null})";
    bool rejected = false;
    try {
        (void)mqtt::Factory{}.createSession(fixture.snapshot->links.front(), "connection", "broker", fixture.snapshot);
    } catch (const std::invalid_argument&) {
        rejected = true;
    }
    require(rejected, "missing identifier fell back to a platform field");
}

int main() {
    try {
        testUserDefinedIdentity();
        testMultipleReports();
        testConfiguredCommandResponses();
        testSharedResponseTopic();
        testConflictingSnapshot();
        testCommandReportCommit();
        testFramingAndRouting();
        testQos2AndCommand();
        testPersistentSession();
        testRecoveryTimeout();
        testCheckpointBoundaries();
        testDataTimeSelection();
        testIsoReportTime();
        testFailuresAndKeepAlive();
        testBatchPathsAndRetries();
        testSparseCommandPaths();
        testTextAndBinaryCommands();
        testNamedTemplates();
        testMultipleMessagesAndRequiredPoints();
        std::cout << "MQTT tests passed\n";
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
