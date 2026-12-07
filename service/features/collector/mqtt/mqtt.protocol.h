#pragma once

#include <deque>
#include <set>

#include <ruvia/model_json.h>

#include "service/common/mqtt_report.h"
#include "service/features/collector/collector.protocol.h"
#include "service/features/collector/mqtt/mqtt.types.h"
#include "service/utils/json.h"
#include "service/utils/mqtt.h"
#include "service/utils/payload.h"

namespace service::collector::mqtt {

using Bytes = std::vector<std::uint8_t>;
inline constexpr std::size_t kMaxPacket = 1024 * 1024;
inline constexpr std::size_t kMaxInflight = 256;

using service::utils::mqtt::text;
using service::utils::mqtt::validText;
using service::utils::mqtt::word;

inline void word(Bytes& bytes, std::uint16_t value) {
    bytes.push_back(static_cast<std::uint8_t>(value >> 8));
    bytes.push_back(static_cast<std::uint8_t>(value));
}

inline void text(Bytes& bytes, std::string_view value) {
    if (!validText(value)) {
        throw std::invalid_argument("MQTT UTF-8 字段无效");
    }
    word(bytes, static_cast<std::uint16_t>(value.size()));
    bytes.insert(bytes.end(), value.begin(), value.end());
}

inline std::string deviceTopic(std::string_view input, const ruvia::json_value& properties, bool filter = false, bool controlPoints = false) {
    auto topic = service::common::mqttPropertyTopic(input, properties, controlPoints);
    if (topic.empty() || !validText(topic) || (!filter && topic.find_first_of("+#") != std::string::npos)) {
        throw std::invalid_argument("MQTT topic must be a concrete UTF-8 topic");
    }
    if (filter) {
        const auto levels = service::utils::splitPayload(topic, "/");
        for (std::size_t i = 0; i < levels.size(); ++i) {
            if ((levels[i].find('+') != std::string_view::npos && levels[i] != "+") ||
                (levels[i].find('#') != std::string_view::npos && (levels[i] != "#" || i + 1 != levels.size()))) {
                throw std::invalid_argument("invalid MQTT topic filter");
            }
        }
    }
    return topic;
}

inline Bytes packet(std::uint8_t header, std::string_view body) {
    const auto encoded = service::utils::mqtt::packet(header, body);
    return { encoded.begin(), encoded.end() };
}

inline Bytes packet(std::uint8_t header, const Bytes& body) {
    return packet(header, std::string_view(reinterpret_cast<const char*>(body.data()), body.size()));
}

inline Bytes acknowledgement(std::uint8_t header, std::uint16_t id) {
    std::string body;
    word(body, id);
    return packet(header, body);
}

class Session final : public ProtocolSession, public CommandCapabilitySession, public DeadlineCapabilitySession {
  public:
    Session(const LinkDefinition& link, std::string connectionId, std::string_view targetId, std::shared_ptr<const RuntimeSnapshot> snapshot, std::vector<const DeviceDefinition*> devices);

    [[nodiscard]] CommandCapabilitySession* commandCapability() noexcept override { return this; }

    [[nodiscard]] DeadlineCapabilitySession* deadlineCapability() noexcept override { return this; }

    std::vector<ProtocolAction> connected() override;

    std::vector<ProtocolAction> consume(const ProtocolInput& input) override;

    std::vector<ProtocolAction> parsedPublished(std::uint64_t token) override;

    std::vector<ProtocolAction> execute(ProtocolCommand request) override;

    std::vector<ProtocolAction> deadline(std::uint64_t token) override;

    std::vector<ProtocolAction> disconnected(std::string_view reason) override;

  private:
    struct PayloadObject {
        std::string value;
        std::map<std::string, PayloadObject> fields;

        void assign(std::string_view field, std::string jsonValue) {
            auto* node = this;
            for (const auto& key : service::utils::jsonFieldSegments(field)) {
                if (!node->value.empty()) {
                    throw std::invalid_argument("MQTT command JSON paths overlap");
                }
                node = &node->fields[key];
            }
            if (!node->fields.empty() || !node->value.empty()) {
                throw std::invalid_argument("MQTT command JSON paths overlap");
            }
            node->value = std::move(jsonValue);
        }

        std::string json(bool object = false) const {
            if (!value.empty()) {
                return value;
            }
            std::map<std::size_t, const PayloadObject*> indexes;
            if (!object && !fields.empty()) {
                for (const auto& [key, child] : fields) {
                    std::size_t index = 0;
                    const auto parsed = std::from_chars(key.data(), key.data() + key.size(), index);
                    if (key.empty() || (key.size() > 1 && key.front() == '0') || parsed.ec != std::errc{} || parsed.ptr != key.data() + key.size()) {
                        object = true;
                        break;
                    }
                    if (index > 4096) {
                        throw std::invalid_argument("MQTT command array index too large");
                    }
                    indexes.emplace(index, &child);
                }
            }
            if (!object && !indexes.empty()) {
                std::string result = "[";
                for (std::size_t i = 0; i <= indexes.rbegin()->first; ++i) {
                    if (i) {
                        result += ',';
                    }
                    const auto child = indexes.find(i);
                    result += child == indexes.end() ? "null" : child->second->json();
                }
                return result + ']';
            }
            std::string result = "{";
            for (const auto& [key, child] : fields) {
                if (result.size() > 1) {
                    result += ',';
                }
                result += service::utils::jsonQuoted(key) + ':' + child.json();
            }
            return result + '}';
        }
    };

    struct Mapping {
        std::string id, name, field, type, unit;
        std::vector<std::pair<std::string, std::string>> enums;
    };

    struct Response {
        std::string topic, codeField;
        std::vector<std::string> matchFields;
        std::int64_t successCode = 0, timeoutMs = 10000;
    };

    struct CompiledCommand {
        std::string topic;
        service::utils::JsonValueTemplate payload;
        std::set<std::string, std::less<>> topicTokens;
        std::optional<Response> response;
    };

    struct Report {
        const DeviceDefinition* device;
        std::string topic;
        std::string identifier;
        std::uint8_t qos;
        service::common::MqttReportLayout layout;
    };

    struct Subscription {
        const DeviceDefinition* device;
        std::vector<Report> reports;
        std::string commandTopic, deviceCodeField;
        service::utils::JsonValueTemplate::Values parameters;
        std::uint8_t qos;
        std::vector<Mapping> points;
        std::string identitySource, format, delimiter, recordDelimiter;
        std::optional<service::utils::JsonValueTemplate> commandTemplate;
        std::map<std::string, CompiledCommand, std::less<>> commands;
        std::size_t recordLength = 0;
    };

    static Report reportFor(const Config& config, const DeviceDefinition* device, const ruvia::json_value& properties);

    struct Inbound {
        std::uint8_t qos;
        bool released = false;
        std::size_t remaining = 0;
        Bytes frame;
        std::string topic, payload, messageId;
        std::int64_t time;
    };

    struct Outbound {
        std::string commandId, deviceId;
        std::uint8_t qos;
        bool released;
        std::optional<Response> response;
        std::vector<std::pair<std::string, service::utils::PayloadScalar>> matches;
        bool brokerAcknowledged = false, completed = false;
    };

    static constexpr std::uint64_t kHandshake = 1, kKeepAlive = 2, kPing = 3, kCommandBase = 65536;

    ProtocolAction send(Bytes bytes) const { return { .kind = ProtocolActionKind::Send, .connectionId = connectionId_, .bytes = std::move(bytes) }; }

    ProtocolAction timer(std::uint64_t token, std::int64_t ms) const { return { .kind = ProtocolActionKind::ScheduleDeadline,
                                                                                .connectionId = connectionId_,
                                                                                .deadlineToken = token,
                                                                                .deadlineAfter = std::chrono::milliseconds(ms) }; }

    ProtocolAction cancel(std::uint64_t token) const { return { .kind = ProtocolActionKind::CancelDeadline,
                                                                .connectionId = connectionId_,
                                                                .deadlineToken = token }; }

    std::uint16_t nextId();

    static std::uint16_t readId(std::span<const std::uint8_t> bytes);

    void receive(std::uint8_t header, std::span<const std::uint8_t> body, const Bytes& frame, const ProtocolInput& input, std::vector<ProtocolAction>& actions);

    void publish(Inbound& message, std::uint16_t id, std::vector<ProtocolAction>& actions);

    void publishRecord(const Report& item, const service::common::MqttReportRecord& record, Inbound& message, std::uint16_t id, std::vector<ProtocolAction>& actions);

    std::string linkId_, connectionId_;
    std::shared_ptr<const RuntimeSnapshot> snapshot_;
    Connection connection_;
    std::vector<Subscription> subscriptions_;
    std::map<std::string, std::uint8_t> topics_;
    Bytes buffer_;
    std::map<std::uint16_t, Inbound> inbound_;
    std::map<std::uint16_t, Outbound> outbound_;
    std::map<std::uint64_t, std::uint16_t> publications_;
    std::map<std::uint64_t, std::vector<ProtocolAction>> publishedAcks_;
    std::uint16_t packetId_ = 0, subscribeId_ = 0;
    std::uint64_t publicationId_ = 0;
    std::uint64_t acquisitionSequence_ = 0;
    std::int64_t keepAlive_ = 60;
    bool connack_ = false, ready_ = false, closed_ = false;
};

class Factory final : public ProtocolSessionFactory {
  public:
    const ProtocolDefinition& definition() const noexcept override { return kMqttProtocol; }

    std::vector<std::uint8_t> packetForLogging(std::span<const std::uint8_t> bytes) const override;

  protected:
    std::unique_ptr<ProtocolSession> createDeviceSession(const LinkDefinition& link, std::string_view connectionId, std::string_view targetId, const std::shared_ptr<const RuntimeSnapshot>& snapshot, std::vector<const DeviceDefinition*> devices) const override {
        return std::make_unique<Session>(link, std::string(connectionId), targetId, snapshot, std::move(devices));
    }
};

} // namespace service::collector::mqtt
