#pragma once

#include <chrono>
#include <deque>
#include <map>
#include <set>
#include <string_view>
#include <utility>

#include <ruvia/decimal_text.h>
#include <ruvia/model_json.h>

#include "service/common/collector/mqtt_report.h"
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

[[nodiscard]] common::MqttReportPort reportPort();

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

// 日志按 Broker + Client ID 持久化，绑定和连接标识借用当前协议会话。
struct SessionIdentity {
    std::string_view brokerIdentity, binding, connectionId;
};

// Empty values delete fields. A fresh CONNACK replaces the entire previous generation.
using SessionFields = std::map<std::string, std::string, std::less<>>;

struct SessionChanges {
    bool reset = false;
    SessionFields fields;
};

class Session final : public ProtocolSession, public CommandCapabilitySession, public DeadlineCapabilitySession {
  public:
    Session(const LinkDefinition& link, std::string connectionId, std::string_view targetId, std::shared_ptr<const RuntimeSnapshot> snapshot, std::vector<const DeviceDefinition*> devices);

    [[nodiscard]] CommandCapabilitySession* commandCapability() noexcept override { return this; }

    [[nodiscard]] DeadlineCapabilitySession* deadlineCapability() noexcept override { return this; }

    [[nodiscard]] SessionIdentity identity() const noexcept { return { brokerIdentity_, binding_, connectionId_ }; }

    // A different target must retire the previous binding's broker session before it subscribes.
    [[nodiscard]] bool restore(SessionFields fields);

    [[nodiscard]] SessionChanges takeChanges() { return std::exchange(changes_, {}); }

    [[nodiscard]] bool hasChanges() const noexcept { return changes_.reset || !changes_.fields.empty(); }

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

        std::string json(bool object = false) && {
            if (!value.empty()) {
                return std::move(value);
            }
            std::map<std::size_t, PayloadObject*> indexes;
            if (!object && !fields.empty()) {
                for (auto& [key, child] : fields) {
                    const auto index = ruvia::parse_integer<std::size_t>(key);
                    if (!index || (key.size() > 1 && key.front() == '0')) {
                        object = true;
                        break;
                    }
                    if (*index > 4096) {
                        throw std::invalid_argument("MQTT command array index too large");
                    }
                    indexes.emplace(*index, &child);
                }
            }
            if (!object && !indexes.empty()) {
                ruvia::model_array<ruvia::json_value> result;
                result.resize(indexes.rbegin()->first + 1);
                for (const auto& [index, child] : indexes) {
                    result[index] = ruvia::json_value::parse(std::move(*child).json()).value();
                }
                return ruvia::to_json(result);
            }
            ruvia::model_map<ruvia::json_value> result;
            result.reserve(fields.size());
            for (auto& [key, child] : fields) {
                result.insert_or_assign(key, ruvia::json_value::parse(std::move(child).json()).value());
            }
            return ruvia::to_json(result);
        }
    };

    struct Mapping {
        std::string id, name;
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
        std::string commandTopic;
        service::utils::JsonValueTemplate::Values parameters;
        std::vector<Mapping> points;
        std::optional<service::utils::JsonValueTemplate> commandTemplate;
        std::map<std::string, CompiledCommand, std::less<>> commands;
    };

    struct Inbound {
        std::uint8_t qos;
        bool released = false;
        std::size_t sequence = 0;
        message::RawPacket frame;
        std::string topic, payload, messageId;
        std::int64_t time;
    };

    struct CommandResult {
        std::uint16_t id;
        bool success;
        std::string reason;
    };

    struct PublicationBatch {
        std::uint16_t id;
        std::vector<CommandResult> results;
        std::size_t remaining = 0;
    };

    enum class ReplyState { Waiting,
                            Committing,
                            Completed };

    struct Outbound {
        std::string commandId, deviceId;
        std::uint8_t qos;
        bool released;
        std::optional<Response> response;
        std::vector<std::pair<std::string, service::utils::PayloadScalar>> matches;
        bool brokerAcknowledged = false;
        ReplyState reply = ReplyState::Waiting;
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

    void resume(bool present, std::vector<ProtocolAction>& actions);
    void subscriptionsReady(std::vector<ProtocolAction>& actions);
    void completeInbound(std::uint16_t id);
    static Inbound decodePublish(std::uint8_t header, std::span<const std::uint8_t> body, const Bytes& frame, const ProtocolInput& input, std::uint16_t& id);

    void publish(Inbound& message, std::uint16_t id, std::vector<ProtocolAction>& actions);

    void publishRecord(const Report& item, const service::common::MqttReportRecord& record, Inbound& message, PublicationBatch* batch, std::vector<ProtocolAction>& actions);
    void completeBatches(std::vector<ProtocolAction>& actions, std::uint64_t token);

    std::string linkId_, connectionId_, brokerIdentity_, binding_;
    SessionFields restored_;
    SessionChanges changes_;
    std::chrono::steady_clock::time_point refreshAt_;
    std::map<std::string, std::uint8_t> previousTopics_, subscribing_;
    std::set<std::uint16_t> recoveringCommands_;

    struct Delivery {
        std::string digest, seed;
        std::int64_t time;
        bool complete;
    };

    std::map<std::uint16_t, Delivery> deliveries_;
    void rememberDelivery(std::uint16_t id, const Delivery& delivery);
    std::shared_ptr<const RuntimeSnapshot> snapshot_;
    Connection connection_;
    std::vector<Subscription> subscriptions_;
    std::map<std::string, std::uint8_t> topics_;
    Bytes buffer_;
    std::map<std::uint16_t, Inbound> inbound_;
    std::map<std::uint16_t, Outbound> outbound_;
    // 每条需确认的消息占一个批次。只从队首弹出已收齐回执的批次，其他批次地址保持不变。
    std::deque<PublicationBatch> batches_;
    std::map<std::uint64_t, PublicationBatch*> publications_;
    std::map<std::uint64_t, std::vector<Bytes>> publishedAcks_;
    std::uint16_t packetId_ = 0, subscribeId_ = 0, unsubscribeId_ = 0;
    std::uint64_t publicationId_ = 0;
    std::uint64_t acquisitionSequence_ = 0;
    std::int64_t keepAlive_ = 60;
    bool connack_ = false, ready_ = false, closed_ = false, retiring_ = false;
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
