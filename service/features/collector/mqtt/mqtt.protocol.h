#pragma once

#include <chrono>
#include <deque>
#include <map>
#include <optional>
#include <set>
#include <span>
#include <string_view>
#include <utility>
#include <variant>

#include <ruvia/decimal_text.h>
#include <ruvia/json_builder.h>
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

// 订阅顺序与该目标下的 MQTT 设备一致。规则不保存设备指针，可跨重连复用。
class TargetRules final {
  public:
    TargetRules(const LinkTargetDefinition& target, std::span<const DeviceDefinition* const> devices);

  private:
    friend class Session;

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
        std::string topic;
        std::string identifier;
        std::uint8_t qos;
        service::common::MqttReportLayout layout;
    };

    struct Subscription {
        std::vector<Report> reports;
        std::string commandTopic;
        service::utils::JsonValueTemplate::Values parameters;
        std::vector<Mapping> points;
        std::optional<service::utils::JsonValueTemplate> commandTemplate;
        std::map<std::string, CompiledCommand, std::less<>> commands;
    };

    Connection connection_;
    std::string brokerIdentity_;
    std::int64_t keepAlive_;
    std::vector<Subscription> subscriptions_;
    std::map<std::string, std::uint8_t> topics_;
};

void compileTargets(RuntimeSnapshot& snapshot);

class Session final : public ProtocolSession, public CommandCapabilitySession, public DeadlineCapabilitySession {
  public:
    Session(const LinkDefinition& link, std::string connectionId, std::string_view targetId, std::shared_ptr<const RuntimeSnapshot> snapshot, std::vector<const DeviceDefinition*> devices);

    [[nodiscard]] CommandCapabilitySession* commandCapability() noexcept override { return this; }

    [[nodiscard]] DeadlineCapabilitySession* deadlineCapability() noexcept override { return this; }

    [[nodiscard]] SessionIdentity identity() const noexcept { return { rules_->brokerIdentity_, binding_, connectionId_ }; }

    // A different target must retire the previous binding's broker session before it subscribes.
    [[nodiscard]] bool restore(SessionFields fields);

    [[nodiscard]] SessionChanges takeChanges() {
        if (!changes_.empty()) {
            // 每次写入都续期。只有长时间没有流量时才需要保活回包单独续期。
            refreshAt_ = std::chrono::steady_clock::now() + std::chrono::hours(24);
        }
        return std::exchange(changes_, {});
    }

    [[nodiscard]] bool hasChanges() const noexcept { return !changes_.empty(); }

    std::vector<ProtocolAction> connected() override;

    std::vector<ProtocolAction> consume(const ProtocolInput& input) override;

    std::vector<ProtocolAction> parsedPublished(std::uint64_t token) override;

    std::vector<ProtocolAction> execute(ProtocolCommand request) override;

    std::vector<ProtocolAction> cancelSend(std::string_view commandId) override;

    std::vector<ProtocolAction> deadline(std::uint64_t token) override;

    std::vector<ProtocolAction> disconnected(std::string_view reason) override;

  private:
    struct PayloadObject {
        std::optional<ruvia::mutable_json> value;
        std::map<std::string, PayloadObject> fields;

        void assign(std::string_view field, const utils::PayloadScalar& scalar) {
            auto* node = this;
            for (auto& key : utils::jsonFieldSegments(field)) {
                if (node->value) {
                    throw std::invalid_argument("MQTT command JSON paths overlap");
                }
                node = &node->fields[std::move(key)];
            }
            if (!node->fields.empty() || node->value) {
                throw std::invalid_argument("MQTT command JSON paths overlap");
            }
            std::visit([&](const auto& item) {
                node->value.emplace(item);
            },
                       scalar);
        }

        ruvia::mutable_json json(bool object = false) && {
            if (value) {
                return std::move(*value);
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
                ruvia::mutable_json::array_type result(indexes.rbegin()->first + 1);
                for (const auto& [index, child] : indexes) {
                    result[index] = std::move(*child).json();
                }
                return ruvia::mutable_json(std::move(result));
            }
            ruvia::mutable_json::object_type result;
            result.reserve(fields.size());
            for (auto& [key, child] : fields) {
                result.emplace_back(key, std::move(child).json());
            }
            return ruvia::mutable_json(std::move(result));
        }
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
        std::optional<CommandResult> result;
        std::size_t remaining = 0;
    };

    enum class ReplyState { Waiting,
                            Committing,
                            Completed };

    struct Outbound {
        std::string commandId, deviceId;
        std::uint8_t qos;
        bool released;
        const TargetRules::Response* response = nullptr;
        std::vector<std::pair<std::string_view, service::utils::PayloadScalar>> matches;
        bool brokerAcknowledged = false;
        ReplyState reply = ReplyState::Waiting;
    };

    static constexpr std::uint64_t kHandshake = 1, kKeepAlive = 2, kPing = 3, kRecovery = 4, kCommandBase = 65536;
    static constexpr std::int64_t kHandshakeTimeoutMs = 10000;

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

    void publishRecord(const DeviceDefinition& device, const TargetRules::Report& item, const service::common::MqttReportRecord& record, Inbound& message, PublicationBatch* batch, std::vector<ProtocolAction>& actions);
    void completeBatches(std::vector<ProtocolAction>& actions, std::uint64_t token);

    std::string linkId_, connectionId_, binding_;
    SessionFields restored_;
    SessionChanges changes_;
    std::chrono::steady_clock::time_point refreshAt_;
    std::map<std::string, std::uint8_t> previousTopics_, subscribing_;
    std::set<std::uint16_t> recoveringCommands_;

    std::map<std::uint16_t, SavedDelivery> deliveries_;
    std::shared_ptr<const RuntimeSnapshot> snapshot_;
    std::vector<const DeviceDefinition*> devices_;
    std::shared_ptr<const TargetRules> rules_;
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
