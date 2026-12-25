#pragma once

#include <algorithm>
#include <cstdint>
#include <deque>
#include <span>

#include <ruvia/http_io_buffer.h>
#include <ruvia/operation_options.h>

#include "service/common/telemetry/parsed.message.h"
#include "service/features/collector/collector.protocol.h"
#include "service/features/collector/polling/polling.types.h"
#include "service/features/collector/scheduling/scheduling.protocol.h"

namespace service::collector::polling {

// 单连接内顺序执行请求；协议负责报文和握手，调度不接触网络或数据库。
template <typename Exchange>
class Session final : public ProtocolSession, public CommandCapabilitySession, public DeadlineCapabilitySession {
  public:
    Session(LinkDefinition link, std::string connectionId, std::shared_ptr<const RuntimeSnapshot> snapshot, std::vector<const DeviceDefinition*> devices)
        : link_(std::move(link)), connectionId_(std::move(connectionId)),
          snapshot_(std::move(snapshot)), candidates_(std::move(devices)) {}

    [[nodiscard]] CommandCapabilitySession* commandCapability() noexcept override { return this; }

    [[nodiscard]] DeadlineCapabilitySession* deadlineCapability() noexcept override { return this; }

    std::vector<ProtocolAction> connected() override {
        std::vector<ProtocolAction> actions;
        try {
            if (link_.mode == "TCP Client") {
                bind(candidates_, actions);
            } else {
                std::vector<const DeviceDefinition*> direct;
                for (const auto* device : candidates_) {
                    if (device->registrationMode == "OFF") {
                        direct.push_back(device);
                    }
                }
                if (direct.size() == candidates_.size()) {
                    bind(direct, actions);
                }
            }
            advance(actions);
        } catch (const std::exception& error) {
            close(error.what(), actions);
        }
        return actions;
    }

    std::vector<ProtocolAction> consume(const ProtocolInput& input) override {
        if (closed_) {
            return {};
        }
        std::vector<ProtocolAction> actions;
        try {
            constexpr std::size_t kMaximumReceiveBuffer = 65536;
            if (input.bytes.size() > kMaximumReceiveBuffer - buffer_.size()) {
                throw std::invalid_argument("polling_receive_buffer_overflow");
            }
            buffer_.append(std::as_bytes(input.bytes));
            if (devices_.empty()) {
                if (!bindRegistration(actions)) {
                    return actions;
                }
                advance(actions);
            }
            while (!buffer_.empty()) {
                if (consumeHeartbeat()) {
                    continue;
                }
                if (partialHeartbeat()) {
                    break;
                }
                if (!pending_) {
                    throw std::invalid_argument("polling_unsolicited_response");
                }
                if constexpr (requires { Exchange::prefixLength(received()); }) {
                    buffer_.consume(Exchange::prefixLength(received()));
                    if (buffer_.empty()) {
                        break;
                    }
                }
                const auto bytes = received();
                const auto length = devices_[pending_->device].exchange.frameLength(bytes);
                if (!length || bytes.size() < *length) {
                    break;
                }
                // consume 只移动读窗口，下一次追加或释放存储前帧视图仍然有效。
                const auto frame = bytes.first(*length);
                buffer_.consume(*length);
                // 下一请求尚未发送，除完整心跳外不能有任何尾随数据。
                while (!buffer_.empty() && consumeHeartbeat()) {
                }
                if (!buffer_.empty()) {
                    throw std::invalid_argument("polling_unexpected_trailing_response");
                }
                receiveFrame(input, frame, actions);
            }
            if (buffer_.empty()) {
                buffer_.clear_retaining_small();
            }
            advance(actions);
        } catch (const std::exception& error) {
            close(error.what(), actions);
        }
        return actions;
    }

    std::vector<ProtocolAction> disconnected(std::string_view reason) override {
        std::vector<ProtocolAction> actions;
        terminate(reason, actions);
        return actions;
    }

    std::vector<ProtocolAction> execute(ProtocolCommand command) override {
        const auto fail = [&](std::string reason) {
            return std::vector<ProtocolAction>{ { .kind = ProtocolActionKind::FailCommand,
                                                  .connectionId = connectionId_,
                                                  .deviceId = command.deviceId,
                                                  .deviceCode = command.deviceCode,
                                                  .commandId = command.id,
                                                  .reason = std::move(reason) } };
        };
        if (closed_) {
            return fail("polling_connection_closed");
        }
        const auto found = std::find_if(devices_.begin(), devices_.end(), [&](const auto& state) {
            return state.device->id == command.deviceId;
        });
        if (found == devices_.end()) {
            return fail("polling_device_offline");
        }
        if (commands_.size() >= 256) {
            return fail("polling_command_queue_full");
        }
        try {
            if (!command.payload.empty() || command.elements.size() != 1) {
                return fail("command_invalid: exactly one configured point is required");
            }
            const auto resolved = command::resolve(*found->device, command.elements);
            auto encoded = found->exchange.encode(*resolved.elements[0].definition, resolved.elements[0].value);
            Operation operation{ static_cast<std::size_t>(found - devices_.begin()),
                                 resolved.elements[0].definition,
                                 std::move(command),
                                 std::move(encoded) };
            commands_.push_back(std::move(operation));
            std::stable_sort(commands_.begin(), commands_.end(), [](const auto& left, const auto& right) {
                return left.command.highPriority && !right.command.highPriority;
            });
        } catch (const std::exception& error) {
            return fail(error.what());
        }
        std::vector<ProtocolAction> actions;
        try {
            advance(actions);
        } catch (const std::exception& error) {
            close(error.what(), actions);
        }
        return actions;
    }

    std::vector<ProtocolAction> cancelSend(std::string_view commandId) override {
        if (!pending_ || pending_->command.id != commandId) {
            return {};
        }
        std::vector<ProtocolAction> actions;
        cancelRequest(actions);
        pending_.reset();
        try {
            advance(actions);
        } catch (const std::exception& error) {
            close(error.what(), actions);
        }
        return actions;
    }

    std::vector<ProtocolAction> deadline(std::uint64_t token) override {
        std::vector<ProtocolAction> actions;
        if (closed_ || token == 0) {
            return actions;
        }
        if (pending_ && token == requestDeadline_) {
            requestDeadline_ = 0;
            const auto reason = pending_->phase == Phase::Write ? "polling_write_result_unknown" : pending_->phase == Phase::Readback ? "polling_readback_timeout"
                                                                                                                                      : "polling_response_timeout";
            close(reason, actions);
            return actions;
        }
        for (auto& state : devices_) {
            if (token == state.pollDeadline) {
                state.pollDeadline = 0;
                if (state.schedule.missed() || (pending_ && &devices_[pending_->device] == &state)) {
                    schedulePoll(state, actions);
                    break;
                }
                state.pollIndex = 0;
                state.polling = !state.device->elements.empty();
                try {
                    advance(actions);
                } catch (const std::exception& error) {
                    close(error.what(), actions);
                }
                break;
            }
        }
        return actions;
    }

  private:
    enum class Phase { Handshake,
                       Read,
                       Write,
                       Readback };

    struct DeviceState {
        const DeviceDefinition* device;
        Exchange exchange;
        bool ready = false;
        bool polling = false;
        std::size_t pollIndex = 0;
        std::uint64_t pollDeadline = 0;
        AcquisitionCycle cycle;
        PollSchedule schedule;
    };

    struct Operation {
        std::size_t device = 0;
        const ElementDefinition* element = nullptr;
        ProtocolCommand command;
        std::vector<std::uint8_t> expected;
        Phase phase = Phase::Write;
        std::optional<std::chrono::steady_clock::time_point> totalDeadline;
        message::RawPayloads rawFrames;
        std::vector<std::string> rawPacketIds;
    };

    void bind(const std::vector<const DeviceDefinition*>& selected, std::vector<ProtocolAction>& actions) {
        if (selected.empty()) {
            return;
        }
        if (!Exchange::sharedConnection && selected.size() > 1) {
            throw std::invalid_argument("polling_connection_requires_one_device");
        }
        for (const auto* device : selected) {
            auto& state = devices_.emplace_back(DeviceState{ device, Exchange(*device) });
            actions.push_back({ .kind = ProtocolActionKind::BindDevice, .connectionId = connectionId_, .deviceId = device->id, .deviceCode = device->code });
            if (staggerFirstPoll(link_, *device, *snapshot_)) {
                schedulePoll(state, actions);
            } else {
                state.polling = !device->elements.empty();
            }
        }
    }

    [[nodiscard]] std::span<const std::uint8_t> received() const noexcept {
        return { reinterpret_cast<const std::uint8_t*>(buffer_.data()), buffer_.size() };
    }

    bool bindRegistration(std::vector<ProtocolAction>& actions) {
        const auto bytes = received();
        std::vector<const DeviceDefinition*> matched;
        std::size_t length = 0;
        bool partial = false;
        for (const auto* device : candidates_) {
            const auto& registration = device->registrationBytes;
            if (device->registrationMode == "OFF" || registration.empty()) {
                continue;
            }
            const auto prefix = bytes.first(std::min(bytes.size(), registration.size()));
            if (!std::equal(prefix.begin(), prefix.end(), registration.begin())) {
                continue;
            }
            if (bytes.size() < registration.size()) {
                partial = true;
                continue;
            }
            if (length != 0 && length != registration.size()) {
                throw std::invalid_argument("polling_registration_ambiguous");
            }
            length = registration.size();
            matched.push_back(device);
        }
        if (partial) {
            return false;
        }
        if (matched.empty()) {
            throw std::invalid_argument("polling_registration_unknown");
        }
        buffer_.consume(length);
        bind(matched, actions);
        return true;
    }

    bool consumeHeartbeat() {
        const auto bytes = received();
        for (const auto& state : devices_) {
            const auto& heartbeat = state.device->heartbeatBytes;
            if (state.device->heartbeatMode == "OFF" || heartbeat.empty() || bytes.size() < heartbeat.size()) {
                continue;
            }
            if (std::equal(heartbeat.begin(), heartbeat.end(), bytes.begin())) {
                buffer_.consume(heartbeat.size());
                return true;
            }
        }
        return false;
    }

    bool partialHeartbeat() const {
        const auto bytes = received();
        for (const auto& state : devices_) {
            const auto& heartbeat = state.device->heartbeatBytes;
            if (state.device->heartbeatMode != "OFF" && bytes.size() < heartbeat.size() &&
                std::equal(bytes.begin(), bytes.end(), heartbeat.begin())) {
                return true;
            }
        }
        return false;
    }

    void send(std::vector<std::uint8_t> bytes, std::vector<ProtocolAction>& actions) {
        auto& operation = *pending_;
        const auto& device = *devices_[operation.device].device;
        const auto stepTimeout = operation.command.id.empty()
            ? std::chrono::milliseconds(5000)
            : std::clamp(operation.command.timeout, std::chrono::milliseconds(100), std::chrono::milliseconds(60000));
        auto deadlineAfter = stepTimeout;
        if (!operation.totalDeadline) {
            operation.totalDeadline = std::chrono::steady_clock::now() + (std::min)(stepTimeout * 4, std::chrono::milliseconds(180000));
        } else {
            const auto remaining = *ruvia::operation_deadline(*operation.totalDeadline).remaining();
            if (remaining == std::chrono::milliseconds::zero()) {
                throw std::invalid_argument(operation.phase == Phase::Readback ? "polling_readback_timeout" : "polling_response_timeout");
            }
            deadlineAfter = (std::min)(stepTimeout, remaining);
        }
        actions.push_back({ .kind = ProtocolActionKind::Send, .connectionId = connectionId_, .deviceId = device.id, .deviceCode = device.code, .commandId = operation.command.id, .bytes = std::move(bytes), .acquisitionId = operation.command.id.empty() ? devices_[operation.device].cycle.id(connectionId_ + devices_[operation.device].device->id) : operation.command.id, .commandStep = operation.phase == Phase::Readback ? CommandStep::Continuation : CommandStep::Request });
        requestDeadline_ = nextToken_++;
        actions.push_back({ .kind = ProtocolActionKind::ScheduleDeadline, .connectionId = connectionId_, .deviceId = device.id, .commandId = operation.command.id, .deadlineToken = requestDeadline_, .deadlineAfter = deadlineAfter });
    }

    void cancelRequest(std::vector<ProtocolAction>& actions) {
        if (!requestDeadline_) {
            return;
        }
        actions.push_back({ .kind = ProtocolActionKind::CancelDeadline, .connectionId = connectionId_, .deadlineToken = requestDeadline_ });
        requestDeadline_ = 0;
    }

    void schedulePoll(DeviceState& state, std::vector<ProtocolAction>& actions) {
        state.pollDeadline = nextToken_++;
        state.schedule.arm(*state.device, connectionId_, state.pollDeadline, actions);
    }

    void advance(std::vector<ProtocolAction>& actions) {
        if (closed_ || pending_) {
            return;
        }
        for (std::size_t i = 0; i < devices_.size(); ++i) {
            if (!devices_[i].ready && (devices_[i].pollDeadline == 0 || !commands_.empty())) {
                auto bytes = devices_[i].exchange.handshake();
                if (!bytes.empty()) {
                    pending_ = Operation{ .device = i, .phase = Phase::Handshake };
                    send(std::move(bytes), actions);
                    return;
                }
                devices_[i].ready = true;
            }
        }
        if (!commands_.empty()) {
            pending_ = std::move(commands_.front());
            commands_.pop_front();
            auto& operation = *pending_;
            auto& state = devices_[operation.device];
            if (state.pollDeadline) {
                actions.push_back({ .kind = ProtocolActionKind::CancelDeadline, .connectionId = connectionId_, .deadlineToken = state.pollDeadline });
                state.pollDeadline = 0;
            }
            state.cycle.fail();
            state.cycle.finish(actions);
            state.pollIndex = 0;
            state.polling = !state.device->elements.empty();
            send(devices_[operation.device].exchange.write(*operation.element, operation.expected), actions);
            return;
        }
        for (std::size_t count = 0; count < devices_.size(); ++count) {
            const auto i = (roundRobin_ + count) % devices_.size();
            auto& state = devices_[i];
            if (!state.polling) {
                continue;
            }
            if (state.pollIndex >= state.device->elements.size()) {
                state.polling = false;
                schedulePoll(state, actions);
                state.cycle.finish(actions);
                continue;
            }
            if (state.pollIndex == 0) {
                state.schedule.begin();
            }
            pending_ = Operation{ .device = i, .element = &state.device->elements[state.pollIndex], .phase = Phase::Read };
            roundRobin_ = (i + 1) % devices_.size();
            send(state.exchange.read(*pending_->element), actions);
            return;
        }
    }

    void receiveFrame(const ProtocolInput& input, std::span<const std::uint8_t> frame, std::vector<ProtocolAction>& actions) {
        auto& operation = *pending_;
        auto& state = devices_[operation.device];
        if (operation.phase == Phase::Handshake) {
            state.exchange.acceptHandshake(frame);
            cancelRequest(actions);
            state.ready = true;
            pending_.reset();
            return;
        }
        auto reply = state.exchange.response(*operation.element, operation.phase == Phase::Write, frame);
        cancelRequest(actions);
        actions.back().responseSuccess = reply.error.empty();
        if (!reply.error.empty()) {
            if (operation.command.id.empty()) {
                state.cycle.fail();
                ++state.pollIndex;
            } else {
                actions.push_back(commandResult(operation, false, reply.error));
            }
            pending_.reset();
            return;
        }
        operation.rawFrames.push_back(std::make_shared<const message::PacketBytes>(frame.begin(), frame.end()));
        operation.rawPacketIds.push_back(std::string(input.messageId) + ":frame:" + std::to_string(nextPacket_++));
        if (!reply.nextRequest.empty()) {
            send(std::move(reply.nextRequest), actions);
            return;
        }
        if (operation.phase == Phase::Write) {
            operation.phase = Phase::Readback;
            send(state.exchange.read(*operation.element), actions);
            return;
        }
        auto parsed = parsedAction(input, state, operation, reply.data);
        if (operation.phase == Phase::Readback) {
            (void)state.schedule.openFastRead(state.device->commandFastReadDuration);
            actions.push_back(std::move(parsed));
            actions.push_back(commandResult(operation, reply.data == operation.expected, "polling_readback_mismatch"));
        } else {
            state.cycle.observe(std::move(parsed), actions);
            ++state.pollIndex;
        }
        pending_.reset();
    }

    ProtocolAction parsedAction(const ProtocolInput& input, const DeviceState& state, Operation& operation, std::span<const std::uint8_t> data) {
        const auto& device = *state.device;
        const auto& element = *operation.element;
        message::ParsedDeviceMessage message;
        message.causationId = operation.command.id.empty() ? std::string(input.messageId) : operation.command.id;
        message.linkId = link_.id;
        message.deviceId = device.id;
        message.modelId = device.modelId;
        message.deviceCode = device.code;
        message.protocol = device.protocol;
        message.connectionId = connectionId_;
        message.occurredAtMs = input.receivedAtMs;
        message.observedAtMs = input.receivedAtMs;
        message.storagePolicy = device.storagePolicy;
        message.storageIntervalSeconds = device.storageIntervalSeconds;
        message.onlineWindowMs = std::clamp<std::int64_t>(device.onlineTimeout, 1, 86400) * 1000;
        message.source = "query";
        message.rawPayloads = std::move(operation.rawFrames);
        message.rawPacketIds = std::move(operation.rawPacketIds);
        auto report = message::makeReport("POLL");
        message::ReportedPoint& sample = report->ensure<"values">().insert_or_assign(element.id);
        sample.set<"name">(element.name);
        sample.set<"unit">(element.unit);
        sample.set<"value">(ruvia::json_value::parse(state.exchange.decode(element, data)).value());
        message.report = std::move(report);
        return { .kind = ProtocolActionKind::PublishParsed, .connectionId = connectionId_, .deviceId = device.id, .deviceCode = device.code, .parsed = std::move(message), .responseSuccess = true };
    }

    ProtocolAction commandResult(const Operation& operation, bool success, std::string_view reason) const {
        const auto& device = *devices_[operation.device].device;
        return { .kind = success ? ProtocolActionKind::CompleteCommand : ProtocolActionKind::FailCommand,
                 .connectionId = connectionId_,
                 .deviceId = device.id,
                 .deviceCode = device.code,
                 .commandId = operation.command.id,
                 .reason = success ? "" : std::string(reason),
                 .responseSuccess = success };
    }

    void terminate(std::string_view reason, std::vector<ProtocolAction>& actions) {
        if (closed_) {
            return;
        }
        closed_ = true;
        cancelRequest(actions);
        if (pending_ && !pending_->command.id.empty()) {
            actions.push_back(commandResult(*pending_, false, reason));
        }
        for (const auto& command : commands_) {
            actions.push_back(commandResult(command, false, reason));
        }
        for (auto& state : devices_) {
            state.cycle.fail();
            state.cycle.finish(actions);
            if (state.pollDeadline) {
                actions.push_back({ .kind = ProtocolActionKind::CancelDeadline, .connectionId = connectionId_, .deadlineToken = state.pollDeadline });
            }
        }
        pending_.reset();
        commands_.clear();
        buffer_.clear_retaining_small(0);
    }

    void close(std::string_view reason, std::vector<ProtocolAction>& actions) {
        std::erase_if(actions, [](const auto& action) {
            return action.kind == ProtocolActionKind::Send || action.kind == ProtocolActionKind::ScheduleDeadline;
        });
        terminate(reason, actions);
        actions.push_back({ .kind = ProtocolActionKind::Close, .connectionId = connectionId_, .reason = std::string(reason), .responseSuccess = false });
    }

    LinkDefinition link_;
    std::string connectionId_;
    std::shared_ptr<const RuntimeSnapshot> snapshot_;
    std::vector<const DeviceDefinition*> candidates_;
    std::vector<DeviceState> devices_;
    std::deque<Operation> commands_;
    std::optional<Operation> pending_;
    ruvia::http_io_buffer buffer_;
    std::uint64_t nextToken_ = 1, requestDeadline_ = 0, nextPacket_ = 0;
    std::size_t roundRobin_ = 0;
    bool closed_ = false;
};

} // namespace service::collector::polling
