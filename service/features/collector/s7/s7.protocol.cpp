#include "service/features/collector/s7/s7.protocol.h"

#include <ruvia/operation_options.h>

#include "service/common/telemetry/parsed.message.h"

namespace service::collector::s7 {

auto Session::decodeRead(const DeviceDefinition& device, std::span<const std::uint8_t> requestWire, std::span<const std::uint8_t> responseWire) -> message::ReportPtr {
    const auto request = requestDescriptor(requestWire);
    if (!request || request->functionCode != kReadFunction || request->items.empty() ||
        detail::be16(requestWire, 2) != requestWire.size() ||
        requestWire.size() != 17U + detail::be16(requestWire, 13) ||
        detail::be16(requestWire, 15) != 0 ||
        !validS7Frame(responseWire) || responseWire.size() < 21 ||
        responseWire[8] != 3 || detail::be16(responseWire, 2) != responseWire.size() ||
        detail::be16(responseWire, 11) != request->pduReference ||
        responseWire[17] != 0 || responseWire[18] != 0 ||
        detail::be16(responseWire, 13) != 2 || responseWire[19] != kReadFunction ||
        responseWire[20] != request->items.size() ||
        responseWire.size() != 21U + detail::be16(responseWire, 15)) {
        throw std::invalid_argument("invalid S7 acquisition exchange");
    }
    const auto payloads = readResponsePayloads(responseWire, 19, 2);
    if (!payloads || payloads->size() != request->items.size()) {
        throw std::invalid_argument("invalid S7 acquisition data");
    }
    for (std::size_t index = 0; index < payloads->size(); ++index) {
        const auto& item = request->items[index];
        const auto width = item.wordLength == 1 ? (item.amount + 7U) / 8U
                                                : item.amount * ((item.wordLength == 0x1c || item.wordLength == 0x1d) ? 2U : 1U);
        if (item.amount == 0 || (item.wordLength != 1 && item.wordLength != 2 && item.wordLength != 0x1c && item.wordLength != 0x1d) || (*payloads)[index].size() != width) {
            throw std::invalid_argument("S7 acquisition length mismatch");
        }
    }
    return decodeValues(device, *payloads, *request, true);
}

Session::Session(LinkDefinition link, std::string connectionId, std::string targetId, std::shared_ptr<const RuntimeSnapshot> snapshot, std::vector<const DeviceDefinition*> devices)
    : link_(std::move(link)), connectionId_(std::move(connectionId)),
      targetId_(std::move(targetId)), snapshot_(std::move(snapshot)),
      devices_(std::move(devices)) {
    for (const auto* device : devices_) {
        devicesById_.emplace(device->id, device);
        devicesByCode_.emplace(device->code, device);
        queues_.try_emplace(device->id);
    }
    if (link_.mode == "TCP Client") {
        for (const auto* device : devices_) {
            if (device->targetId == targetId_) {
                device_ = device;
                state_ = State::Idle;
                break;
            }
        }
    }
}

auto Session::connected() -> std::vector<ProtocolAction> {
    if (!device_) {
        return {};
    }
    std::vector<ProtocolAction> actions;
    if (staggerFirstPoll(link_, *device_, *snapshot_)) {
        schedulePoll(actions);
    } else {
        pollPending_ = !device_->elements.empty();
        appendHandshake(actions);
    }
    return actions;
}

auto Session::consume(const ProtocolInput& input) -> std::vector<ProtocolAction> {
    std::vector<ProtocolAction> actions;
    std::vector<std::uint8_t> bytes(input.bytes.begin(), input.bytes.end());
    if (link_.mode == "TCP Server") {
        const auto registration = matchRegistration(bytes);
        if (registration.conflict) {
            return { { .kind = ProtocolActionKind::Close,
                       .connectionId = connectionId_,
                       .reason = "s7_registration_conflict" } };
        }
        if (!device_ && registration.device) {
            device_ = registration.device;
            state_ = State::Idle;
            actions.push_back(bindAction(*device_));
            pollPending_ = !device_->elements.empty();
            appendHandshake(actions);
            bytes = std::move(registration.payload);
            if (bytes.empty()) {
                return actions;
            }
        } else if (device_ && registration.device) {
            if (registration.device != device_) {
                return { { .kind = ProtocolActionKind::Close,
                           .connectionId = connectionId_,
                           .reason = "s7_registration_conflict" } };
            }
            bytes = std::move(registration.payload);
            if (bytes.empty()) {
                return actions;
            }
        } else if (isHeartbeat(bytes)) {
            return actions;
        }
    } else if (isHeartbeat(bytes)) {
        return actions;
    }
    if (!device_) {
        return actions;
    }

    if (receiveBuffer_.size() > kMaximumReceiveBuffer ||
        bytes.size() > kMaximumReceiveBuffer - receiveBuffer_.size()) {
        receiveBuffer_.clear();
        actions.push_back({ .kind = ProtocolActionKind::Close, .connectionId = connectionId_, .reason = "s7_receive_buffer_overflow" });
        return actions;
    }
    receiveBuffer_.insert(receiveBuffer_.end(), bytes.begin(), bytes.end());
    for (auto& frame : extractFrames()) {
        auto next = consumeFrame(input, std::move(frame));
        if (!next.empty()) {
            next.front().responseSuccess = std::none_of(next.begin(), next.end(), [](const auto& action) {
                return action.kind == ProtocolActionKind::FailCommand || action.kind == ProtocolActionKind::Close;
            });
        }
        actions.insert(actions.end(), std::make_move_iterator(next.begin()), std::make_move_iterator(next.end()));
    }
    return actions;
}

auto Session::disconnected(std::string_view reason) -> std::vector<ProtocolAction> {
    std::vector<ProtocolAction> actions;
    pollCycle_.fail();
    pollCycle_.finish(actions);
    if (deadlineToken_ != 0) {
        actions.push_back({ .kind = ProtocolActionKind::CancelDeadline, .connectionId = connectionId_, .deadlineToken = deadlineToken_ });
    }
    if (pollDeadlineToken_ != 0) {
        actions.push_back({ .kind = ProtocolActionKind::CancelDeadline, .connectionId = connectionId_, .deadlineToken = pollDeadlineToken_ });
    }
    if (inflight_) {
        actions.push_back(failAction(*inflight_, reason));
    }
    if (discovery_) {
        actions.push_back({ .kind = ProtocolActionKind::CancelDeadline, .connectionId = connectionId_, .deadlineToken = discovery_->deadlineToken });
        actions.push_back({ .kind = ProtocolActionKind::FailCommand, .connectionId = connectionId_, .commandId = discovery_->commandId, .reason = std::string(reason) });
        discovery_.reset();
    }
    for (auto& [deviceId, queue] : queues_) {
        (void)deviceId;
        appendFailures(queue.highWrites, reason, actions);
        appendFailures(queue.highReads, reason, actions);
        appendFailures(queue.normalWrites, reason, actions);
        appendFailures(queue.normalReads, reason, actions);
    }
    inflight_.reset();
    directProbeRequest_.reset();
    receiveBuffer_.clear();
    state_ = State::Closed;
    pollPending_ = false;
    deadlineToken_ = 0;
    pollDeadlineToken_ = 0;
    nextPduReference_ = 0;
    cotpClientReference_ = 0;
    cotpServerReference_ = 0;
    return actions;
}

auto Session::execute(ProtocolCommand command) -> std::vector<ProtocolAction> {
    if (command.kind == "discovery") {
        if (link_.mode != "TCP Server") {
            return { { .kind = ProtocolActionKind::FailCommand,
                       .connectionId = connectionId_,
                       .commandId = std::move(command.id),
                       .reason = "s7_discovery_requires_server" } };
        }
        if (device_) {
            return { { .kind = ProtocolActionKind::CompleteCommand,
                       .connectionId = connectionId_,
                       .deviceId = device_->id,
                       .deviceCode = device_->code,
                       .commandId = std::move(command.id),
                       .reason = "discovery_already_registered" } };
        }
        if (discovery_) {
            return { { .kind = ProtocolActionKind::FailCommand,
                       .connectionId = connectionId_,
                       .commandId = std::move(command.id),
                       .reason = "s7_discovery_busy" } };
        }
        if (command.payload.empty()) {
            return { { .kind = ProtocolActionKind::FailCommand,
                       .connectionId = connectionId_,
                       .commandId = std::move(command.id),
                       .reason = "s7_discovery_payload_empty" } };
        }
        const auto token = nextDeadlineToken_++;
        const auto timeout = std::clamp(command.timeout, std::chrono::milliseconds(100), std::chrono::milliseconds(60000));
        discovery_ = Discovery{ command.id, token };
        return { { .kind = ProtocolActionKind::Send,
                   .connectionId = connectionId_,
                   .commandId = command.id,
                   .bytes = std::move(command.payload) },
                 { .kind = ProtocolActionKind::ScheduleDeadline,
                   .connectionId = connectionId_,
                   .commandId = command.id,
                   .deadlineToken = token,
                   .deadlineAfter = timeout } };
    }
    const auto* device = findDevice(command);
    if (!device || device != device_) {
        return { { .kind = ProtocolActionKind::FailCommand,
                   .connectionId = connectionId_,
                   .deviceId = std::move(command.deviceId),
                   .deviceCode = std::move(command.deviceCode),
                   .commandId = std::move(command.id),
                   .reason = "s7_device_offline" } };
    }
    if (command.payload.empty() && !command.elements.empty()) {
        try {
            compileElementCommand(*device, command);
        } catch (const std::exception& error) {
            return { { .kind = ProtocolActionKind::FailCommand,
                       .connectionId = connectionId_,
                       .deviceId = device->id,
                       .deviceCode = device->code,
                       .commandId = std::move(command.id),
                       .reason = error.what() } };
        }
    }
    const auto descriptor = requestDescriptor(command.payload);
    if (!descriptor) {
        return { { .kind = ProtocolActionKind::FailCommand,
                   .connectionId = connectionId_,
                   .deviceId = device->id,
                   .deviceCode = device->code,
                   .commandId = std::move(command.id),
                   .reason = "s7_command_frame_invalid" } };
    }
    if (descriptor->functionCode == kWriteFunction && command.readbackPayload.empty()) {
        return { { .kind = ProtocolActionKind::FailCommand,
                   .connectionId = connectionId_,
                   .deviceId = device->id,
                   .deviceCode = device->code,
                   .commandId = std::move(command.id),
                   .reason = "s7_write_readback_required" } };
    }
    auto& queue = queues_.at(device->id);
    if (queue.size() >= kMaximumDeviceQueue) {
        return { { .kind = ProtocolActionKind::FailCommand,
                   .connectionId = connectionId_,
                   .deviceId = device->id,
                   .deviceCode = device->code,
                   .commandId = std::move(command.id),
                   .reason = "s7_device_queue_full" } };
    }
    const auto isWrite = descriptor->functionCode == kWriteFunction || !command.elements.empty();
    auto& target = command.highPriority
        ? (isWrite ? queue.highWrites : queue.highReads)
        : (isWrite ? queue.normalWrites : queue.normalReads);
    target.push_back(std::move(command));
    std::vector<ProtocolAction> actions;
    appendNext(actions);
    return actions;
}

auto Session::cancelSend(std::string_view commandId) -> std::vector<ProtocolAction> {
    if (discovery_ && discovery_->commandId == commandId) {
        const auto token = discovery_->deadlineToken;
        discovery_.reset();
        return { { .kind = ProtocolActionKind::CancelDeadline, .connectionId = connectionId_, .deadlineToken = token } };
    }
    if (!inflight_ || inflight_->command.id != commandId) {
        return {};
    }
    std::vector<ProtocolAction> actions{ { .kind = ProtocolActionKind::CancelDeadline, .connectionId = connectionId_, .deadlineToken = std::exchange(deadlineToken_, 0) } };
    auto cancelled = std::move(*inflight_);
    inflight_.reset();
    finishCompletedOperation(cancelled.command, actions);
    return actions;
}

auto Session::deadline(std::uint64_t token) -> std::vector<ProtocolAction> {
    if (discovery_ && token == discovery_->deadlineToken) {
        auto failed = std::move(*discovery_);
        discovery_.reset();
        return { { .kind = ProtocolActionKind::FailCommand,
                   .connectionId = connectionId_,
                   .commandId = std::move(failed.commandId),
                   .reason = "s7_discovery_window_empty" } };
    }
    if (token != 0 && token == pollDeadlineToken_) {
        pollDeadlineToken_ = 0;
        std::vector<ProtocolAction> actions;
        if (pollSchedule_.missed() || inflight_ || deadlineToken_ != 0) {
            schedulePoll(actions);
        } else {
            pollPending_ = true;
            appendNext(actions);
        }
        return actions;
    }
    if (token == 0 || token != deadlineToken_) {
        return {};
    }
    deadlineToken_ = 0;
    if (state_ == State::WaitCotp || state_ == State::WaitSetup) {
        if (device_ && probeModeEquals(*device_, "AUTO")) {
            std::vector<ProtocolAction> actions;
            appendDirectProbe(actions);
            return actions;
        }
        return failHandshake("s7_handshake_timeout");
    }
    if (state_ == State::WaitDirectProbe) {
        return failHandshake("s7_direct_probe_timeout");
    }
    if (!inflight_) {
        return {};
    }
    if (inflight_->phase == Phase::Write) {
        inflight_->writeAckMissing = true;
        return startReadback();
    }
    // A timed-out S7 request leaves the negotiated COTP/S7 session in an unknown state.
    // Complete through the common path so ISO-DR is sent and the next operation handshakes.
    auto failed = std::move(*inflight_);
    inflight_.reset();
    const auto failureReason = failed.writeAckMissing
        ? "write_ack_missing:s7_readback_timeout"
        : failed.phase == Phase::Readback ? "s7_readback_timeout"
                                          : "s7_response_timeout";
    std::vector<ProtocolAction> actions{ failAction(failed, failureReason) };
    finishCompletedOperation(failed.command, actions);
    return actions;
}

auto Session::requestHeader(std::uint16_t reference, std::uint16_t parameterLength, std::uint16_t dataLength) -> std::vector<std::uint8_t> {
    const auto totalLength = static_cast<std::uint16_t>(17 + parameterLength + dataLength);
    return { 0x03,
             0x00,
             static_cast<std::uint8_t>(totalLength >> 8U),
             static_cast<std::uint8_t>(totalLength),
             0x02,
             0xF0,
             0x80,
             0x32,
             0x01,
             0x00,
             0x00,
             static_cast<std::uint8_t>(reference >> 8U),
             static_cast<std::uint8_t>(reference),
             static_cast<std::uint8_t>(parameterLength >> 8U),
             static_cast<std::uint8_t>(parameterLength),
             static_cast<std::uint8_t>(dataLength >> 8U),
             static_cast<std::uint8_t>(dataLength) };
}

auto Session::itemParameter(const ElementDefinition& element, bool byteAccess) -> std::vector<std::uint8_t> {
    const auto bitAccess = element.dataType == "BOOL" && !byteAccess;
    const auto wordLength = static_cast<std::uint8_t>(bitAccess ? 0x01 : 0x02);
    const auto amount = static_cast<std::uint16_t>(
        bitAccess ? 1 : std::clamp<std::int64_t>(element.size, 1, 65535)
    );
    const auto area = detail::areaCode(element.area);
    if (area == 0) {
        throw std::invalid_argument("command_invalid: unsupported S7 area");
    }
    const auto bitAddress = static_cast<std::uint32_t>(std::clamp<std::int64_t>(
        bitAccess ? element.start * 8 + element.startBit : element.start * 8,
        0,
        0xFFFFFF
    ));
    return { 0x12,
             0x0A,
             0x10,
             wordLength,
             static_cast<std::uint8_t>(amount >> 8U),
             static_cast<std::uint8_t>(amount),
             static_cast<std::uint8_t>(detail::dbNumber(element) >> 8U),
             static_cast<std::uint8_t>(detail::dbNumber(element)),
             area,
             static_cast<std::uint8_t>(bitAddress >> 16U),
             static_cast<std::uint8_t>(bitAddress >> 8U),
             static_cast<std::uint8_t>(bitAddress) };
}

auto Session::buildElementRead(const ElementDefinition& element, bool byteAccess) -> std::vector<std::uint8_t> {
    auto frame = requestHeader(0, 14, 0);
    frame.push_back(kReadFunction);
    frame.push_back(1);
    const auto item = itemParameter(element, byteAccess);
    frame.insert(frame.end(), item.begin(), item.end());
    return frame;
}

auto Session::buildElementWrite(const ElementDefinition& element, std::span<const std::uint8_t> value, bool byteAccess) -> std::vector<std::uint8_t> {
    const bool isBit = element.dataType == "BOOL" && !byteAccess;
    if (value.size() > (isBit ? std::size_t{ 65531 } : std::size_t{ 8191 })) {
        throw std::invalid_argument("command_invalid: S7 write payload exceeds PDU field limit");
    }
    const auto dataLength = static_cast<std::uint16_t>(4 + value.size());
    auto frame = requestHeader(0, 14, dataLength);
    frame.push_back(kWriteFunction);
    frame.push_back(1);
    const auto item = itemParameter(element, byteAccess);
    frame.insert(frame.end(), item.begin(), item.end());
    frame.push_back(0);
    frame.push_back(isBit ? 0x03 : 0x04);
    const auto encodedLength = static_cast<std::uint16_t>(
        isBit ? value.size() : value.size() * 8
    );
    frame.push_back(static_cast<std::uint8_t>(encodedLength >> 8U));
    frame.push_back(static_cast<std::uint8_t>(encodedLength));
    frame.insert(frame.end(), value.begin(), value.end());
    return frame;
}

auto Session::compileElementCommand(const DeviceDefinition& device, ProtocolCommand& command) -> void {
    const auto resolved = command::resolve(device, command.elements);
    if (resolved.elements.size() != 1) {
        throw std::invalid_argument(
            "command_invalid: one S7 task must contain exactly one element"
        );
    }
    const auto& element = *resolved.elements.front().definition;
    const auto& value = resolved.elements.front().value;
    if (element.dataType == "BOOL") {
        command.payload = buildElementRead(element, true);
        command.expectedValue = value;
        return;
    }
    auto encoded = detail::encodeValue(element, value);
    command.payload = buildElementWrite(element, encoded);
    command.readbackPayload = buildElementRead(element);
    command.expectedReadbackData = std::move(encoded);
    command.expectedValue = value;
}

auto Session::matchRegistration(const std::vector<std::uint8_t>& bytes) const -> RegistrationMatch {
    RegistrationMatch result;
    const DeviceDefinition* exact = nullptr;
    const DeviceDefinition* prefixed = nullptr;
    std::size_t prefixLength = 0;
    for (const auto* device : devices_) {
        if (device->registrationBytes.empty()) {
            continue;
        }
        if (bytes == device->registrationBytes) {
            if (exact && exact->id != device->id) {
                result.conflict = true;
                return result;
            }
            exact = device;
            continue;
        }
        if (bytes.size() > device->registrationBytes.size() &&
            std::equal(device->registrationBytes.begin(), device->registrationBytes.end(), bytes.begin())) {
            if (prefixed && device->registrationBytes.size() == prefixLength &&
                prefixed->id != device->id) {
                result.conflict = true;
                return result;
            }
            if (!prefixed || device->registrationBytes.size() > prefixLength) {
                prefixed = device;
                prefixLength = device->registrationBytes.size();
            }
        }
    }
    if (exact) {
        result.device = exact;
        return result;
    }
    if (prefixed) {
        result.device = prefixed;
        result.payload.assign(bytes.begin() + static_cast<std::ptrdiff_t>(prefixLength), bytes.end());
    }
    return result;
}

auto Session::isHeartbeat(const std::vector<std::uint8_t>& bytes) const -> bool {
    if (device_) {
        return !device_->heartbeatBytes.empty() && bytes == device_->heartbeatBytes;
    }
    return std::any_of(devices_.begin(), devices_.end(), [&](const auto* device) {
        return !device->heartbeatBytes.empty() && bytes == device->heartbeatBytes;
    });
}

auto Session::appendHandshake(std::vector<ProtocolAction>& actions) -> void {
    if (!device_ || state_ == State::WaitCotp || state_ == State::WaitSetup ||
        state_ == State::WaitDirectProbe || state_ == State::Ready || state_ == State::Closed) {
        return;
    }
    if (pollPending_) {
        pollSchedule_.begin();
    }
    sessionAcquisitionId_ = pollCycle_.id(connectionId_);
    const auto& queue = queues_.at(device_->id);
    for (const auto* commands : { &queue.highWrites, &queue.highReads, &queue.normalWrites, &queue.normalReads }) {
        if (commands->empty()) {
            continue;
        }
        if (commands->front().kind != "poll") {
            sessionAcquisitionId_ = commands->front().id;
        }
        break;
    }
    nextPduReference_ = 0;
    negotiatedPduLength_ = kDefaultPduRequestLength;
    cotpClientReference_ = 0;
    cotpServerReference_ = 0;
    if (probeModeEquals(*device_, "COMPATIBLE")) {
        appendDirectProbe(actions);
        return;
    }
    state_ = State::WaitCotp;
    deadlineToken_ = nextDeadlineToken_++;
    actions.push_back({ .kind = ProtocolActionKind::Send, .connectionId = connectionId_, .deviceId = device_->id, .deviceCode = device_->code, .bytes = buildCotpRequest(*device_), .acquisitionId = sessionAcquisitionId_ });
    actions.push_back({ .kind = ProtocolActionKind::ScheduleDeadline, .connectionId = connectionId_, .deadlineToken = deadlineToken_, .deadlineAfter = std::chrono::milliseconds(std::clamp<std::int64_t>(device_->s7HandshakeTimeoutMs, 1000, 30000)) });
}

auto Session::buildCotpRequest(const DeviceDefinition& device) -> std::vector<std::uint8_t> {
    const auto local = detail::localTsap(device);
    const auto remote = detail::remoteTsap(device);
    return { 0x03,
             0x00,
             0x00,
             0x16,
             0x11,
             0xE0,
             0x00,
             0x00,
             0x00,
             0x01,
             0x00,
             0xC0,
             0x01,
             0x0A,
             0xC1,
             0x02,
             static_cast<std::uint8_t>(local >> 8U),
             static_cast<std::uint8_t>(local),
             0xC2,
             0x02,
             static_cast<std::uint8_t>(remote >> 8U),
             static_cast<std::uint8_t>(remote) };
}

auto Session::buildSetupRequest() -> std::vector<std::uint8_t> {
    const auto reference = nextReference();
    const auto requestedPdu = static_cast<std::uint16_t>(kDefaultPduRequestLength);
    return { 0x03,
             0x00,
             0x00,
             0x19,
             0x02,
             0xF0,
             0x80,
             0x32,
             0x01,
             0x00,
             0x00,
             static_cast<std::uint8_t>(reference >> 8U),
             static_cast<std::uint8_t>(reference),
             0x00,
             0x08,
             0x00,
             0x00,
             0xF0,
             0x00,
             0x00,
             0x01,
             0x00,
             0x01,
             static_cast<std::uint8_t>(requestedPdu >> 8U),
             static_cast<std::uint8_t>(requestedPdu) };
}

auto Session::appendDirectProbe(std::vector<ProtocolAction>& actions) -> void {
    if (!device_) {
        return;
    }
    auto commands = pollCommands(*device_);
    if (commands.empty()) {
        auto failed = failHandshake("s7_direct_probe_unavailable");
        actions.insert(actions.end(), std::make_move_iterator(failed.begin()), std::make_move_iterator(failed.end()));
        return;
    }
    auto payload = std::move(commands.front().payload);
    if (payload.size() < 31) {
        auto failed = failHandshake("s7_direct_probe_unavailable");
        actions.insert(actions.end(), std::make_move_iterator(failed.begin()), std::make_move_iterator(failed.end()));
        return;
    }
    payload.resize(31);
    payload[2] = 0x00;
    payload[3] = 0x1F;
    payload[13] = 0x00;
    payload[14] = 0x0E;
    payload[18] = 0x01;
    setPduReference(payload, nextReference());
    directProbeRequest_ = requestDescriptor(payload);
    if (!directProbeRequest_) {
        auto failed = failHandshake("s7_direct_probe_unavailable");
        actions.insert(actions.end(), std::make_move_iterator(failed.begin()), std::make_move_iterator(failed.end()));
        return;
    }
    state_ = State::WaitDirectProbe;
    deadlineToken_ = nextDeadlineToken_++;
    actions.push_back({ .kind = ProtocolActionKind::Send, .connectionId = connectionId_, .deviceId = device_->id, .deviceCode = device_->code, .bytes = std::move(payload), .acquisitionId = sessionAcquisitionId_ });
    actions.push_back({ .kind = ProtocolActionKind::ScheduleDeadline, .connectionId = connectionId_, .deadlineToken = deadlineToken_, .deadlineAfter = std::chrono::milliseconds(std::clamp<std::int64_t>(device_->s7DirectProbeTimeoutMs, 1000, 30000)) });
}

auto Session::extractFrames() -> std::vector<std::vector<std::uint8_t>> {
    std::vector<std::vector<std::uint8_t>> frames;
    std::size_t readOffset = 0;
    while (receiveBuffer_.size() - readOffset >= 4) {
        if (receiveBuffer_[readOffset] != 0x03 || receiveBuffer_[readOffset + 1] != 0x00) {
            ++readOffset;
            continue;
        }
        const auto length = detail::be16(std::span(receiveBuffer_).subspan(readOffset), 2);
        if (length < 7 || length > negotiatedPduLength_ + 64) {
            ++readOffset;
            continue;
        }
        if (receiveBuffer_.size() - readOffset < length) {
            break;
        }
        frames.emplace_back(receiveBuffer_.begin() + static_cast<std::ptrdiff_t>(readOffset), receiveBuffer_.begin() + static_cast<std::ptrdiff_t>(readOffset + length));
        readOffset += length;
    }
    if (readOffset > 0) {
        receiveBuffer_.erase(receiveBuffer_.begin(), receiveBuffer_.begin() + static_cast<std::ptrdiff_t>(readOffset));
    }
    return frames;
}

auto Session::consumeFrame(const ProtocolInput& input, std::vector<std::uint8_t> frame) -> std::vector<ProtocolAction> {
    if (state_ == State::WaitCotp) {
        if (frame.size() < 11 || frame[5] != 0xD0) {
            return failHandshake("s7_cotp_confirm_invalid");
        }
        cotpClientReference_ = detail::be16(frame, 6);
        cotpServerReference_ = detail::be16(frame, 8);
        std::vector<ProtocolAction> actions;
        state_ = State::WaitSetup;
        actions.push_back({ .kind = ProtocolActionKind::Send, .connectionId = connectionId_, .deviceId = device_->id, .deviceCode = device_->code, .bytes = buildSetupRequest(), .acquisitionId = sessionAcquisitionId_ });
        return actions;
    }
    if (state_ == State::WaitSetup) {
        if (!validS7Frame(frame) || frame.size() < 27 || frame[17] != 0 ||
            frame[18] != 0 || frame[19] != 0xF0) {
            return failHandshake("s7_setup_response_invalid");
        }
        negotiatedPduLength_ =
            std::clamp<std::size_t>(detail::be16(frame, frame.size() - 2), 240, 4096);
        std::vector<ProtocolAction> actions{ { .kind = ProtocolActionKind::CancelDeadline,
                                               .connectionId = connectionId_,
                                               .deadlineToken = deadlineToken_ } };
        deadlineToken_ = 0;
        state_ = State::Ready;
        if (link_.mode == "TCP Client") {
            actions.push_back(bindAction(*device_));
        }
        if (discovery_) {
            actions.push_back({ .kind = ProtocolActionKind::CancelDeadline, .connectionId = connectionId_, .deadlineToken = discovery_->deadlineToken });
            actions.push_back({ .kind = ProtocolActionKind::CompleteCommand, .connectionId = connectionId_, .deviceId = device_->id, .deviceCode = device_->code, .commandId = discovery_->commandId, .reason = "discovery_device_ready" });
            discovery_.reset();
        }
        preparePendingPoll();
        appendNext(actions);
        return actions;
    }
    if (state_ == State::WaitDirectProbe) {
        if (!directProbeRequest_ || !validS7Frame(frame)) {
            return failHandshake("s7_direct_probe_response_invalid");
        }
        const auto parameterLength = detail::be16(frame, 13);
        const auto parameterOffset = frame[8] == 0x03 ? 19U : 17U;
        if (detail::be16(frame, 11) != directProbeRequest_->pduReference ||
            parameterLength < 2 || parameterOffset + parameterLength > frame.size() ||
            frame[parameterOffset] != kReadFunction || frame[17] != 0 || frame[18] != 0 ||
            !readResponsePayloads(frame, parameterOffset, parameterLength)) {
            return failHandshake("s7_direct_probe_response_invalid");
        }
        std::vector<ProtocolAction> actions{ { .kind = ProtocolActionKind::CancelDeadline,
                                               .connectionId = connectionId_,
                                               .deadlineToken = deadlineToken_ } };
        deadlineToken_ = 0;
        directProbeRequest_.reset();
        state_ = State::Ready;
        if (link_.mode == "TCP Client") {
            actions.push_back(bindAction(*device_));
        }
        preparePendingPoll();
        appendNext(actions);
        return actions;
    }
    if (state_ != State::Ready || !inflight_ || !validS7Frame(frame)) {
        return {};
    }
    const auto pduReference = detail::be16(frame, 11);
    const auto parameterLength = detail::be16(frame, 13);
    const auto parameterOffset = frame[8] == 0x03 ? 19U : 17U;
    if (pduReference != inflight_->request.pduReference || parameterLength == 0 ||
        parameterOffset + parameterLength > frame.size() ||
        frame[parameterOffset] != inflight_->request.functionCode) {
        return {};
    }

    std::vector<ProtocolAction> actions{ { .kind = ProtocolActionKind::CancelDeadline,
                                           .connectionId = connectionId_,
                                           .deadlineToken = deadlineToken_ } };
    deadlineToken_ = 0;
    if (frame[17] != 0 || frame[18] != 0) {
        auto failed = std::move(*inflight_);
        inflight_.reset();
        actions.push_back(failAction(failed, "s7_protocol_error"));
        finishCompletedOperation(failed.command, actions);
        return actions;
    }
    if (inflight_->phase == Phase::Write) {
        auto readback = startReadback();
        actions.insert(actions.end(), std::make_move_iterator(readback.begin()), std::make_move_iterator(readback.end()));
        return actions;
    }
    const auto payloads = readResponsePayloads(frame, parameterOffset, parameterLength);
    if (!payloads) {
        auto failed = std::move(*inflight_);
        inflight_.reset();
        actions.push_back(failAction(failed, "s7_read_response_invalid"));
        finishCompletedOperation(failed.command, actions);
        return actions;
    }
    if (inflight_->phase == Phase::PrepareWrite) {
        if (!inflight_->boolElement || payloads->size() != 1 || payloads->front().empty()) {
            auto failed = std::move(*inflight_);
            inflight_.reset();
            actions.push_back(failAction(failed, "s7_bool_prepare_read_invalid"));
            finishCompletedOperation(failed.command, actions);
            return actions;
        }
        auto value = payloads->front();
        const auto bit = static_cast<unsigned>(
            std::clamp<std::int64_t>(inflight_->boolElement->startBit, 0, 7)
        );
        if (inflight_->desiredBool) {
            value[0] = static_cast<std::uint8_t>(value[0] | (1U << bit));
        } else {
            value[0] = static_cast<std::uint8_t>(value[0] & ~(1U << bit));
        }
        inflight_->command.readbackPayload = buildElementRead(*inflight_->boolElement, true);
        auto write = buildElementWrite(*inflight_->boolElement, value, true);
        setPduReference(write, nextReference());
        const auto descriptor = requestDescriptor(write);
        if (!descriptor || descriptor->functionCode != kWriteFunction) {
            auto failed = std::move(*inflight_);
            inflight_.reset();
            actions.push_back(failAction(failed, "s7_bool_write_frame_invalid"));
            finishCompletedOperation(failed.command, actions);
            return actions;
        }
        const auto remaining = *ruvia::operation_deadline(inflight_->totalDeadline).remaining();
        if (remaining == std::chrono::milliseconds::zero()) {
            auto failed = std::move(*inflight_);
            inflight_.reset();
            actions.push_back(failAction(failed, "s7_response_timeout"));
            finishCompletedOperation(failed.command, actions);
            return actions;
        }
        const auto deadlineAfter = (std::min)(inflight_->command.timeout, remaining);
        inflight_->command.payload = std::move(write);
        inflight_->request = *descriptor;
        inflight_->phase = Phase::Write;
        deadlineToken_ = nextDeadlineToken_++;
        actions.push_back({ .kind = ProtocolActionKind::Send, .connectionId = connectionId_, .deviceId = inflight_->device->id, .deviceCode = inflight_->device->code, .commandId = inflight_->command.id, .bytes = inflight_->command.payload, .acquisitionId = inflight_->command.kind == "poll" ? pollCycle_.id(connectionId_) : inflight_->command.id });
        actions.push_back({ .kind = ProtocolActionKind::ScheduleDeadline, .connectionId = connectionId_, .commandId = inflight_->command.id, .deadlineToken = deadlineToken_, .deadlineAfter = deadlineAfter });
        return actions;
    }
    auto parsed = parsedAction(input, *inflight_->device, frame, *payloads, inflight_->request, inflight_->command.id);
    if (inflight_->phase == Phase::Readback) {
        openFastRead(actions);
    }
    if (inflight_->command.kind == "poll") {
        pollCycle_.observe(std::move(parsed), actions);
    } else {
        actions.push_back(std::move(parsed));
    }
    if (inflight_->phase == Phase::Readback && inflight_->boolElement) {
        const auto bit = static_cast<unsigned>(
            std::clamp<std::int64_t>(inflight_->boolElement->startBit, 0, 7)
        );
        const auto valid = payloads->size() == 1 && !payloads->front().empty();
        const auto actual = valid && (payloads->front()[0] & (1U << bit)) != 0;
        if (!valid || actual != inflight_->desiredBool) {
            auto failed = std::move(*inflight_);
            inflight_.reset();
            actions.push_back(failAction(failed, failed.writeAckMissing ? "write_ack_missing:s7_readback_mismatch" : "s7_readback_mismatch"));
            finishCompletedOperation(failed.command, actions);
            return actions;
        }
    } else if (inflight_->phase == Phase::Readback && !inflight_->command.expectedReadbackData.empty()) {
        std::vector<std::uint8_t> combined;
        for (const auto& payload : *payloads) {
            combined.insert(combined.end(), payload.begin(), payload.end());
        }
        if (combined != inflight_->command.expectedReadbackData) {
            auto failed = std::move(*inflight_);
            inflight_.reset();
            actions.push_back(failAction(failed, failed.writeAckMissing ? "write_ack_missing:s7_readback_mismatch" : "s7_readback_mismatch"));
            finishCompletedOperation(failed.command, actions);
            return actions;
        }
    }
    auto completed = std::move(*inflight_);
    inflight_.reset();
    actions.push_back({ .kind = completed.writeAckMissing ? ProtocolActionKind::FailCommand : ProtocolActionKind::CompleteCommand, .connectionId = connectionId_, .deviceId = completed.device->id, .deviceCode = completed.device->code, .commandId = completed.command.id, .reason = completed.writeAckMissing ? "write_ack_missing" : "" });
    finishCompletedOperation(completed.command, actions);
    return actions;
}

auto Session::requestDescriptor(std::span<const std::uint8_t> frame) -> std::optional<RequestDescriptor> {
    if (!validS7Frame(frame) || frame[8] != 0x01 || frame.size() < 19) {
        return std::nullopt;
    }
    const auto parameterLength = detail::be16(frame, 13);
    if (parameterLength == 0 || 17 + parameterLength > frame.size()) {
        return std::nullopt;
    }
    RequestDescriptor result;
    result.pduReference = detail::be16(frame, 11);
    result.functionCode = frame[17];
    if (result.functionCode != kReadFunction && result.functionCode != kWriteFunction) {
        return std::nullopt;
    }
    if (result.functionCode == kReadFunction) {
        const auto count = frame[18];
        if (parameterLength != static_cast<std::size_t>(2 + count * 12)) {
            return std::nullopt;
        }
        for (std::size_t index = 0; index < count; ++index) {
            const auto offset = 19 + index * 12;
            if (frame[offset] != 0x12 || frame[offset + 1] != 0x0A || frame[offset + 2] != 0x10) {
                return std::nullopt;
            }
            result.items.push_back({ .wordLength = frame[offset + 3], .amount = detail::be16(frame, offset + 4), .dbNumber = detail::be16(frame, offset + 6), .area = frame[offset + 8], .bitAddress = detail::be24(frame, offset + 9) });
        }
    }
    return result;
}

auto Session::setPduReference(std::vector<std::uint8_t>& frame, std::uint16_t reference) -> void {
    if (frame.size() < 13) {
        return;
    }
    frame[11] = static_cast<std::uint8_t>(reference >> 8U);
    frame[12] = static_cast<std::uint8_t>(reference);
}

auto Session::preparePendingPoll() -> void {
    if (!pollPending_ || !device_) {
        return;
    }
    auto& queue = queues_.at(device_->id);
    if (!queue.normalReads.empty() || queue.size() >= kMaximumDeviceQueue) {
        return;
    }
    pollPending_ = false;
    for (auto& command : pollCommands(*device_)) {
        if (queue.size() >= kMaximumDeviceQueue) {
            break;
        }
        queue.normalReads.push_back(std::move(command));
    }
}

auto Session::popQueuedCommand() -> std::optional<ProtocolCommand> {
    if (!device_) {
        return std::nullopt;
    }
    auto& queue = queues_.at(device_->id);
    const auto pop = [](auto& commands) -> std::optional<ProtocolCommand> {
        if (commands.empty()) {
            return std::nullopt;
        }
        auto command = std::move(commands.front());
        commands.pop_front();
        return command;
    };
    if (auto command = pop(queue.highWrites)) {
        return command;
    }
    if (auto command = pop(queue.highReads)) {
        return command;
    }
    if (auto command = pop(queue.normalWrites)) {
        return command;
    }
    return pop(queue.normalReads);
}

auto Session::appendDisconnect(std::vector<ProtocolAction>& actions) -> void {
    if (device_ && cotpClientReference_ != 0 && cotpServerReference_ != 0) {
        actions.push_back(
            { .kind = ProtocolActionKind::Send,
              .connectionId = connectionId_,
              .deviceId = device_->id,
              .deviceCode = device_->code,
              .bytes = { 0x03,
                         0x00,
                         0x00,
                         0x0B,
                         0x06,
                         0x80,
                         static_cast<std::uint8_t>(cotpServerReference_ >> 8U),
                         static_cast<std::uint8_t>(cotpServerReference_),
                         static_cast<std::uint8_t>(cotpClientReference_ >> 8U),
                         static_cast<std::uint8_t>(cotpClientReference_),
                         0x00 },
              .acquisitionId = sessionAcquisitionId_ }
        );
    }
    state_ = State::Idle;
    nextPduReference_ = 0;
    cotpClientReference_ = 0;
    cotpServerReference_ = 0;
    directProbeRequest_.reset();
    if (device_) {
        negotiatedPduLength_ = kDefaultPduRequestLength;
    }
}

auto Session::finishCompletedOperation(const ProtocolCommand& completed, std::vector<ProtocolAction>& actions) -> void {
    if (completed.kind == "poll" && device_) {
        if (std::any_of(actions.begin(), actions.end(), [&](const auto& action) {
                return action.kind == ProtocolActionKind::FailCommand && action.commandId == completed.id;
            })) {
            pollCycle_.fail();
        }
        auto& queue = queues_.at(device_->id);
        const bool highPriorityWaiting = !queue.highWrites.empty() || !queue.highReads.empty();
        if (highPriorityWaiting) {
            if (std::any_of(queue.normalReads.begin(), queue.normalReads.end(), [](const auto& command) {
                    return command.kind == "poll";
                })) {
                pollCycle_.fail();
            }
            std::erase_if(queue.normalReads, [](const auto& command) {
                return command.kind == "poll";
            });
        } else if (!queue.normalReads.empty() && queue.normalReads.front().kind == "poll") {
            appendNext(actions);
            return;
        }
        schedulePoll(actions);
        pollCycle_.finish(actions);
    }
    if (!queues_.empty() && std::any_of(queues_.begin(), queues_.end(), [](const auto& entry) {
            const auto& q = entry.second;
            return !q.highWrites.empty() || !q.highReads.empty() || !q.normalWrites.empty() || !q.normalReads.empty();
        })) {
        appendNext(actions);
        return;
    }
    appendDisconnect(actions);
    appendNext(actions);
}

auto Session::failHandshake(std::string_view reason) -> std::vector<ProtocolAction> {
    const auto expiredToken = deadlineToken_;
    state_ = State::Idle;
    deadlineToken_ = 0;
    directProbeRequest_.reset();
    nextPduReference_ = 0;
    cotpClientReference_ = 0;
    cotpServerReference_ = 0;
    std::vector<ProtocolAction> actions;
    if (!sessionAcquisitionId_.empty()) {
        actions.push_back({ .kind = ProtocolActionKind::FinishAcquisition, .reason = "failed", .acquisitionId = sessionAcquisitionId_ });
    }
    pollCycle_.fail();
    pollCycle_.finish(actions);
    if (expiredToken != 0) {
        actions.push_back({ .kind = ProtocolActionKind::CancelDeadline, .connectionId = connectionId_, .deadlineToken = expiredToken });
    }
    if (pollPending_) {
        pollPending_ = false;
        schedulePoll(actions, std::chrono::milliseconds(kDefaultRetryDelayMs));
    } else if (auto command = popQueuedCommand()) {
        actions.push_back({ .kind = ProtocolActionKind::FailCommand, .connectionId = connectionId_, .deviceId = command->deviceId, .deviceCode = command->deviceCode, .commandId = command->id, .reason = std::string(reason) });
    }
    appendNext(actions);
    return actions;
}

auto Session::schedulePoll(
    std::vector<ProtocolAction>& actions,
    std::optional<std::chrono::milliseconds> delay
) -> void {
    if (!device_ || device_->elements.empty() || pollDeadlineToken_ != 0) {
        return;
    }
    pollDeadlineToken_ = nextDeadlineToken_++;
    pollSchedule_.arm(*device_, connectionId_, pollDeadlineToken_, actions, delay);
}

auto Session::openFastRead(std::vector<ProtocolAction>& actions) -> void {
    if (!pollSchedule_.openFastRead(device_->commandFastReadDuration) || pollDeadlineToken_ == 0) {
        return;
    }
    actions.push_back({ .kind = ProtocolActionKind::CancelDeadline, .connectionId = connectionId_, .deadlineToken = pollDeadlineToken_ });
    pollDeadlineToken_ = 0;
    schedulePoll(actions);
}

auto Session::probeModeEquals(const DeviceDefinition& device, std::string_view expected) -> bool {
    if (device.s7ProbeMode.size() != expected.size()) {
        return false;
    }
    return std::equal(device.s7ProbeMode.begin(), device.s7ProbeMode.end(), expected.begin(), [](char left, char right) {
        return std::toupper(static_cast<unsigned char>(left)) ==
            std::toupper(static_cast<unsigned char>(right));
    });
}

auto Session::pollCommands(const DeviceDefinition& device) -> std::vector<ProtocolCommand> {
    struct ReadSpec {
        std::uint8_t wordLength = 0;
        std::uint16_t amount = 0;
        std::uint16_t db = 0;
        std::uint8_t area = 0;
        std::int64_t start = 0;
        std::uint32_t bitAddress = 0;
        std::size_t responseBytes = 0;
    };

    std::vector<ReadSpec> candidates;
    candidates.reserve(device.elements.size());
    for (const auto& element : device.elements) {
        const auto area = detail::areaCode(element.area);
        if (area == 0) {
            continue;
        }
        const auto timerOrCounter = element.area == "TM" || element.area == "CT";
        const auto size =
            static_cast<std::size_t>(std::clamp<std::int64_t>(element.size, 1, 65535));
        const auto amount = static_cast<std::uint16_t>(
            timerOrCounter ? std::max<std::size_t>(1, (size + 1) / 2) : size
        );
        candidates.push_back(
            { .wordLength = static_cast<std::uint8_t>(element.area == "CT" ? 0x1C : element.area == "TM" ? 0x1D
                                                                                                         : 0x02),
              .amount = amount,
              .db = detail::dbNumber(element),
              .area = area,
              .start = element.start,
              .bitAddress = static_cast<std::uint32_t>(std::clamp<std::int64_t>(
                  timerOrCounter ? element.start : element.start * 8,
                  0,
                  0xFFFFFF
              )),
              .responseBytes = static_cast<std::size_t>(amount) * (timerOrCounter ? 2U : 1U) }
        );
    }
    std::sort(candidates.begin(), candidates.end(), [](const auto& left, const auto& right) {
        if (left.area != right.area) {
            return left.area < right.area;
        }
        if (left.db != right.db) {
            return left.db < right.db;
        }
        if (left.wordLength != right.wordLength) {
            return left.wordLength < right.wordLength;
        }
        if (left.start != right.start) {
            return left.start < right.start;
        }
        return left.amount < right.amount;
    });
    std::vector<ReadSpec> specs;
    for (const auto& candidate : candidates) {
        if (!specs.empty()) {
            auto& current = specs.back();
            const auto currentEnd = current.start + current.amount;
            const auto candidateEnd = candidate.start + candidate.amount;
            if (candidate.area == current.area && candidate.db == current.db &&
                candidate.wordLength == current.wordLength && candidate.start <= currentEnd) {
                if (candidateEnd > currentEnd) {
                    current.amount = static_cast<std::uint16_t>(candidateEnd - current.start);
                    current.responseBytes = static_cast<std::size_t>(current.amount) *
                        (current.wordLength == 0x1C || current.wordLength == 0x1D
                             ? 2U
                             : 1U);
                }
                continue;
            }
        }
        specs.push_back(candidate);
    }

    std::vector<ProtocolCommand> commands;
    std::vector<ReadSpec> batch;
    std::size_t estimatedResponse = 21;
    const auto flush = [&]() {
        if (batch.empty()) {
            return;
        }
        const auto parameterLength = static_cast<std::uint16_t>(2 + batch.size() * 12);
        const auto totalLength = static_cast<std::uint16_t>(17 + parameterLength);
        std::vector<std::uint8_t> payload{ 0x03,
                                           0x00,
                                           static_cast<std::uint8_t>(totalLength >> 8U),
                                           static_cast<std::uint8_t>(totalLength),
                                           0x02,
                                           0xF0,
                                           0x80,
                                           0x32,
                                           0x01,
                                           0x00,
                                           0x00,
                                           0x00,
                                           0x00,
                                           static_cast<std::uint8_t>(parameterLength >> 8U),
                                           static_cast<std::uint8_t>(parameterLength),
                                           0x00,
                                           0x00,
                                           kReadFunction,
                                           static_cast<std::uint8_t>(batch.size()) };
        for (const auto& spec : batch) {
            payload.insert(payload.end(), { 0x12, 0x0A, 0x10, spec.wordLength, static_cast<std::uint8_t>(spec.amount >> 8U), static_cast<std::uint8_t>(spec.amount), static_cast<std::uint8_t>(spec.db >> 8U), static_cast<std::uint8_t>(spec.db), spec.area, static_cast<std::uint8_t>(spec.bitAddress >> 16U), static_cast<std::uint8_t>(spec.bitAddress >> 8U), static_cast<std::uint8_t>(spec.bitAddress) });
        }
        commands.push_back({ .deviceId = device.id, .deviceCode = device.code, .kind = "poll", .payload = std::move(payload), .highPriority = false, .timeout = std::chrono::milliseconds(kDefaultRecvTimeoutMs) });
        batch.clear();
        estimatedResponse = 21;
    };
    for (const auto& spec : specs) {
        const auto nextRequest = 19 + (batch.size() + 1) * 12;
        const auto padded = spec.responseBytes + (spec.responseBytes & 1U);
        const auto nextResponse = estimatedResponse + 4 + padded;
        if (!batch.empty() && (nextRequest > negotiatedPduLength_ + 7 || nextResponse > negotiatedPduLength_ + 7 || batch.size() >= 20)) {
            flush();
        }
        batch.push_back(spec);
        estimatedResponse += 4 + padded;
    }
    flush();
    return commands;
}

auto Session::readResponsePayloads(std::span<const std::uint8_t> frame, std::size_t parameterOffset, std::size_t parameterLength) -> std::optional<std::vector<std::vector<std::uint8_t>>> {
    if (frame[parameterOffset] != kReadFunction || parameterLength < 2) {
        return std::nullopt;
    }
    const auto count = frame[parameterOffset + 1];
    std::size_t offset = parameterOffset + parameterLength;
    std::vector<std::vector<std::uint8_t>> result;
    result.reserve(count);
    for (std::size_t index = 0; index < count; ++index) {
        if (offset + 4 > frame.size()) {
            return std::nullopt;
        }
        if (frame[offset] != 0xFF) {
            return std::nullopt;
        }
        const auto transportSize = frame[offset + 1];
        const auto encodedLength = detail::be16(frame, offset + 2);
        const auto byteLength =
            transportSize == 0x09 || transportSize == 0x07 || transportSize == 0x03
            ? static_cast<std::size_t>(encodedLength)
            : static_cast<std::size_t>(encodedLength / 8U);
        offset += 4;
        if (offset + byteLength > frame.size()) {
            return std::nullopt;
        }
        result.emplace_back(frame.begin() + static_cast<std::ptrdiff_t>(offset), frame.begin() + static_cast<std::ptrdiff_t>(offset + byteLength));
        offset += byteLength;
        if ((byteLength & 1U) != 0 && index + 1 < count) {
            ++offset;
        }
    }
    return result;
}

auto Session::dispatchNext() -> std::vector<ProtocolAction> {
    if (state_ != State::Ready || inflight_ || !device_) {
        return {};
    }
    auto next = popQueuedCommand();
    if (!next) {
        return {};
    }
    auto command = std::move(*next);
    setPduReference(command.payload, nextReference());
    const auto descriptor = requestDescriptor(command.payload);
    if (!descriptor) {
        return {};
    }
    const auto timeout = command.timeout.count() > 0 ? command.timeout : std::chrono::milliseconds(kDefaultRecvTimeoutMs);
    command.timeout = timeout;
    const ElementDefinition* boolElement = nullptr;
    if (command.elements.size() == 1) {
        const auto current = std::find_if(
            device_->elements.begin(),
            device_->elements.end(),
            [&](const auto& element) {
                return element.id == command.elements.front().elementId &&
                    element.dataType == "BOOL";
            }
        );
        if (current != device_->elements.end()) {
            boolElement = &*current;
        }
    }
    const auto phase = boolElement                   ? Phase::PrepareWrite
        : descriptor->functionCode == kWriteFunction ? Phase::Write
                                                     : Phase::Read;
    const auto desiredBool = boolElement && command.expectedValue == "1";
    const auto totalDeadline = std::chrono::steady_clock::now() +
        (phase == Phase::PrepareWrite ? timeout * 3 : phase == Phase::Write ? timeout * 2
                                                                            : timeout);
    inflight_ = Inflight{ device_, std::move(command), *descriptor, phase, false, boolElement, desiredBool, totalDeadline };
    deadlineToken_ = nextDeadlineToken_++;
    return { { .kind = ProtocolActionKind::Send,
               .connectionId = connectionId_,
               .deviceId = device_->id,
               .deviceCode = device_->code,
               .commandId = inflight_->command.id,
               .bytes = inflight_->command.payload,
               .acquisitionId = inflight_->command.kind == "poll" ? pollCycle_.id(connectionId_) : inflight_->command.id,
               .commandStep = phase == Phase::PrepareWrite ? CommandStep::Prepare : CommandStep::Request },
             { .kind = ProtocolActionKind::ScheduleDeadline,
               .connectionId = connectionId_,
               .commandId = inflight_->command.id,
               .deadlineToken = deadlineToken_,
               .deadlineAfter = timeout } };
}

auto Session::startReadback() -> std::vector<ProtocolAction> {
    if (!inflight_) {
        return {};
    }
    setPduReference(inflight_->command.readbackPayload, nextReference());
    const auto descriptor = requestDescriptor(inflight_->command.readbackPayload);
    if (!descriptor || descriptor->functionCode != kReadFunction) {
        auto failed = std::move(*inflight_);
        inflight_.reset();
        std::vector<ProtocolAction> actions{ failAction(failed, "s7_readback_frame_invalid") };
        finishCompletedOperation(failed.command, actions);
        return actions;
    }
    const auto remaining = *ruvia::operation_deadline(inflight_->totalDeadline).remaining();
    if (remaining == std::chrono::milliseconds::zero()) {
        auto failed = std::move(*inflight_);
        inflight_.reset();
        std::vector<ProtocolAction> actions{ failAction(failed, failed.writeAckMissing ? "write_ack_missing:s7_readback_timeout" : "s7_readback_timeout") };
        finishCompletedOperation(failed.command, actions);
        return actions;
    }
    const auto deadlineAfter = (std::min)(inflight_->command.timeout, remaining);
    inflight_->request = *descriptor;
    inflight_->phase = Phase::Readback;
    deadlineToken_ = nextDeadlineToken_++;
    return { { .kind = ProtocolActionKind::Send,
               .connectionId = connectionId_,
               .deviceId = inflight_->device->id,
               .deviceCode = inflight_->device->code,
               .commandId = inflight_->command.id,
               .bytes = inflight_->command.readbackPayload,
               .acquisitionId = inflight_->command.kind == "poll" ? pollCycle_.id(connectionId_) : inflight_->command.id,
               .commandStep = CommandStep::Continuation },
             { .kind = ProtocolActionKind::ScheduleDeadline,
               .connectionId = connectionId_,
               .commandId = inflight_->command.id,
               .deadlineToken = deadlineToken_,
               .deadlineAfter = deadlineAfter } };
}

auto Session::appendNext(std::vector<ProtocolAction>& actions) -> void {
    if (state_ == State::Ready) {
        preparePendingPoll();
    }
    auto next = dispatchNext();
    actions.insert(actions.end(), std::make_move_iterator(next.begin()), std::make_move_iterator(next.end()));
    if (state_ == State::Idle && (pollPending_ || hasQueuedCommands())) {
        appendHandshake(actions);
    }
}

auto Session::failAction(const Inflight& inflight, std::string_view reason) -> ProtocolAction {
    return { .kind = ProtocolActionKind::FailCommand,
             .deviceId = inflight.device->id,
             .deviceCode = inflight.device->code,
             .commandId = inflight.command.id,
             .reason = inflight.phase == Phase::PrepareWrite ? "s7_prepare_failed" : std::string(reason) };
}

auto Session::appendFailures(std::deque<ProtocolCommand>& queue, std::string_view reason, std::vector<ProtocolAction>& actions) -> void {
    while (!queue.empty()) {
        auto command = std::move(queue.front());
        queue.pop_front();
        actions.push_back({ .kind = ProtocolActionKind::FailCommand, .deviceId = std::move(command.deviceId), .deviceCode = std::move(command.deviceCode), .commandId = std::move(command.id), .reason = std::string(reason) });
    }
}

auto Session::findDevice(const ProtocolCommand& command) const noexcept -> const DeviceDefinition* {
    if (!command.deviceId.empty()) {
        const auto current = devicesById_.find(command.deviceId);
        if (current != devicesById_.end()) {
            return current->second;
        }
    }
    const auto current = devicesByCode_.find(command.deviceCode);
    return current == devicesByCode_.end() ? nullptr : current->second;
}

auto Session::parsedAction(const ProtocolInput& input, const DeviceDefinition& device, const std::vector<std::uint8_t>& frame, const std::vector<std::vector<std::uint8_t>>& payloads, const RequestDescriptor& request, std::string_view causationId) const -> ProtocolAction {
    message::ParsedDeviceMessage message;
    message.causationId =
        causationId.empty() ? std::string(input.messageId) : std::string(causationId);
    message.linkId = link_.id;
    message.deviceId = device.id;
    message.modelId = device.modelId;
    message.deviceCode = device.code;
    message.protocol = "S7";
    message.connectionId = connectionId_;
    message.occurredAtMs = input.receivedAtMs;
    message.observedAtMs = input.receivedAtMs;
    message.storagePolicy = device.storagePolicy;
    message.storageIntervalSeconds = device.storageIntervalSeconds;
    message.onlineWindowMs =
        std::clamp<std::int64_t>(device.onlineTimeout, 1, 86400) * 1000;
    message.source = "query";
    message.rawPayloads = { std::make_shared<const message::PacketBytes>(frame) };
    message.rawPacketIds = { std::string(input.messageId) + ":frame:" + std::to_string(nextPacketSequence_++) };
    message.report = decodeValues(device, payloads, request);
    return { .kind = ProtocolActionKind::PublishParsed,
             .connectionId = connectionId_,
             .deviceId = device.id,
             .deviceCode = device.code,
             .parsed = std::move(message) };
}

auto Session::decodeValues(const DeviceDefinition& device, const std::vector<std::vector<std::uint8_t>>& payloads, const RequestDescriptor& request, bool edgeValues) -> message::ReportPtr {
    auto report = message::makeReport("READ_VAR");
    auto& values = report->ensure<"values">();
    for (std::size_t itemIndex = 0;
         itemIndex < request.items.size() && itemIndex < payloads.size();
         ++itemIndex) {
        const auto& item = request.items[itemIndex];
        const auto& payload = payloads[itemIndex];
        for (const auto& element : device.elements) {
            const auto timerOrCounter = element.area == "TM" || element.area == "CT";
            const bool bitAccess = item.wordLength == 1;
            const auto elementAddress =
                static_cast<std::uint32_t>(timerOrCounter ? element.start : element.start * 8 + (bitAccess ? element.startBit : 0));
            if (!matchesArea(element, item) || elementAddress < item.bitAddress) {
                continue;
            }
            if (bitAccess && (element.dataType != "BOOL" || elementAddress - item.bitAddress >= item.amount)) {
                continue;
            }
            const auto byteOffset =
                timerOrCounter ? static_cast<std::size_t>(elementAddress - item.bitAddress) * 2
                               : static_cast<std::size_t>(elementAddress - item.bitAddress) / 8;
            const auto width = bitAccess ? std::size_t{ 1 } : static_cast<std::size_t>((std::max)(std::int64_t{ 1 }, element.size));
            if (byteOffset > payload.size() || width > payload.size() - byteOffset) {
                continue;
            }
            auto interpretation = element;
            if (bitAccess) {
                interpretation.startBit = (elementAddress - item.bitAddress) % 8;
            }
            const auto bytes = std::span<const std::uint8_t>(payload).subspan(byteOffset, width);
            std::optional<std::string> value;
            if (edgeValues && width >= 2 && interpretation.dataType != "BOOL" &&
                interpretation.dataType != "STRING" && interpretation.dataType != "BYTE" &&
                interpretation.dataType != "UINT8" && interpretation.dataType != "INT8") {
                if (interpretation.dataType == "REAL") {
                    interpretation.dataType = "FLOAT32";
                }
                if (interpretation.dataType == "LREAL") {
                    interpretation.dataType = "DOUBLE";
                }
                interpretation.byteOrder = "BIG_ENDIAN";
                value = register_value::numericJson(bytes, interpretation);
            } else {
                value = detail::decodeJson(bytes, interpretation);
            }
            if (!value) {
                continue;
            }
            values.insert_or_assign(element.id)
                .set<"name">(element.name)
                .set<"value">(ruvia::json_value::parse(std::move(*value)).value())
                .set<"unit">(element.unit);
        }
    }
    return report;
}
} // namespace service::collector::s7
