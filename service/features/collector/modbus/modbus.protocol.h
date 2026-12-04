#pragma once

#include <algorithm>
#include "service/common/message_envelope.h"
#include <bit>
#include <charconv>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <deque>
#include <iomanip>
#include <map>
#include <optional>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "service/features/collector/collector.protocol.h"
#include "service/features/collector/register_value/register_value.protocol.h"
#include "service/features/collector/scheduling/scheduling.protocol.h"
#include "service/utils/json.h"

namespace service::collector::modbus {

namespace detail {

inline std::uint16_t readBe16(std::span<const std::uint8_t> bytes, std::size_t offset) {
    return static_cast<std::uint16_t>((static_cast<std::uint16_t>(bytes[offset]) << 8U) |
                                      bytes[offset + 1]);
}

inline std::uint16_t crc16(std::span<const std::uint8_t> bytes) noexcept {
    return register_value::crc16(bytes);
}

inline bool validRtu(std::span<const std::uint8_t> frame) noexcept {
    if (frame.size() < 4)
        return false;
    const auto expected = crc16(frame.first(frame.size() - 2));
    return frame[frame.size() - 2] == static_cast<std::uint8_t>(expected & 0xFFU) &&
           frame.back() == static_cast<std::uint8_t>(expected >> 8U);
}

} // namespace detail

class Session final : public ProtocolSession,
                      public CommandCapabilitySession,
                      public DeadlineCapabilitySession {
  public:
    // 解码已完成的业务交换，不创建连接、调度或握手状态。
    static std::string decodeRead(const DeviceDefinition& device,
                                  std::span<const std::uint8_t> requestWire,
                                  std::span<const std::uint8_t> responseWire);

    Session(LinkDefinition link, std::string connectionId, std::string targetId,
            std::shared_ptr<const RuntimeSnapshot> snapshot,
            std::vector<const DeviceDefinition*> devices);

    void inheritTransportState(const ProtocolSession& previous) override {
        const auto* session = dynamic_cast<const Session*>(&previous);
        if (session)
            nextTransactionId_ = session->nextTransactionId_;
    }

    [[nodiscard]] std::vector<ProtocolAction> connected() override;

    [[nodiscard]] std::vector<ProtocolAction> consume(const ProtocolInput& input) override;

    [[nodiscard]] std::vector<ProtocolAction> disconnected(std::string_view reason) override;

    [[nodiscard]] std::vector<ProtocolAction> execute(ProtocolCommand command) override;

    [[nodiscard]] std::vector<ProtocolAction> deadline(std::uint64_t token) override;

  private:
    struct DeviceQueues {
        std::deque<ProtocolCommand> highWrites;
        std::deque<ProtocolCommand> highReads;
        std::deque<ProtocolCommand> normalWrites;
        std::deque<ProtocolCommand> normalReads;

        [[nodiscard]] std::size_t size() const noexcept {
            return highWrites.size() + highReads.size() + normalWrites.size() + normalReads.size();
        }
    };

    struct RequestDescriptor {
        bool tcp = false;
        std::uint16_t transactionId = 0;
        std::uint8_t unitId = 0;
        std::uint8_t functionCode = 0;
        std::uint16_t startAddress = 0;
        std::uint16_t quantity = 0;
    };

    struct ResponseFrame {
        bool tcp = false;
        std::uint16_t transactionId = 0;
        std::uint8_t unitId = 0;
        std::uint8_t functionCode = 0;
        bool exception = false;
        std::vector<std::uint8_t> data;
        std::vector<std::uint8_t> raw;
    };

    enum class Phase { Request, Write, Readback };

    struct Inflight {
        const DeviceDefinition* device = nullptr;
        ProtocolCommand command;
        RequestDescriptor request;
        Phase phase = Phase::Request;
        std::uint64_t deadlineToken = 0;
        bool writeAckMissing = false;
    };

    struct RegistrationMatch {
        const DeviceDefinition* device = nullptr;
        std::vector<std::uint8_t> payload;
        bool conflict = false;
    };

    struct Discovery {
        std::string commandId;
        RequestDescriptor request;
        std::uint64_t deadlineToken = 0;
        bool found = false;
    };

    static bool isWriteFunction(std::uint8_t functionCode) noexcept {
        return functionCode == 5 || functionCode == 6 || functionCode == 15 || functionCode == 16;
    }

    [[nodiscard]] std::vector<std::uint8_t> buildFrame(const DeviceDefinition& device,
                                                       std::span<const std::uint8_t> pdu);

    void compileElementCommand(const DeviceDefinition& device, ProtocolCommand& command);

    static ProtocolAction bindAction(const DeviceDefinition& device) {
        return {.kind = ProtocolActionKind::BindDevice,
                .deviceId = device.id,
                .deviceCode = device.code};
    }

    void schedulePoll(const DeviceDefinition& device, std::vector<ProtocolAction>& actions);

    // 写命令回读完成后打开快读窗口；已排定的常规轮询按快读间隔重新排定，正在进行的轮询结束后自然按快读间隔排定。
    void openFastRead(const DeviceDefinition& device, std::vector<ProtocolAction>& actions);

    void enqueuePollNow(const DeviceDefinition& device);

    [[nodiscard]] std::vector<ProtocolCommand> pollCommands(const DeviceDefinition& device);

    void bindClientTarget() {
        for (const auto* device : devices_)
            if (device->targetId == targetId_)
                boundDevices_.push_back(device);
    }

    void bindRegistration(const DeviceDefinition& matched);

    [[nodiscard]] RegistrationMatch
    matchRegistration(const std::vector<std::uint8_t>& bytes) const;

    [[nodiscard]] bool isHeartbeat(const std::vector<std::uint8_t>& bytes) const;

    [[nodiscard]] const DeviceDefinition* identifyByUnit(std::uint8_t unit,
                                                         bool tcp) const noexcept;

    [[nodiscard]] const DeviceDefinition* boundByUnit(std::uint8_t unit, bool tcp) const noexcept;

    [[nodiscard]] const DeviceDefinition*
    findDevice(const ProtocolCommand& command) const noexcept;

    [[nodiscard]] static std::optional<RequestDescriptor>
    requestDescriptor(std::span<const std::uint8_t> bytes, bool tcp);

    [[nodiscard]] std::optional<bool> expectedFrameMode() const noexcept;

    [[nodiscard]] std::vector<ResponseFrame> extractFrames(std::optional<bool> expectedTcp);

    [[nodiscard]] static bool matches(const Inflight& inflight,
                                      const ResponseFrame& response) noexcept;

    [[nodiscard]] static bool matches(const RequestDescriptor& request,
                                      const ResponseFrame& response) noexcept {
        return request.tcp == response.tcp &&
               (!response.tcp || request.transactionId == response.transactionId) &&
               request.functionCode == response.functionCode;
    }

    [[nodiscard]] std::vector<ProtocolAction> consumeResponse(const ProtocolInput& input,
                                                              const DeviceDefinition& device,
                                                              ResponseFrame frame);

    [[nodiscard]] std::vector<ProtocolAction> startReadback();

    [[nodiscard]] std::vector<ProtocolAction> dispatchNext();

    void appendNext(std::vector<ProtocolAction>& actions) {
        auto next = dispatchNext();
        actions.insert(actions.end(), std::make_move_iterator(next.begin()),
                       std::make_move_iterator(next.end()));
    }

    void finishCompletedOperation(const ProtocolCommand& completed,
                                  const DeviceDefinition& device,
                                  std::vector<ProtocolAction>& actions);

    static void appendQueueFailures(std::deque<ProtocolCommand>& queue, std::string_view reason,
                                    std::vector<ProtocolAction>& actions);

    [[nodiscard]] ProtocolAction parsedAction(const ProtocolInput& input,
                                              const DeviceDefinition& device,
                                              const ResponseFrame& frame,
                                              const RequestDescriptor& request,
                                              std::string_view causationId) const;

    [[nodiscard]] static std::string valuesJson(const DeviceDefinition& device,
                                                const ResponseFrame& frame,
                                                const RequestDescriptor& request);

    static constexpr std::size_t kMaximumReceiveBuffer = 64 * 1024;
    static constexpr std::size_t kMaximumDeviceQueue = 256;

    LinkDefinition link_;
    std::string connectionId_;
    std::string targetId_;
    std::shared_ptr<const RuntimeSnapshot> snapshot_;
    std::vector<const DeviceDefinition*> devices_;
    std::map<std::string, const DeviceDefinition*, std::less<>> devicesById_;
    std::map<std::string, const DeviceDefinition*, std::less<>> devicesByCode_;
    std::map<std::string, DeviceQueues, std::less<>> queues_;
    std::map<std::string, AcquisitionCycle, std::less<>> pollCycles_;
    std::map<std::string, FastReadWindow, std::less<>> fastReads_;
    mutable std::uint64_t nextPacketSequence_ = 0;
    std::vector<const DeviceDefinition*> boundDevices_;
    std::vector<std::uint8_t> receiveBuffer_;
    std::optional<Inflight> inflight_;
    std::optional<Discovery> discovery_;
    std::map<std::uint64_t, const DeviceDefinition*> pollDeadlines_;
    std::set<std::string, std::less<>> pollDevices_;
    std::size_t roundRobinIndex_ = 0;
    std::uint64_t nextDeadlineToken_ = 1;
    std::uint16_t nextTransactionId_ = 1;
};

class SessionFactory final : public ProtocolSessionFactory {
  public:
    [[nodiscard]] const ProtocolDefinition& definition() const noexcept override {
        return kModbusProtocol;
    }

    [[nodiscard]] bool canRefreshTransport(const DeviceDefinition& device) const noexcept override {
        return device.modbusMode == "TCP";
    }

    [[nodiscard]] bool packetMatchesDevice(const DeviceDefinition& device, std::string_view,
        std::span<const std::uint8_t> bytes) const noexcept override {
        if (bytes.empty()) return true;
        if (device.modbusMode == "RTU") return bytes[0] == device.slaveId;
        return bytes.size() < 7 || bytes[2] != 0 || bytes[3] != 0 || bytes[6] == device.slaveId;
    }

  protected:
    [[nodiscard]] std::unique_ptr<ProtocolSession>
    createDeviceSession(const LinkDefinition& link, std::string_view connectionId,
                  std::string_view targetId,
                  const std::shared_ptr<const RuntimeSnapshot>& snapshot,
                  std::vector<const DeviceDefinition*> devices) const override {
        return std::make_unique<Session>(link, std::string(connectionId), std::string(targetId),
                                         snapshot, std::move(devices));
    }
};

} // namespace service::collector::modbus
