#pragma once

#include <algorithm>
#include <array>
#include <bit>
#include <cctype>
#include <charconv>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <iomanip>
#include <map>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "service/common/messaging/envelope.h"
#include "service/features/collector/collector.protocol.h"
#include "service/features/collector/register_value/register_value.protocol.h"
#include "service/features/collector/scheduling/scheduling.protocol.h"
#include "service/utils/json.h"

namespace service::collector::s7 {

namespace detail {

inline std::uint16_t be16(std::span<const std::uint8_t> bytes, std::size_t offset) {
    return static_cast<std::uint16_t>((static_cast<std::uint16_t>(bytes[offset]) << 8U) | bytes[offset + 1]);
}

inline std::uint32_t be24(std::span<const std::uint8_t> bytes, std::size_t offset) {
    return (static_cast<std::uint32_t>(bytes[offset]) << 16U) |
        (static_cast<std::uint32_t>(bytes[offset + 1]) << 8U) | bytes[offset + 2];
}

inline std::optional<std::uint16_t> parseHex16(std::string_view value) {
    if (value.starts_with("0x") || value.starts_with("0X")) {
        value.remove_prefix(2);
    }
    std::uint16_t result = 0;
    const auto [end, error] =
        std::from_chars(value.data(), value.data() + value.size(), result, 16);
    return error == std::errc{} && end == value.data() + value.size() ? std::optional(result)
                                                                      : std::nullopt;
}

inline std::uint16_t remoteTsap(const DeviceDefinition& device) {
    if (device.s7ConnectionMode == "TSAP") {
        return parseHex16(device.s7RemoteTsap).value_or(0x0101);
    }
    const std::uint16_t type = device.s7ConnectionType == "OP" ? 2
        : device.s7ConnectionType == "S7_BASIC"                ? 3
                                                               : 1;
    return static_cast<std::uint16_t>((type << 8U) + device.s7Rack * 0x20 + device.s7Slot);
}

inline std::uint16_t localTsap(const DeviceDefinition& device) {
    return device.s7ConnectionMode == "TSAP" ? parseHex16(device.s7LocalTsap).value_or(0x0100)
                                             : 0x0100;
}

inline std::uint32_t be32(std::span<const std::uint8_t> bytes) {
    return register_value::readBe32(bytes);
}

inline std::uint64_t be64(std::span<const std::uint8_t> bytes) {
    return register_value::readBe64(bytes);
}

inline std::string decimalJson(double value, const ElementDefinition& element) {
    return register_value::decimalJson(value, element);
}

inline std::optional<std::string> decodeJson(std::span<const std::uint8_t> bytes, const ElementDefinition& element) {
    if (element.dataType == "BOOL") {
        if (bytes.empty()) {
            return std::nullopt;
        }
        const auto bit = static_cast<unsigned>(std::clamp<std::int64_t>(element.startBit, 0, 7));
        return (bytes[0] & (1U << bit)) != 0 ? "1" : "0";
    }
    if ((element.dataType == "BYTE" || element.dataType == "UINT8") && !bytes.empty()) {
        return std::to_string(bytes[0]);
    }
    if (element.dataType == "INT8" && !bytes.empty()) {
        return std::to_string(static_cast<std::int8_t>(bytes[0]));
    }
    if ((element.dataType == "WORD" || element.dataType == "UINT16") && bytes.size() >= 2) {
        return std::to_string(be16(bytes, 0));
    }
    if (element.dataType == "INT16" && bytes.size() >= 2) {
        return std::to_string(static_cast<std::int16_t>(be16(bytes, 0)));
    }
    if ((element.dataType == "DWORD" || element.dataType == "UINT32") && bytes.size() >= 4) {
        return std::to_string(be32(bytes));
    }
    if (element.dataType == "INT32" && bytes.size() >= 4) {
        return std::to_string(static_cast<std::int32_t>(be32(bytes)));
    }
    if ((element.dataType == "REAL" || element.dataType == "FLOAT" ||
         element.dataType == "FLOAT32") &&
        bytes.size() >= 4) {
        return decimalJson(std::bit_cast<float>(be32(bytes)), element);
    }
    if (element.dataType == "LREAL" && bytes.size() >= 8) {
        return decimalJson(std::bit_cast<double>(be64(bytes)), element);
    }
    if (element.dataType == "STRING" && !bytes.empty()) {
        std::string value(reinterpret_cast<const char*>(bytes.data()), bytes.size());
        if (const auto zero = value.find('\0'); zero != std::string::npos) {
            value.resize(zero);
        }
        return service::utils::jsonQuoted(value);
    }
    return std::nullopt;
}

inline std::uint8_t areaCode(std::string_view area) {
    return area == "DB" || area == "V" ? 0x84
        : area == "MK"                 ? 0x83
        : area == "PA"                 ? 0x82
        : area == "PE"                 ? 0x81
        : area == "CT"                 ? 0x1C
        : area == "TM"                 ? 0x1D
                                       : 0;
}

inline std::uint16_t dbNumber(const ElementDefinition& element) {
    return static_cast<std::uint16_t>(
        std::clamp<std::int64_t>(element.area == "V" ? 1 : element.dbNumber, 0, 65535)
    );
}

inline void appendBe(std::vector<std::uint8_t>& bytes, std::uint64_t value, std::size_t width) {
    register_value::appendBe(bytes, value, width);
}

inline std::vector<std::uint8_t> encodeValue(const ElementDefinition& element, std::string_view value) {
    std::vector<std::uint8_t> bytes;
    if (element.dataType == "BOOL") {
        bytes.push_back(value == "1" ? 1 : 0);
    } else if (element.dataType == "INT8") {
        bytes.push_back(
            static_cast<std::uint8_t>(command::integer<std::int64_t>(value, element.name))
        );
    } else if (element.dataType == "UINT8" || element.dataType == "BYTE") {
        bytes.push_back(
            static_cast<std::uint8_t>(command::integer<std::uint64_t>(value, element.name))
        );
    } else if (element.dataType == "INT16") {
        appendBe(
            bytes,
            static_cast<std::uint16_t>(command::integer<std::int64_t>(value, element.name)),
            2
        );
    } else if (element.dataType == "UINT16" || element.dataType == "WORD") {
        appendBe(bytes, command::integer<std::uint64_t>(value, element.name), 2);
    } else if (element.dataType == "INT32") {
        appendBe(
            bytes,
            static_cast<std::uint32_t>(command::integer<std::int64_t>(value, element.name)),
            4
        );
    } else if (element.dataType == "UINT32" || element.dataType == "DWORD") {
        appendBe(bytes, command::integer<std::uint64_t>(value, element.name), 4);
    } else if (element.dataType == "FLOAT" || element.dataType == "FLOAT32" || element.dataType == "REAL") {
        appendBe(bytes, std::bit_cast<std::uint32_t>(static_cast<float>(command::decimal(value, element.name))), 4);
    } else if (element.dataType == "LREAL" || element.dataType == "DOUBLE") {
        appendBe(bytes, std::bit_cast<std::uint64_t>(command::decimal(value, element.name)), 8);
    } else if (element.dataType == "STRING") {
        if (element.size <= 0 || element.size > 4096) {
            throw std::invalid_argument("command_invalid: S7 STRING size out of range");
        }
        bytes.assign(value.begin(), value.end());
        bytes.resize(static_cast<std::size_t>(element.size), 0);
    }
    if (bytes.empty()) {
        throw std::invalid_argument("command_invalid: unsupported S7 data type");
    }
    return bytes;
}

} // namespace detail

class Session final : public ProtocolSession,
                      public CommandCapabilitySession,
                      public DeadlineCapabilitySession {
  public:
    // 使用业务请求中的地址与引用号解析响应，无须重放 COTP/Setup 握手。
    static std::string decodeRead(const DeviceDefinition& device, std::span<const std::uint8_t> requestWire, std::span<const std::uint8_t> responseWire);

    Session(LinkDefinition link, std::string connectionId, std::string targetId, std::shared_ptr<const RuntimeSnapshot> snapshot, std::vector<const DeviceDefinition*> devices);

    [[nodiscard]] CommandCapabilitySession* commandCapability() noexcept override { return this; }

    [[nodiscard]] DeadlineCapabilitySession* deadlineCapability() noexcept override { return this; }

    [[nodiscard]] std::vector<ProtocolAction> connected() override;

    [[nodiscard]] std::vector<ProtocolAction> consume(const ProtocolInput& input) override;

    [[nodiscard]] std::vector<ProtocolAction> disconnected(std::string_view reason) override;

    [[nodiscard]] std::vector<ProtocolAction> execute(ProtocolCommand command) override;

    [[nodiscard]] std::vector<ProtocolAction> deadline(std::uint64_t token) override;

  private:
    static constexpr std::int64_t kDefaultRecvTimeoutMs = 15000;
    static constexpr std::int64_t kDefaultRetryDelayMs = 1000;
    static constexpr std::int64_t kDefaultPduRequestLength = 480;

    enum class State { AwaitRegistration,
                       Idle,
                       WaitCotp,
                       WaitSetup,
                       WaitDirectProbe,
                       Ready,
                       Closed };
    enum class Phase { Read,
                       PrepareWrite,
                       Write,
                       Readback };

    struct DeviceQueues {
        std::deque<ProtocolCommand> highWrites;
        std::deque<ProtocolCommand> highReads;
        std::deque<ProtocolCommand> normalWrites;
        std::deque<ProtocolCommand> normalReads;

        [[nodiscard]] std::size_t size() const noexcept {
            return highWrites.size() + highReads.size() + normalWrites.size() + normalReads.size();
        }
    };

    struct ReadItem {
        std::uint8_t wordLength = 0;
        std::uint16_t amount = 0;
        std::uint16_t dbNumber = 0;
        std::uint8_t area = 0;
        std::uint32_t bitAddress = 0;
    };

    struct RequestDescriptor {
        std::uint16_t pduReference = 0;
        std::uint8_t functionCode = 0;
        std::vector<ReadItem> items;
    };

    struct Inflight {
        const DeviceDefinition* device = nullptr;
        ProtocolCommand command;
        RequestDescriptor request;
        Phase phase = Phase::Read;
        bool writeAckMissing = false;
        const ElementDefinition* boolElement = nullptr;
        bool desiredBool = false;
        std::chrono::steady_clock::time_point totalDeadline{};
    };

    struct RegistrationMatch {
        const DeviceDefinition* device = nullptr;
        std::vector<std::uint8_t> payload;
        bool conflict = false;
    };

    struct Discovery {
        std::string commandId;
        std::uint64_t deadlineToken = 0;
    };

    [[nodiscard]] std::uint16_t nextReference() {
        return nextPduReference_++;
    }

    [[nodiscard]] static std::vector<std::uint8_t> requestHeader(std::uint16_t reference, std::uint16_t parameterLength, std::uint16_t dataLength);

    [[nodiscard]] static std::vector<std::uint8_t>
    itemParameter(const ElementDefinition& element, bool byteAccess = false);

    [[nodiscard]] std::vector<std::uint8_t> buildElementRead(const ElementDefinition& element, bool byteAccess = false);

    [[nodiscard]] std::vector<std::uint8_t> buildElementWrite(const ElementDefinition& element, std::span<const std::uint8_t> value, bool byteAccess = false);

    void compileElementCommand(const DeviceDefinition& device, ProtocolCommand& command);

    static ProtocolAction bindAction(const DeviceDefinition& device) {
        return { .kind = ProtocolActionKind::BindDevice,
                 .deviceId = device.id,
                 .deviceCode = device.code };
    }

    [[nodiscard]] RegistrationMatch
    matchRegistration(const std::vector<std::uint8_t>& bytes) const;

    [[nodiscard]] bool isHeartbeat(const std::vector<std::uint8_t>& bytes) const;

    void appendHandshake(std::vector<ProtocolAction>& actions);

    [[nodiscard]] static std::vector<std::uint8_t>
    buildCotpRequest(const DeviceDefinition& device);

    [[nodiscard]] std::vector<std::uint8_t> buildSetupRequest();

    void appendDirectProbe(std::vector<ProtocolAction>& actions);

    [[nodiscard]] std::vector<std::vector<std::uint8_t>> extractFrames();

    [[nodiscard]] std::vector<ProtocolAction> consumeFrame(const ProtocolInput& input, std::vector<std::uint8_t> frame);

    [[nodiscard]] static bool validS7Frame(std::span<const std::uint8_t> frame) noexcept {
        return frame.size() >= 19 && frame[0] == 0x03 && frame[1] == 0x00 && frame[4] == 0x02 &&
            frame[5] == 0xF0 && frame[6] == 0x80 && frame[7] == 0x32;
    }

    [[nodiscard]] static std::optional<RequestDescriptor>
    requestDescriptor(std::span<const std::uint8_t> frame);

    static void setPduReference(std::vector<std::uint8_t>& frame, std::uint16_t reference);

    [[nodiscard]] bool hasQueuedCommands() const {
        return device_ && queues_.at(device_->id).size() != 0;
    }

    void preparePendingPoll();

    [[nodiscard]] std::optional<ProtocolCommand> popQueuedCommand();

    void appendDisconnect(std::vector<ProtocolAction>& actions);

    void finishCompletedOperation(const ProtocolCommand& completed, std::vector<ProtocolAction>& actions);

    [[nodiscard]] std::vector<ProtocolAction> failHandshake(std::string_view reason);

    void schedulePoll(
        std::vector<ProtocolAction>& actions,
        std::optional<std::chrono::milliseconds> delay = std::nullopt
    );

    // 写命令回读完成后打开快读窗口；已排定的常规轮询按快读间隔重新排定，正在进行的轮询结束后自然按快读间隔排定。
    void openFastRead(std::vector<ProtocolAction>& actions);

    [[nodiscard]] static bool probeModeEquals(const DeviceDefinition& device, std::string_view expected);

    [[nodiscard]] std::vector<ProtocolCommand> pollCommands(const DeviceDefinition& device);

    [[nodiscard]] static std::optional<std::vector<std::vector<std::uint8_t>>>
    readResponsePayloads(std::span<const std::uint8_t> frame, std::size_t parameterOffset, std::size_t parameterLength);

    [[nodiscard]] std::vector<ProtocolAction> dispatchNext();

    [[nodiscard]] std::vector<ProtocolAction> startReadback();

    void appendNext(std::vector<ProtocolAction>& actions);

    [[nodiscard]] static ProtocolAction failAction(const Inflight& inflight, std::string_view reason);

    static void appendFailures(std::deque<ProtocolCommand>& queue, std::string_view reason, std::vector<ProtocolAction>& actions);

    [[nodiscard]] const DeviceDefinition*
    findDevice(const ProtocolCommand& command) const noexcept;

    [[nodiscard]] ProtocolAction
    parsedAction(const ProtocolInput& input, const DeviceDefinition& device, const std::vector<std::uint8_t>& frame, const std::vector<std::vector<std::uint8_t>>& payloads, const RequestDescriptor& request, std::string_view causationId) const;

    [[nodiscard]] static std::string
    valuesJson(const DeviceDefinition& device, const std::vector<std::vector<std::uint8_t>>& payloads, const RequestDescriptor& request, bool edgeValues = false);

    [[nodiscard]] static bool matchesArea(const ElementDefinition& element, const ReadItem& item) noexcept {
        const auto expectedArea = detail::areaCode(element.area);
        return expectedArea == item.area &&
            (item.area != 0x84 || detail::dbNumber(element) == item.dbNumber);
    }

    static constexpr std::uint8_t kReadFunction = 0x04;
    static constexpr std::uint8_t kWriteFunction = 0x05;
    static constexpr std::size_t kMaximumReceiveBuffer = 256 * 1024;
    static constexpr std::size_t kMaximumDeviceQueue = 256;

    LinkDefinition link_;
    std::string connectionId_;
    std::string targetId_;
    std::shared_ptr<const RuntimeSnapshot> snapshot_;
    std::vector<const DeviceDefinition*> devices_;
    std::map<std::string, const DeviceDefinition*, std::less<>> devicesById_;
    std::map<std::string, const DeviceDefinition*, std::less<>> devicesByCode_;
    std::map<std::string, DeviceQueues, std::less<>> queues_;
    AcquisitionCycle pollCycle_;
    FastReadWindow fastRead_;
    std::string sessionAcquisitionId_;
    mutable std::uint64_t nextPacketSequence_ = 0;
    const DeviceDefinition* device_ = nullptr;
    State state_ = State::AwaitRegistration;
    std::vector<std::uint8_t> receiveBuffer_;
    std::optional<Inflight> inflight_;
    std::optional<Discovery> discovery_;
    std::optional<RequestDescriptor> directProbeRequest_;
    std::size_t negotiatedPduLength_ = 480;
    std::uint16_t nextPduReference_ = 0;
    std::uint16_t cotpClientReference_ = 0;
    std::uint16_t cotpServerReference_ = 0;
    bool pollPending_ = false;
    std::uint64_t deadlineToken_ = 0;
    std::uint64_t pollDeadlineToken_ = 0;
    std::uint64_t nextDeadlineToken_ = 1;
};

class SessionFactory final : public ProtocolSessionFactory {
  public:
    [[nodiscard]] const ProtocolDefinition& definition() const noexcept override {
        return kS7Protocol;
    }

  protected:
    [[nodiscard]] std::unique_ptr<ProtocolSession>
    createDeviceSession(const LinkDefinition& link, std::string_view connectionId, std::string_view targetId, const std::shared_ptr<const RuntimeSnapshot>& snapshot, std::vector<const DeviceDefinition*> devices) const override {
        return std::make_unique<Session>(link, std::string(connectionId), std::string(targetId), snapshot, std::move(devices));
    }
};

} // namespace service::collector::s7
