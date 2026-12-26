#pragma once

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/operation_options.h>

#include "service/common/telemetry/defaults.h"
#include "service/features/collector/collector.protocol.h"
#include "service/features/collector/register_value/register_value.protocol.h"
#include "service/utils/hex.h"

namespace service::collector::sl651 {

namespace detail {

inline std::uint16_t readBe16(std::span<const std::uint8_t> bytes, std::size_t offset) {
    return static_cast<std::uint16_t>((static_cast<std::uint16_t>(bytes[offset]) << 8U) | bytes[offset + 1]);
}

inline std::uint16_t crc16Modbus(std::span<const std::uint8_t> bytes) noexcept {
    return register_value::crc16(bytes);
}

inline std::optional<std::string> bcd(std::span<const std::uint8_t> bytes) {
    std::string result;
    result.reserve(bytes.size() * 2);
    for (const auto byte : bytes) {
        const auto high = static_cast<std::uint8_t>(byte >> 4U);
        const auto low = static_cast<std::uint8_t>(byte & 0x0FU);
        if (high > 9 || low > 9) {
            return std::nullopt;
        }
        result.push_back(static_cast<char>('0' + high));
        result.push_back(static_cast<char>('0' + low));
    }
    return result;
}

inline std::string hexByte(std::uint8_t byte) {
    return { ruvia::upper_hex_digit(byte >> 4U), ruvia::upper_hex_digit(byte) };
}

inline std::uint8_t bcdByte(unsigned value) {
    return static_cast<std::uint8_t>(((value / 10U) << 4U) | (value % 10U));
}

inline std::vector<std::uint8_t> bcdAddress(std::string_view value, std::size_t bytes) {
    if (value.size() > bytes * 2 || !std::ranges::all_of(value, [](unsigned char character) {
            return std::isdigit(character);
        })) {
        throw std::invalid_argument("command_invalid: SL651 device code is invalid");
    }
    std::string padded(bytes * 2 - value.size(), '0');
    padded.append(value);
    std::vector<std::uint8_t> result;
    result.reserve(bytes);
    for (std::size_t index = 0; index < padded.size(); index += 2) {
        result.push_back(
            static_cast<std::uint8_t>(((padded[index] - '0') << 4U) | (padded[index + 1] - '0'))
        );
    }
    return result;
}

inline std::vector<std::uint8_t> encodeValue(const ElementDefinition& element, std::string_view value) {
    const auto length = static_cast<std::size_t>(std::max<std::int64_t>(1, element.length));
    if (element.encoding == "BCD") {
        const auto parsed = command::decimal(value, element.name);
        if (element.length < 1 || element.length > 31 || element.digits < 0 || element.digits > 7) {
            throw std::invalid_argument("command_invalid: SL651 data definition is invalid");
        }
        const auto capacity = length - (parsed < 0 ? 1 : 0);
        char buffer[128];
        const auto [end, ec] = std::to_chars(
            buffer,
            buffer + sizeof(buffer),
            std::abs(parsed),
            std::chars_format::fixed,
            static_cast<int>(element.digits)
        );
        if (ec != std::errc{}) {
            throw std::invalid_argument("command_invalid: SL651 BCD is too long");
        }
        std::string decimalValue(buffer, static_cast<std::size_t>(end - buffer));
        std::erase(decimalValue, '.');
        if (decimalValue.size() > capacity * 2) {
            throw std::invalid_argument("command_invalid: SL651 BCD is too long");
        }
        auto result = bcdAddress(decimalValue, capacity);
        if (parsed < 0) {
            result.insert(result.begin(), 0xFF);
        }
        return result;
    }
    std::string hex(value);
    if (hex.size() > length * 2) {
        throw std::invalid_argument("command_invalid: SL651 HEX is too long");
    }
    hex.insert(hex.begin(), length * 2 - hex.size(), '0');
    auto result = utils::fromHex(hex);
    if (result.size() != length) {
        throw std::invalid_argument("command_invalid: SL651 HEX is invalid");
    }
    return result;
}

inline std::chrono::seconds timezoneOffset(std::string_view timezone) {
    if (timezone.size() != 6 || (timezone[0] != '+' && timezone[0] != '-') || timezone[3] != ':') {
        timezone = service::message::device::kDefaultTimezone;
    }
    const auto hours = (timezone[1] - '0') * 10 + timezone[2] - '0';
    const auto minutes = (timezone[4] - '0') * 10 + timezone[5] - '0';
    const auto seconds = std::chrono::hours(hours) + std::chrono::minutes(minutes);
    return timezone[0] == '-' ? -seconds : seconds;
}

inline std::array<std::uint8_t, 6> reportTime(std::string_view timezone) {
    const auto local = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now()) + timezoneOffset(timezone);
    const auto day = std::chrono::floor<std::chrono::days>(local);
    const std::chrono::year_month_day date{ day };
    const std::chrono::hh_mm_ss time{ local - day };
    return { bcdByte(static_cast<unsigned>(static_cast<int>(date.year()) % 100)),
             bcdByte(static_cast<unsigned>(date.month())),
             bcdByte(static_cast<unsigned>(date.day())),
             bcdByte(static_cast<unsigned>(time.hours().count())),
             bcdByte(static_cast<unsigned>(time.minutes().count())),
             bcdByte(static_cast<unsigned>(time.seconds().count())) };
}

inline std::string elementValue(std::span<const std::uint8_t> bytes, const ElementDefinition& element) {
    if (element.encoding == "BCD") {
        const bool negative = !bytes.empty() && bytes.front() == 0xFF;
        if (negative) {
            bytes = bytes.subspan(1);
        }
        const auto value = bcd(bytes);
        if (!value) {
            return {};
        }
        const std::string sign = negative ? "-" : "";
        if (element.digits <= 0) {
            return sign + *value;
        }
        const auto digits = static_cast<std::size_t>(element.digits);
        if (digits >= value->size()) {
            return sign + "0." + std::string(digits - value->size(), '0') + *value;
        }
        return sign + value->substr(0, value->size() - digits) + '.' +
            value->substr(value->size() - digits);
    }
    if (element.encoding == "TIME_YYMMDDHHMMSS") {
        const auto value = bcd(bytes);
        if (!value || value->size() < 10) {
            return {};
        }
        return "20" + value->substr(0, 2) + '-' + value->substr(2, 2) + '-' + value->substr(4, 2) +
            'T' + value->substr(6, 2) + ':' + value->substr(8, 2) + ':' +
            (value->size() >= 12 ? value->substr(10, 2) : "00");
    }
    if (element.encoding == "JPEG") {
        if (bytes.size() <= 2 || bytes[0] != 0xFF || bytes[1] != 0xD8) {
            return "INVALID_JPEG";
        }
        return "data:image/jpeg;base64," + ruvia::base64_encode(std::as_bytes(bytes));
    }
    return ruvia::encode_upper_hex(std::as_bytes(bytes));
}

inline std::optional<std::int64_t> reportTimeMilliseconds(std::span<const std::uint8_t> body, std::string_view timezone) {
    if (body.size() < 8 || timezone.size() != 6 ||
        (timezone.front() != '+' && timezone.front() != '-') || timezone[3] != ':') {
        return std::nullopt;
    }
    const auto timestamp = bcd(body.subspan(2, 6));
    if (!timestamp || timestamp->size() != 12) {
        return std::nullopt;
    }
    const auto pair = [&](std::size_t offset) {
        return ((*timestamp)[offset] - '0') * 10 + ((*timestamp)[offset + 1] - '0');
    };
    const auto year = 2000 + pair(0);
    const auto month = pair(2);
    const auto day = pair(4);
    const auto hour = pair(6);
    const auto minute = pair(8);
    const auto second = pair(10);
    static constexpr std::array<int, 12> monthDays{ 31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31 };
    const auto leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    if (month < 1 || month > 12 || day < 1 ||
        day > monthDays[static_cast<std::size_t>(month - 1)] + (month == 2 && leap ? 1 : 0) ||
        hour > 23 || minute > 59 || second > 59) {
        return std::nullopt;
    }
    const auto daysFromCivil = [](int civilYear, unsigned civilMonth, unsigned civilDay) {
        civilYear -= civilMonth <= 2;
        const auto era = (civilYear >= 0 ? civilYear : civilYear - 399) / 400;
        const auto yearOfEra = static_cast<unsigned>(civilYear - era * 400);
        const auto adjustedMonth = civilMonth > 2 ? civilMonth - 3 : civilMonth + 9;
        const auto dayOfYear = (153 * adjustedMonth + 2) / 5 + civilDay - 1;
        const auto dayOfEra = yearOfEra * 365 + yearOfEra / 4 - yearOfEra / 100 + dayOfYear;
        return static_cast<std::int64_t>(era) * 146097 + dayOfEra - 719468;
    };
    const auto offsetHour = (timezone[1] - '0') * 10 + (timezone[2] - '0');
    const auto offsetMinute = (timezone[4] - '0') * 10 + (timezone[5] - '0');
    if (offsetHour > 14 || offsetMinute > 59) {
        return std::nullopt;
    }
    auto offsetSeconds = (offsetHour * 60 + offsetMinute) * 60;
    if (timezone.front() == '-') {
        offsetSeconds = -offsetSeconds;
    }
    const auto localSeconds =
        daysFromCivil(year, static_cast<unsigned>(month), static_cast<unsigned>(day)) * 86400 +
        hour * 3600 + minute * 60 + second;
    return (localSeconds - offsetSeconds) * 1000;
}

// 定时报、加报的标准正文：流水号、发报时间、测站地址/分类、观测时间。
// 只按结构读取，不能搜索载荷中的 F0F0（图片或自定义数值也可能包含它）。
inline std::optional<std::int64_t> observationTimeMilliseconds(
    std::span<const std::uint8_t> body,
    std::uint8_t functionCode,
    std::string_view timezone
) {
    if ((functionCode != 0x32 && functionCode != 0x33) || body.size() < 23 ||
        body[8] != 0xF1 || body[9] != 0xF1 || body[16] != 0xF0 || body[17] != 0xF0) {
        return std::nullopt;
    }
    std::array<std::uint8_t, 8> timestamp{};
    std::copy_n(body.begin() + 18, 5, timestamp.begin() + 2);
    return reportTimeMilliseconds(timestamp, timezone);
}

} // namespace detail

class Session final : public ProtocolSession,
                      public CommandCapabilitySession,
                      public DeadlineCapabilitySession {
  public:
    Session(LinkDefinition link, std::string connectionId, std::shared_ptr<const RuntimeSnapshot> snapshot, std::vector<const DeviceDefinition*> devices);

    [[nodiscard]] CommandCapabilitySession* commandCapability() noexcept override { return this; }

    [[nodiscard]] DeadlineCapabilitySession* deadlineCapability() noexcept override { return this; }

    // 恢复已完成业务交换的请求上下文，用于平台离线解码，不产生发送动作。
    void restoreAcquisitionRequest(std::span<const std::uint8_t> bytes, std::string id);

    [[nodiscard]] std::vector<ProtocolAction> consume(const ProtocolInput& input) override;

    [[nodiscard]] std::vector<ProtocolAction> disconnected(std::string_view reason) override;

    [[nodiscard]] std::vector<ProtocolAction> execute(ProtocolCommand command) override;

    [[nodiscard]] std::vector<ProtocolAction> cancelSend(std::string_view commandId) override;

    [[nodiscard]] std::vector<ProtocolAction> deadline(std::uint64_t token) override;

    [[nodiscard]] std::vector<ProtocolAction> parsedPublished(std::uint64_t publicationToken) override;

  private:
    struct ParsedFrame {
        std::string acquisitionId;
        std::string deviceCode;
        std::uint8_t centerCode = 0;
        std::array<std::uint8_t, 2> password{};
        std::uint8_t functionCode = 0;
        bool upstream = false;
        bool multiPacket = false;
        std::uint8_t ending = 0;
        std::uint16_t totalPackets = 0;
        std::uint16_t sequence = 0;
        std::vector<std::uint8_t> body;
        message::RawPayloads rawFrames;
        std::vector<std::string> rawPacketIds;
    };

    struct PendingCommand {
        std::string id;
        std::string deviceCode;
        std::uint8_t functionCode = 0;
        std::uint64_t deadlineToken = 0;
        std::chrono::milliseconds timeout{ 3000 };
        std::vector<std::uint8_t> retryFrame;
        unsigned retries = 0;
        std::uint64_t latestPublication = 0;
        bool finalReceived = false;
    };

    struct MultiPacket {
        std::uint16_t total = 0;
        std::map<std::uint16_t, std::vector<std::uint8_t>> bodies;
        std::map<std::uint16_t, message::RawPacket> rawFrames;
        std::map<std::uint16_t, std::string> rawPacketIds;
        std::uint64_t deadlineToken = 0;
        std::chrono::steady_clock::time_point totalDeadline{};
        ParsedFrame header;
        std::map<std::uint16_t, unsigned> retries;
        std::size_t byteCount = 0;
        bool completed = false;
    };

    struct UnpublishedReport {
        std::string commandId;
        ParsedFrame header;
        bool confirm = false;
    };

    struct RecentResponse {
        std::string acquisitionId;
        std::string completedCommand;
        bool confirm = false;
    };

    [[nodiscard]] std::string reportAcquisition(const DeviceDefinition& device, const ParsedFrame& frame) const;

    [[nodiscard]] std::vector<std::uint8_t> confirmation(const ParsedFrame& frame, std::uint8_t ending, std::uint16_t sequence = 0) const;

    void appendReportActions(std::vector<ProtocolAction>& actions, const ProtocolInput& input, const DeviceDefinition& device, const ParsedFrame& frame);

    [[nodiscard]] std::vector<ProtocolAction> requestMissingPacket(MultiPacket& packet);

    void failAssemblyCommand(std::vector<ProtocolAction>& actions, const ParsedFrame& frame);

    [[nodiscard]] const DeviceDefinition*
    findDevice(const ProtocolCommand& command) const noexcept;

    void compileElementCommand(const DeviceDefinition& device, ProtocolCommand& command);

    [[nodiscard]] std::vector<ProtocolAction> consumeFrame(const ProtocolInput& input, std::vector<std::uint8_t> frame);

    [[nodiscard]] std::optional<ParsedFrame> parseFrame(std::vector<std::uint8_t> frame) const;

    [[nodiscard]] std::vector<ProtocolAction>
    consumeMulti(const ProtocolInput& input, const DeviceDefinition& device, ParsedFrame frame);

    [[nodiscard]] ProtocolAction parsedAction(const ProtocolInput& input, const DeviceDefinition& device, const ParsedFrame& frame, std::int64_t sentAt) const;

    [[nodiscard]] message::ReportPtr decodeValues(const DeviceDefinition& device, const ParsedFrame& frame, std::optional<std::int64_t> sampleAt) const;

    static std::string normalizeCode(std::string_view code) {
        return code.size() >= 10 ? std::string(code.substr(code.size() - 10))
                                 : std::string(10 - code.size(), '0') + std::string(code);
    }

    [[nodiscard]] std::optional<std::chrono::milliseconds>
    remainingMultiPacketIdle(const MultiPacket& packet) const noexcept {
        const auto remaining = *ruvia::operation_deadline(packet.totalDeadline).remaining();
        if (remaining == std::chrono::milliseconds::zero()) {
            return std::nullopt;
        }
        return (std::min)(std::chrono::milliseconds(kMultiPacketIdleTimeout), remaining);
    }

    static constexpr std::array<std::uint8_t, 2> kHeader{ 0x7E, 0x7E };
    static constexpr std::size_t kHeaderLength = 13;
    static constexpr std::size_t kMaximumBodyLength = 4095;
    static constexpr std::size_t kMaximumPackets = 4095;
    static constexpr std::size_t kMaximumAssemblyBytes = 8 * 1024 * 1024;
    static constexpr std::size_t kMaximumReceiveBuffer = 1024 * 1024;
    static constexpr auto kMultiPacketIdleTimeout = std::chrono::seconds(30);
    static constexpr auto kMultiPacketTotalTimeout = std::chrono::seconds(180);

    LinkDefinition link_;
    std::string connectionId_;
    std::shared_ptr<const RuntimeSnapshot> snapshot_;
    std::vector<const DeviceDefinition*> devices_;
    std::map<std::string, const DeviceDefinition*, std::less<>> devicesByCode_;
    std::set<std::string, std::less<>> boundDeviceIds_;
    std::vector<std::uint8_t> receiveBuffer_;
    std::uint64_t nextPacketSequence_ = 0;
    std::map<std::string, PendingCommand, std::less<>> pendingCommands_;
    std::map<std::string, MultiPacket, std::less<>> multiPackets_;
    std::uint64_t nextDeadlineToken_ = 1;
    std::uint64_t nextPublicationToken_ = 1;
    std::map<std::string, ParsedFrame, std::less<>> stationHeaders_;
    std::map<std::uint64_t, UnpublishedReport> unpublishedReports_;
    std::map<std::string, std::deque<RecentResponse>, std::less<>> recentResponses_;

    struct PredecodedGuide final {
        std::vector<std::uint8_t> bytes;
        std::string upperHex;
    };

    [[nodiscard]] const std::vector<std::uint8_t>& guideBytesFor(const ElementDefinition& element) const;

    [[nodiscard]] const std::string& guideUpperFor(const ElementDefinition& element) const;

    std::map<const ElementDefinition*, PredecodedGuide> predecodedGuides_;
    std::set<std::string, std::less<>> ambiguousDevices_;
};

class SessionFactory final : public ProtocolSessionFactory {
  public:
    [[nodiscard]] const ProtocolDefinition& definition() const noexcept override {
        return kSl651Protocol;
    }

    [[nodiscard]] bool packetMatchesDevice(const DeviceDefinition& device, std::string_view direction, std::span<const std::uint8_t> bytes) const noexcept override;

  protected:
    [[nodiscard]] std::unique_ptr<ProtocolSession>
    createDeviceSession(const LinkDefinition& link, std::string_view connectionId, std::string_view, const std::shared_ptr<const RuntimeSnapshot>& snapshot, std::vector<const DeviceDefinition*> devices) const override {
        return std::make_unique<Session>(link, std::string(connectionId), snapshot, std::move(devices));
    }
};

} // namespace service::collector::sl651
