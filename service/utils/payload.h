#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include <ruvia/model_json.h>

#include "service/utils/json.h"

namespace service::utils {

using PayloadScalar = std::variant<std::string, double, bool>;

template <typename Visitor>
inline void visitPayloadParts(std::string_view input, std::string_view delimiter, Visitor&& visitor) {
    if (delimiter.empty()) {
        throw std::invalid_argument("分隔符不能为空");
    }
    for (;;) {
        const auto position = input.find(delimiter);
        visitor(input.substr(0, position));
        if (position == std::string_view::npos) {
            return;
        }
        input.remove_prefix(position + delimiter.size());
    }
}

[[nodiscard]] std::vector<std::string_view> splitPayload(std::string_view input, std::string_view delimiter);

[[nodiscard]] std::size_t payloadIndex(std::string_view input);

struct BinaryPayloadField {
    std::size_t offset, length;
    std::string_view encoding;
    bool littleEndian;

    explicit BinaryPayloadField(std::string_view selector);
};

[[nodiscard]] std::string payloadScalarText(const PayloadScalar& value);
[[nodiscard]] std::string payloadScalarText(PayloadScalar&& value);
[[nodiscard]] std::string payloadScalarJson(const PayloadScalar& value);
[[nodiscard]] std::optional<double> payloadNumber(const PayloadScalar& value);
[[nodiscard]] std::optional<PayloadScalar> convertPayloadValue(PayloadScalar input, std::string_view type);
[[nodiscard]] std::optional<std::int64_t> payloadTimestamp(const PayloadScalar& value, std::string_view format, std::string_view timezone);

// A record borrows its token or bytes for the duration of field extraction.
class PayloadRecord {
  public:
    explicit PayloadRecord(const ruvia::json_value_view& json) : json_(&json) {}

    PayloadRecord(ruvia::json_value_view&&) = delete;

    explicit PayloadRecord(std::string_view bytes) : input_(bytes) {}

    PayloadRecord(std::string_view text, std::string_view delimiter) : columns_(splitPayload(text, delimiter)) {}

    [[nodiscard]] std::optional<PayloadScalar> field(std::string_view selector) const;

  private:
    const ruvia::json_value_view* json_ = nullptr;
    std::string_view input_;
    std::vector<std::string_view> columns_;
};

// One borrowed payload per publication. All matching subscriptions and command
// responses share its lazy JSON index, including the result of a failed parse.
class PayloadMessage {
  public:
    explicit PayloadMessage(ruvia::borrowed_text input) : input_(input) {}

    const ruvia::json_value_view& json(const char* error = "JSON 无效") &;

    template <typename Visitor>
    void visitRecords(std::string_view format, std::string_view recordsPath, std::string_view recordDelimiter, std::size_t recordLength, std::string_view delimiter, Visitor&& visitor) {
        constexpr std::size_t maxRecords = 256;
        std::size_t count = 0;
        const auto emit = [&](const PayloadRecord& record) {
            if (++count > maxRecords) {
                throw std::invalid_argument("单条消息最多 256 条设备记录");
            }
            visitor(record);
        };
        if (format == "json") {
            constexpr auto invalid = "JSON 无效或记录路径不存在";
            const bool found = visitJsonField(json(invalid), recordsPath, [&](const ruvia::json_value_view& records) {
                if (records.is_array()) {
                    (void)records.for_each_element([&](const ruvia::json_value_view& record) {
                        emit(PayloadRecord(record));
                        return true;
                    });
                } else {
                    emit(PayloadRecord(records));
                }
            });
            if (!found) {
                throw std::invalid_argument(invalid);
            }
        } else if (format == "text") {
            visitPayloadParts(input_, recordDelimiter, [&](std::string_view row) {
                if (!row.empty()) {
                    emit(PayloadRecord(row, delimiter));
                }
            });
        } else if (format == "binary") {
            if (!recordLength) {
                recordLength = input_.size();
            }
            if (!recordLength || input_.size() % recordLength || input_.size() / recordLength > maxRecords) {
                throw std::invalid_argument("二进制记录长度不匹配");
            }
            for (std::size_t i = 0; i < input_.size(); i += recordLength) {
                visitor(PayloadRecord(input_.substr(i, recordLength)));
            }
        } else {
            throw std::invalid_argument("负载格式无效");
        }
    }

  private:
    std::string_view input_;
    std::optional<decltype(ruvia::json_value_view::parse(input_))> parsed_;
};

void writeBinaryPayloadField(std::string& output, std::vector<bool>& occupied, std::string_view selector, const PayloadScalar& input);

} // namespace service::utils
