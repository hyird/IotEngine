#pragma once

#include <cstddef>
#include <string>
#include <string_view>
#include <vector>

namespace service::message {

inline constexpr std::string_view kConfigStreamPrefix = "iot:channel:config:worker:";
inline constexpr std::string_view kCommandStreamPrefix = "iot:channel:command:worker:";
inline constexpr std::string_view kControlStreamPrefix = "iot:channel:control:worker:";
inline constexpr std::string_view kDeadLetterStreamPrefix = "iot:channel:dead-letter:worker:";

inline std::string workerStream(std::string_view prefix, std::size_t workerIndex, std::string_view suffix, std::string_view instance) {
    return std::string(prefix) + std::string(instance) + ":" + std::to_string(workerIndex) + std::string(suffix);
}

inline std::string configStream(std::size_t workerIndex, std::string_view instance) {
    return workerStream(kConfigStreamPrefix, workerIndex, {}, instance);
}

inline std::string parsedStream() {
    return "iot:v3:telemetry";
}

inline std::string commandStream(std::size_t workerIndex, bool highPriority, std::string_view instance) {
    return workerStream(kCommandStreamPrefix, workerIndex, highPriority ? ":high" : ":normal", instance);
}

inline std::string commandResultStream() {
    return "iot:v3:command-result";
}

inline std::string controlStream(std::size_t workerIndex, std::string_view instance) {
    return workerStream(kControlStreamPrefix, workerIndex, {}, instance);
}

inline std::string deadLetterStream(std::size_t workerIndex, std::string_view instance) {
    return workerStream(kDeadLetterStreamPrefix, workerIndex, {}, instance);
}

struct StreamField {
    std::string name;
    std::string value;
};

struct StreamMessage {
    std::string id;
    std::vector<StreamField> fields;

    [[nodiscard]] std::string_view get(std::string_view name) const noexcept {
        for (const auto& field : fields) {
            if (field.name == name) {
                return field.value;
            }
        }
        return {};
    }
};

} // namespace service::message
