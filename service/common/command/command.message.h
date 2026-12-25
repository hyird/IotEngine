#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>

#include <ruvia/model_json.h>

#include "service/common/http/http.h"

namespace service::message::command {

// command.submit: 设备写指令提交（管理接口经 RPC 调用）；elements 为 [要素 ID, 写入值] 对，回执为按序的命令 ID。
RUVIA_MODEL(SubmitRequest, RUVIA_REQUIRED_FIELD(actor, ruvia::model_string), RUVIA_REQUIRED_FIELD(idempotencyKey, ruvia::model_string), RUVIA_REQUIRED_FIELD(deviceId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(mqttMessageId, ruvia::model_string), RUVIA_REQUIRED_FIELD(elements, ruvia::model_array<ruvia::model_array<ruvia::model_string>>));

RUVIA_MODEL(SubmitResult, RUVIA_REQUIRED_FIELD(commandIds, ruvia::model_array<ruvia::model_string>));

// command_operation 存储及事件沿用 elementId，管理 API 单独映射为 element_id。
RUVIA_MODEL(StoredCommandElement, RUVIA_REQUIRED_FIELD(elementId, ruvia::model_string), RUVIA_REQUIRED_FIELD(value, ruvia::model_string));
RUVIA_MODEL(StoredActualValue, RUVIA_REQUIRED_FIELD(elementId, ruvia::model_string), RUVIA_REQUIRED_FIELD(name, ruvia::model_string), RUVIA_REQUIRED_FIELD(kind, ruvia::model_string), RUVIA_REQUIRED_FIELD(value, ruvia::model_string), RUVIA_REQUIRED_FIELD(unit, ruvia::model_string));

inline constexpr std::size_t kMaxActualValues = 8;

enum class CommandStatus : std::uint8_t {
    Accepted,
    Dispatching,
    AwaitingResult,
    Succeeded,
    Rejected,
    Unknown,
    ReadbackMismatch,
    Failed,
};

enum class CommandAction : std::uint8_t {
    Claim,
    DispatchSucceeded,
    Reject,
    Expire,
    ConfirmSucceeded,
    ConfirmReadbackMismatch,
    ConfirmFailed,
};

[[nodiscard]] constexpr std::string_view commandStatusText(CommandStatus status) noexcept {
    switch (status) {
        case CommandStatus::Accepted:
            return "ACCEPTED";
        case CommandStatus::Dispatching:
            return "DISPATCHING";
        case CommandStatus::AwaitingResult:
            return "AWAITING_RESULT";
        case CommandStatus::Succeeded:
            return "SUCCEEDED";
        case CommandStatus::Rejected:
            return "REJECTED";
        case CommandStatus::Unknown:
            return "UNKNOWN";
        case CommandStatus::ReadbackMismatch:
            return "READBACK_MISMATCH";
        case CommandStatus::Failed:
            return "FAILED";
    }
    return "UNKNOWN";
}

[[nodiscard]] constexpr std::optional<CommandStatus> parseCommandStatus(std::string_view text) noexcept {
    if (text == "ACCEPTED") {
        return CommandStatus::Accepted;
    }
    if (text == "DISPATCHING") {
        return CommandStatus::Dispatching;
    }
    if (text == "AWAITING_RESULT") {
        return CommandStatus::AwaitingResult;
    }
    if (text == "SUCCEEDED") {
        return CommandStatus::Succeeded;
    }
    if (text == "REJECTED") {
        return CommandStatus::Rejected;
    }
    if (text == "UNKNOWN") {
        return CommandStatus::Unknown;
    }
    if (text == "READBACK_MISMATCH") {
        return CommandStatus::ReadbackMismatch;
    }
    if (text == "FAILED") {
        return CommandStatus::Failed;
    }
    return std::nullopt;
}

// 显式纯领域命令状态机：所有合法迁移与终态约束集中于此，零 I/O 依赖。
struct CommandStateMachine final {
    [[nodiscard]] static constexpr bool isTerminal(CommandStatus status) noexcept {
        return status == CommandStatus::Succeeded || status == CommandStatus::Rejected ||
            status == CommandStatus::Unknown || status == CommandStatus::ReadbackMismatch ||
            status == CommandStatus::Failed;
    }

    [[nodiscard]] static constexpr bool acceptsDeviceReceipt(CommandStatus status) noexcept {
        return status == CommandStatus::Dispatching || status == CommandStatus::AwaitingResult ||
            status == CommandStatus::Unknown;
    }

    [[nodiscard]] static service::common::Result<CommandStatus> transition(CommandStatus current, CommandAction action) {
        switch (action) {
            case CommandAction::Claim:
                if (current == CommandStatus::Accepted) {
                    return CommandStatus::Dispatching;
                }
                break;
            case CommandAction::DispatchSucceeded:
                if (current == CommandStatus::Dispatching) {
                    return CommandStatus::AwaitingResult;
                }
                break;
            case CommandAction::Reject:
                if (current == CommandStatus::Accepted || current == CommandStatus::Dispatching) {
                    return CommandStatus::Rejected;
                }
                break;
            case CommandAction::Expire:
                if (current == CommandStatus::Accepted) {
                    return CommandStatus::Rejected;
                }
                if (current == CommandStatus::Dispatching || current == CommandStatus::AwaitingResult) {
                    return CommandStatus::Unknown;
                }
                break;
            case CommandAction::ConfirmSucceeded:
                if (acceptsDeviceReceipt(current)) {
                    return CommandStatus::Succeeded;
                }
                break;
            case CommandAction::ConfirmReadbackMismatch:
                if (acceptsDeviceReceipt(current)) {
                    return CommandStatus::ReadbackMismatch;
                }
                break;
            case CommandAction::ConfirmFailed:
                if (acceptsDeviceReceipt(current)) {
                    return CommandStatus::Failed;
                }
                break;
        }
        return service::common::err(service::common::DomainError::conflict("设备命令状态不允许该操作"));
    }
};

inline bool terminalState(std::string_view state) {
    const auto parsed = parseCommandStatus(state);
    return parsed && CommandStateMachine::isTerminal(*parsed);
}

} // namespace service::message::command
