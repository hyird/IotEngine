#pragma once

#include <functional>
#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/edge/edge.message.h"
#include "service/common/worker/port.h"

namespace service::common {

struct EdgeNodePort final {
    ruvia::task<void> (*executeNodeOperation)(ruvia::context&, service::message::edge::NodeOperation, std::string_view, std::string_view){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return executeNodeOperation;
    }
};

struct EdgeSerialPort final {
    ruvia::task<std::string> (*executeSerialOperation)(ruvia::upgraded_context&, std::string_view, const service::message::serial_debug::Request&){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return executeSerialOperation;
    }
};

struct EdgeTerminalPort final {
    ruvia::task<std::string> (*executeTerminalOperation)(ruvia::upgraded_context&, std::string_view, const service::message::terminal::Request&){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return executeTerminalOperation;
    }
};

struct EdgeFirmwarePort final {
    std::function<void()> scheduleFirmwareCleanup;

    [[nodiscard]] explicit operator bool() const noexcept {
        return static_cast<bool>(scheduleFirmwareCleanup);
    }
};

} // namespace service::common
