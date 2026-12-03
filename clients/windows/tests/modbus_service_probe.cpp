#include <atomic>
#include <chrono>
#include <iostream>
#include <memory>
#include <mutex>
#include <stop_token>
#include <string>
#include <vector>

#include "../common/json.h"
#include "../common/text.h"
#include "../modbus_server/modbus.service.h"

using iotvpn::Json;

namespace {

struct MemoryStorage {
    mutable std::mutex mutex;
    Json config = nullptr;
    std::string refresh;
    int saveConfigCount = 0;
    int saveRefreshCount = 0;
    int clearRefreshCount = 0;
    bool failNextSaveRefresh = false;

    modbus_server::ServiceStorage callbacks() {
        return {
            [this] {
                std::lock_guard lock(mutex);
                return config;
            },
            [this](const Json& next) {
                std::lock_guard lock(mutex);
                config = next;
                ++saveConfigCount;
            },
            [this] {
                std::lock_guard lock(mutex);
                return refresh;
            },
            [this](std::string_view next) {
                std::lock_guard lock(mutex);
                if (failNextSaveRefresh) {
                    failNextSaveRefresh = false;
                    throw std::runtime_error("Simulated registry write failure");
                }
                refresh.assign(next);
                ++saveRefreshCount;
            },
            [this] {
                std::lock_guard lock(mutex);
                refresh.clear();
                ++clearRefreshCount;
            },
        };
    }

    Json snapshot() const {
        std::lock_guard lock(mutex);
        return {
            { "config", config },
            { "refresh", refresh },
            { "saveConfigCount", saveConfigCount },
            { "saveRefreshCount", saveRefreshCount },
            { "clearRefreshCount", clearRefreshCount },
        };
    }
};

} // namespace

int main() {
    try {
        std::string line;
        if (!std::getline(std::cin, line)) {
            return 2;
        }
        const auto init = iotvpn::parseJson(line, iotvpn::MaxHttpMessageBytes);
        const modbus_server::PlatformAddress platform{
            iotvpn::utf16(init.value("platformHost", std::string("127.0.0.1"))),
            init.at("platformPort").get<unsigned short>(),
            init.value("platformTls", false),
        };
        auto initialRetryDelay = std::chrono::milliseconds(init.value("initialRetryDelayMs", 150));
        auto maxRetryDelay = std::chrono::milliseconds(init.value("maxRetryDelayMs", 300));
        auto sessionRenewal = std::chrono::milliseconds(init.value("sessionRenewalMs", 43200000));

        MemoryStorage storage;
        if (init.contains("initialConfig")) {
            storage.config = init.at("initialConfig");
        }
        if (init.contains("initialRefresh")) {
            storage.refresh = init.at("initialRefresh").get<std::string>();
        }

        std::stop_source stopSource;
        auto service = std::make_unique<modbus_server::GatewayService>(
            stopSource.get_token(),
            platform,
            storage.callbacks(),
            initialRetryDelay,
            maxRetryDelay,
            sessionRenewal
        );

        std::cout << Json{ { "ready", true } }.dump() << std::endl;

        while (std::getline(std::cin, line)) {
            if (line.empty()) {
                continue;
            }
            const auto cmd = iotvpn::parseJson(line, iotvpn::MaxHttpMessageBytes);
            const auto action = cmd.at("action").get<std::string>();
            if (action == "stop") {
                stopSource.request_stop();
                service.reset();
                std::cout << Json{ { "ok", true } }.dump() << std::endl;
                break;
            }
            if (action == "execute") {
                try {
                    const auto result = service->execute(cmd.at("request"));
                    std::cout << Json{ { "ok", true }, { "response", result } }.dump() << std::endl;
                } catch (const std::exception& error) {
                    std::cout << Json{ { "ok", false }, { "error", error.what() } }.dump() << std::endl;
                }
            } else if (action == "inspect") {
                std::cout << Json{ { "ok", true }, { "storage", storage.snapshot() } }.dump() << std::endl;
            } else if (action == "failNextSaveRefresh") {
                {
                    std::lock_guard lock(storage.mutex);
                    storage.failNextSaveRefresh = cmd.value("value", true);
                }
                std::cout << Json{ { "ok", true } }.dump() << std::endl;
            } else if (action == "stopServiceOnly") {
                stopSource.request_stop();
                service.reset();
                std::cout << Json{ { "ok", true } }.dump() << std::endl;
            } else if (action == "startService") {
                stopSource = std::stop_source{};
                if (cmd.contains("initialRetryDelayMs")) {
                    initialRetryDelay = std::chrono::milliseconds(cmd.at("initialRetryDelayMs").get<int>());
                }
                if (cmd.contains("maxRetryDelayMs")) {
                    maxRetryDelay = std::chrono::milliseconds(cmd.at("maxRetryDelayMs").get<int>());
                }
                if (cmd.contains("sessionRenewalMs")) {
                    sessionRenewal = std::chrono::milliseconds(cmd.at("sessionRenewalMs").get<int>());
                }
                service = std::make_unique<modbus_server::GatewayService>(
                    stopSource.get_token(),
                    platform,
                    storage.callbacks(),
                    initialRetryDelay,
                    maxRetryDelay,
                    sessionRenewal
                );
                std::cout << Json{ { "ok", true } }.dump() << std::endl;
            } else if (action == "restart") {
                stopSource.request_stop();
                service.reset();
                stopSource = std::stop_source{};
                if (cmd.contains("initialRetryDelayMs")) {
                    initialRetryDelay = std::chrono::milliseconds(cmd.at("initialRetryDelayMs").get<int>());
                }
                if (cmd.contains("maxRetryDelayMs")) {
                    maxRetryDelay = std::chrono::milliseconds(cmd.at("maxRetryDelayMs").get<int>());
                }
                if (cmd.contains("sessionRenewalMs")) {
                    sessionRenewal = std::chrono::milliseconds(cmd.at("sessionRenewalMs").get<int>());
                }
                service = std::make_unique<modbus_server::GatewayService>(
                    stopSource.get_token(),
                    platform,
                    storage.callbacks(),
                    initialRetryDelay,
                    maxRetryDelay,
                    sessionRenewal
                );
                std::cout << Json{ { "ok", true } }.dump() << std::endl;
            } else {
                std::cout << Json{ { "ok", false }, { "error", "unknown action" } }.dump() << std::endl;
            }
        }
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
