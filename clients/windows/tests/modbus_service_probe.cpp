#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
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

        std::mutex statusMutex;
        std::condition_variable statusReady;
        std::deque<Json> statusFrames;
        std::jthread statusWatch;
        while (std::getline(std::cin, line)) {
            if (line.empty()) {
                continue;
            }
            const auto cmd = iotvpn::parseJson(line, iotvpn::MaxHttpMessageBytes);
            const auto action = cmd.at("action").get<std::string>();
            if (action == "stop") {
                statusWatch = {};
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
            } else if (action == "watchStatus") {
                if (statusWatch.joinable()) {
                    throw std::logic_error("Status watch is already active");
                }
                statusWatch = std::jthread([&](std::stop_token stop) {
                    service->watchStatus(stop, [&](const Json& state) {
                        {
                            std::lock_guard lock(statusMutex);
                            statusFrames.push_back(state);
                        }
                        statusReady.notify_one();
                    });
                });
                std::cout << Json{ { "ok", true } }.dump() << std::endl;
            } else if (action == "nextStatus") {
                std::unique_lock lock(statusMutex);
                const auto timeout = std::chrono::milliseconds(cmd.value("timeoutMs", 3000));
                if (statusReady.wait_for(lock, timeout, [&] {
                        return !statusFrames.empty();
                    })) {
                    std::cout << Json{ { "state", std::move(statusFrames.front()) } }.dump() << std::endl;
                    statusFrames.pop_front();
                } else {
                    std::cout << Json{ { "state", nullptr } }.dump() << std::endl;
                }
            } else if (action == "closeStatusWatch") {
                statusWatch = {};
                statusFrames.clear();
                std::cout << Json{ { "ok", true } }.dump() << std::endl;
            } else if (action == "inspect") {
                std::cout << Json{ { "ok", true }, { "storage", storage.snapshot() } }.dump() << std::endl;
            } else if (action == "failNextSaveRefresh") {
                {
                    std::lock_guard lock(storage.mutex);
                    storage.failNextSaveRefresh = cmd.value("value", true);
                }
                std::cout << Json{ { "ok", true } }.dump() << std::endl;
            } else if (action == "stopServiceOnly") {
                statusWatch = {};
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
                statusWatch = {};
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
