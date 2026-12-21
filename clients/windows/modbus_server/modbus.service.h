#pragma once

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>

#include "../common/platform_http.h"
#include "modbus.config.h"
#include "modbus.runtime.h"
#include "modbus.store.h"

namespace modbus_server {

struct ServiceStorage {
    std::function<Json()> loadConfiguration;
    std::function<void(const Json&)> saveConfiguration;
    std::function<std::string()> loadRefresh;
    std::function<void(std::string_view)> saveRefresh;
    std::function<void()> clearRefresh;
};

inline ServiceStorage defaultServiceStorage() {
    return {
        [] {
            return loadConfiguration();
        },
        [](const Json& config) {
            saveConfiguration(config);
        },
        [] {
            return loadRefresh();
        },
        [](std::string_view refresh) {
            saveRefresh(refresh);
        },
        [] {
            clearRefresh();
        },
    };
}

class GatewayService {
  public:
    explicit GatewayService(
        std::stop_token stop,
        PlatformAddress platform = platformAddress(),
        ServiceStorage storage = defaultServiceStorage(),
        std::chrono::milliseconds initialRetryDelay = std::chrono::seconds(2),
        std::chrono::milliseconds maxRetryDelay = std::chrono::seconds(30),
        std::chrono::milliseconds sessionRenewalInterval = std::chrono::hours(12)
    )
        : stop_(std::move(stop)),
          platform_(std::move(platform)),
          storage_(std::move(storage)),
          initialRetryDelay_(initialRetryDelay),
          maxRetryDelay_(std::max(initialRetryDelay, maxRetryDelay)),
          sessionRenewalInterval_(sessionRenewalInterval) {
        try {
            const auto stored = storage_.loadConfiguration();
            if (!stored.is_null()) {
                configuration_ = stored.at("settings");
            }
            tokens_.refresh = storage_.loadRefresh();
            if (!stored.is_null() && stored.at("enabled").get<bool>()) {
                try {
                    start(false);
                } catch (const std::invalid_argument& error) {
                    // Permanent configuration validation error: stay stopped without retry loop.
                    startupError_ = error.what();
                } catch (const std::exception& error) {
                    startupError_ = error.what();
                    if (!tokens_.refresh.empty() && hasConfiguredPoints(configuration_)) {
                        scheduleStartupRetry();
                    }
                }
            }
        } catch (const std::exception& error) {
            startupError_ = error.what();
        }
    }

    ~GatewayService() { cancelStartupRetry(); }

    GatewayService(const GatewayService&) = delete;
    GatewayService& operator=(const GatewayService&) = delete;

    void watchStatus(std::stop_token stop, const std::function<void(const Json&)>& publish) const {
        std::uint64_t revision{};
        Json last;
        while (!stop.stop_requested()) {
            {
                std::unique_lock lock(statusGate_);
                if (!statusChanged_.wait(lock, stop, [&] {
                        return last.is_null() || statusRevision_ != revision;
                    })) {
                    return;
                }
                revision = statusRevision_;
            }
            Json state;
            {
                std::lock_guard lock(serviceGate_);
                state = statusLocked();
            }
            if (!stop.stop_requested() && state != last) {
                publish(state);
                last = std::move(state);
            }
        }
    }

    Json execute(const Json& request) {
        const auto command = request.at("command").get<std::string>();
        if (command == "status") {
            std::lock_guard lock(serviceGate_);
            return { { "success", true }, { "settings", configuration_ }, { "state", statusLocked() } };
        }
        cancelStartupRetry();
        std::lock_guard lock(serviceGate_);

        struct StatusNotification {
            GatewayService& service;

            ~StatusNotification() { service.notifyStatusChanged(); }
        } notify{ *this };

        if (command == "save") {
            requireStopped();
            auto settings = request.at("settings");
            auto parsed = parseSettings(settings, SettingsMode::Save);
            auto& slaves = settings.at("slaves");
            for (std::size_t i = 0; i < slaves.size(); ++i) {
                if (auto device = slaves[i].find("deviceId"); device != slaves[i].end()) {
                    *device = std::move(parsed.slaves[i].deviceId);
                }
            }
            storage_.saveConfiguration({ { "settings", settings }, { "enabled", false } });
            configuration_ = std::move(settings);
            startupError_.clear();
        } else if (command == "login") {
            if (runtime_) {
                if (!runtime_->status().value("sessionExpired", false)) {
                    requireStopped();
                }
                // Session expired while running: automatically tear down the defunct runtime
                // so the user can re-authenticate from the login view without a deadlock.
                stop();
                try {
                    storage_.clearRefresh();
                } catch (...) {
                }
                tokens_ = {};
            }
            RequestTimeout timeout(stop_, std::chrono::seconds(50));
            auto next = login(
                platform_,
                request.at("username").get_ref<const std::string&>(),
                request.at("password").get_ref<const std::string&>(),
                timeout.token()
            );
            auto devices = platformDevices(platform_, next.access, timeout.token());
            storage_.saveRefresh(next.refresh);
            tokens_ = std::move(next);
            startupError_.clear();
            return { { "success", true }, { "state", statusLocked() }, { "devices", std::move(devices) } };
        } else if (command == "devices" || command == "points") {
            requireStopped();
            const auto device = command == "points" ? request.at("deviceId").get<std::string>() : std::string{};
            if (command == "points" && !uuid(device)) {
                throw std::invalid_argument("设备 ID 无效");
            }
            RequestTimeout timeout(stop_, std::chrono::seconds(50));
            auto entries = catalog(device, timeout.token());
            return { { "success", true }, { "state", statusLocked() }, { command, std::move(entries) } };
        } else if (command == "start") {
            if (!runtime_) {
                start(true);
            }
        } else if (command == "stop") {
            const bool expired = runtime_ && runtime_->status().value("sessionExpired", false);
            stop();
            if (expired) {
                try {
                    storage_.clearRefresh();
                } catch (...) {
                }
                tokens_ = {};
            } else if (tokens_.refresh.empty()) {
                tokens_.refresh = storage_.loadRefresh();
            }
        } else if (command == "logout") {
            Tokens activeTokens = runtime_ ? runtime_->currentTokens() : tokens_;
            if (activeTokens.refresh.empty()) {
                try {
                    activeTokens.refresh = storage_.loadRefresh();
                } catch (...) {
                }
            }
            std::exception_ptr stopFailure;
            try {
                stop();
            } catch (...) {
                stopFailure = std::current_exception();
            }
            if (!activeTokens.access.empty() || !activeTokens.refresh.empty()) {
                RequestTimeout timeout(stop_, std::chrono::seconds(5));
                logoutSession(platform_, activeTokens, timeout.token());
            }
            storage_.clearRefresh();
            tokens_ = {};
            if (stopFailure) {
                std::rethrow_exception(stopFailure);
            }
            return { { "success", true }, { "settings", configuration_ }, { "state", statusLocked() } };
        } else {
            throw std::invalid_argument("未知的 Modbus 服务操作");
        }
        return { { "success", true }, { "state", statusLocked() } };
    }

  private:
    void notifyStatusChanged() {
        {
            std::lock_guard lock(statusGate_);
            ++statusRevision_;
        }
        statusChanged_.notify_all();
    }

    class RequestTimeout {
      public:
        RequestTimeout(std::stop_token parent, std::chrono::seconds timeout)
            : forward_(parent, [this] {
                  source_.request_stop();
              }),
              timer_([this, timeout](std::stop_token timerStop) {
                  std::mutex mutex;
                  std::unique_lock lock(mutex);
                  std::condition_variable_any wake;
                  wake.wait_for(lock, timerStop, timeout, [] {
                      return false;
                  });
                  if (!timerStop.stop_requested()) {
                      source_.request_stop();
                  }
              }) {}

        std::stop_token token() const { return source_.get_token(); }

      private:
        std::stop_source source_;
        std::stop_callback<std::function<void()>> forward_;
        std::jthread timer_;
    };

    static bool isSessionInvalid(const iotvpn::PlatformHttpError& error) {
        return error.httpStatus == 401 || error.httpStatus == 403 || error.isAuthFailure() ||
            error.code == 11002 || error.code == 11007 || error.code == 11008;
    }

    void scheduleStartupRetry() {
        startupRetry_ = std::jthread([this](std::stop_token retryStop) {
            std::stop_source combined;
            std::stop_callback forwardRetry(retryStop, [&combined] {
                combined.request_stop();
            });
            std::stop_callback forwardShutdown(stop_, [&combined] {
                combined.request_stop();
            });
            const auto wakeStop = combined.get_token();
            auto delay = initialRetryDelay_;
            while (!wakeStop.stop_requested()) {
                {
                    std::mutex waitMutex;
                    std::unique_lock waitLock(waitMutex);
                    std::condition_variable_any wake;
                    wake.wait_for(waitLock, wakeStop, delay, [] {
                        return false;
                    });
                }
                if (wakeStop.stop_requested()) {
                    return;
                }
                std::lock_guard lock(serviceGate_);
                if (runtime_ || tokens_.refresh.empty()) {
                    return;
                }
                try {
                    start(false);
                    notifyStatusChanged();
                    return;
                } catch (const std::invalid_argument& error) {
                    startupError_ = error.what();
                    notifyStatusChanged();
                    return;
                } catch (const std::exception& error) {
                    if (startupError_ != error.what()) {
                        startupError_ = error.what();
                        notifyStatusChanged();
                    }
                }
                delay = std::min(delay * 2, maxRetryDelay_);
            }
        });
    }

    void cancelStartupRetry() {
        if (startupRetry_.joinable()) {
            startupRetry_.request_stop();
            startupRetry_.join();
        }
    }

    void requireStopped() const {
        if (runtime_) {
            throw std::runtime_error("请先停止网关，再修改配置或登录");
        }
    }

    Json catalog(std::string_view device, std::stop_token requestStop) {
        if (tokens_.refresh.empty()) {
            tokens_.refresh = storage_.loadRefresh();
        }
        if (tokens_.refresh.empty()) {
            throw std::runtime_error("请先登录平台");
        }
        const auto query = [&] {
            return device.empty()
                ? platformDevices(platform_, tokens_.access, requestStop)
                : platformPoints(platform_, tokens_.access, device, requestStop);
        };
        if (!tokens_.access.empty()) {
            try {
                return query();
            } catch (const iotvpn::PlatformHttpError& error) {
                if (!error.isAccessTokenExpired()) {
                    throw;
                }
            }
        }
        try {
            auto renewed = renewSession(platform_, tokens_.refresh, requestStop);
            const auto refreshedToken = renewed.refresh;
            tokens_ = std::move(renewed);
            try {
                storage_.saveRefresh(refreshedToken);
            } catch (...) {
                // Keep rotated token in memory even if registry persistence transiently fails.
            }
            return query();
        } catch (const iotvpn::PlatformHttpError& error) {
            if (isSessionInvalid(error)) {
                try {
                    storage_.clearRefresh();
                } catch (...) {
                }
                tokens_ = {};
            }
            throw;
        }
    }

    void start(bool persist) {
        auto settings = parseSettings(configuration_);
        settings.platform = platform_;
        if (tokens_.refresh.empty()) {
            tokens_.refresh = storage_.loadRefresh();
        }
        auto pending = std::make_unique<ModbusRuntime>(
            std::move(settings),
            tokens_,
            storage_.saveRefresh,
            storage_.clearRefresh,
            sessionRenewalInterval_,
            [this] {
                notifyStatusChanged();
            }
        );
        if (persist) {
            storage_.saveConfiguration({ { "settings", configuration_ }, { "enabled", true } });
        }
        runtime_ = std::move(pending);
        startupError_.clear();
    }

    static bool hasConfiguredPoints(const Json& config) {
        if (!config.is_object() || !config.contains("slaves") || !config.at("slaves").is_array()) {
            return false;
        }
        return std::ranges::any_of(config.at("slaves"), [](const Json& slave) {
            return slave.is_object() && slave.contains("points") && slave.at("points").is_array() && !slave.at("points").empty();
        });
    }

    void stop() {
        const bool hadRuntime = static_cast<bool>(runtime_);
        if (runtime_) {
            runtime_.reset();
            tokens_ = {};
        }
        startupError_.clear();
        if (hadRuntime || hasConfiguredPoints(configuration_)) {
            storage_.saveConfiguration({ { "settings", configuration_ }, { "enabled", false } });
        }
    }

    Json statusLocked() const {
        auto value = runtime_ ? runtime_->status() : Json{ { "running", false }, { "ready", false }, { "platform", "网关已停止" } };
        value["error"] = startupError_;
        const bool sessionExpired = value.value("sessionExpired", false);
        value["loggedIn"] = !sessionExpired && (runtime_ || !tokens_.refresh.empty());
        if (value != lastStatus_) {
            lastStatus_ = value;
            ++lastStatusVersion_;
        }
        value["instance"] = statusInstance_;
        value["version"] = lastStatusVersion_;
        return value;
    }

    std::stop_token stop_;
    PlatformAddress platform_;
    ServiceStorage storage_;
    std::chrono::milliseconds initialRetryDelay_;
    std::chrono::milliseconds maxRetryDelay_;
    std::chrono::milliseconds sessionRenewalInterval_;
    mutable std::mutex serviceGate_;
    mutable std::mutex statusGate_;
    mutable std::condition_variable_any statusChanged_;
    std::uint64_t statusRevision_ = 0;
    const std::int64_t statusInstance_ = std::chrono::steady_clock::now().time_since_epoch().count();
    mutable Json lastStatus_;
    mutable std::uint64_t lastStatusVersion_ = 0;
    Json configuration_ = defaultSettings();
    Tokens tokens_;
    std::unique_ptr<ModbusRuntime> runtime_;
    std::string startupError_;
    std::jthread startupRetry_;
};

} // namespace modbus_server
