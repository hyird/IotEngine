#pragma once

#include <chrono>
#include <cstddef>
#include <deque>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>

#include <ruvia/operation_options.h>
#include <ruvia/task.h>
#include <ruvia/worker_ref.h>

#include "service/common/gb28181/gb28181.message.h"
#include "service/features/gb28181/gb28181.types.h"
#include "service/features/gb28181/sip/sip.protocol.h"
#include "service/infra/worker/wake.h"

namespace service::gb28181 {

namespace sip {
class SipServer;
}

struct Command final {
    Owner owner;
    message::gb28181::ControlRequest request;
    std::chrono::steady_clock::time_point deadline;
    ruvia::stop_token stop;
};

// Only the originating Worker touches the waiter's latch and result.
// A timeout detaches that waiter, not an already-started PG write.
class Controls final {
    using Result = message::gb28181::ControlResult;

    struct Reply {
        explicit Reply(const ruvia::worker_ref& worker) : ready(worker) {}

        infra::WakeLatch ready;
        Result result{};
        std::exception_ptr failure;
    };

  public:
    struct Item {
        Command payload;
        ruvia::worker_ref origin;
        std::weak_ptr<Reply> reply;

        void settle(Result result, std::exception_ptr failure = {}) {
            auto deliver = [receiver = std::move(reply), result = std::move(result), failure = std::move(failure)]() mutable {
                if (const auto target = receiver.lock()) {
                    target->result = std::move(result);
                    target->failure = std::move(failure);
                    target->ready.notify();
                }
            };
            if (origin.is_current()) {
                deliver();
            } else {
                (void)origin.defer_completion(std::move(deliver));
            }
        }
    };

    void open(ruvia::worker_ref worker) {
        const std::lock_guard lock(mutex_);
        worker_ = std::move(worker);
        wake_ = std::make_shared<infra::WakeLatch>(worker_);
    }

    void close() {
        std::deque<Item> cancelled;
        std::shared_ptr<infra::WakeLatch> wake;
        {
            const std::lock_guard lock(mutex_);
            worker_ = {};
            wake = std::move(wake_);
            cancelled.swap(pending_);
        }
        if (wake) {
            wake->close();
        }
        for (auto& item : cancelled) {
            item.settle({}, std::make_exception_ptr(std::runtime_error("GB28181 Worker is stopping")));
        }
    }

    [[nodiscard]] ruvia::task<Result> submit(Command& payload, ruvia::operation_options options) {
        const auto origin = ruvia::worker_ref::current();
        auto reply = std::make_shared<Reply>(origin);
        ruvia::worker_ref worker;
        std::weak_ptr<infra::WakeLatch> wake;
        {
            const std::lock_guard lock(mutex_);
            // One item can be in flight in addition to the waiting items.
            if (!worker_.accepting() || pending_.size() >= 1023) {
                throw std::runtime_error("GB28181 Worker unavailable or overloaded");
            }
            if (pending_.empty()) {
                worker = worker_;
                wake = wake_;
            }
            pending_.push_back({ std::move(payload), origin, reply });
        }
        if (worker.valid()) {
            auto notify = [wake] {
                if (const auto target = wake.lock()) {
                    target->notify();
                }
            };
            if (worker.is_current()) {
                notify();
            } else if (!worker.defer_completion(std::move(notify))) {
                throw std::runtime_error("GB28181 Worker detached");
            }
        }
        if (co_await reply->ready.wait(std::move(options)) != ruvia::wait_status::value) {
            throw std::runtime_error("GB28181 operation cancelled or timed out");
        }
        if (reply->failure) {
            std::rethrow_exception(reply->failure);
        }
        co_return std::move(reply->result);
    }

    [[nodiscard]] ruvia::task<std::optional<Item>> next(ruvia::stop_token stop) {
        const auto wake = wake_;
        while (!stop.stop_requested()) {
            {
                const std::lock_guard lock(mutex_);
                if (!pending_.empty()) {
                    auto item = std::move(pending_.front());
                    pending_.pop_front();
                    co_return std::move(item);
                }
            }
            if (co_await wake->wait({ .stop_token_ = stop }) != ruvia::wait_status::value) {
                break;
            }
        }
        co_return std::nullopt;
    }

  private:
    std::mutex mutex_;
    ruvia::worker_ref worker_;
    std::shared_ptr<infra::WakeLatch> wake_;
    std::deque<Item> pending_;
};

// The SIP socket owns its registration. Only a fresh authenticated REGISTER
// may replace it. Lookup, admission and execution all use the same generation.
class Directory final {
  public:
    explicit Directory(bool enabled) : enabled_(enabled) {}

    [[nodiscard]] bool enabled() const noexcept { return enabled_; }

    [[nodiscard]] media::MediaStatus mediaStatus() const;
    void attach(std::size_t index, ruvia::worker_ref worker, std::shared_ptr<Controls> controls, std::weak_ptr<sip::SipServer> server, media::MediaStatus status);
    void detach(std::size_t index);

    void registerDevice(const std::string& id, Owner owner);
    void disconnect(const std::string& id, Owner owner);
    [[nodiscard]] bool owns(const std::string& id, Owner owner) const;
    [[nodiscard]] bool current(const ProjectionEvent& event) const;
    [[nodiscard]] bool committed(const ProjectionEvent& event);

    [[nodiscard]] bool preview(Owner owner, const std::string& device, const std::string& session, const std::string& stream);
    void closeSession(Owner owner, const std::string& session);
    void closeStream(Owner owner, const std::string& stream);
    [[nodiscard]] std::optional<Owner> streamChange(std::size_t index, const media::StreamStatus& stream);
    [[nodiscard]] std::string sessionDevice(const std::string& session) const;
    [[nodiscard]] std::string streamDevice(const std::string& stream) const;

    struct Route {
        Owner owner;
        std::shared_ptr<Controls> controls;
    };

    [[nodiscard]] std::optional<Route> route(const message::gb28181::ControlRequest& request) const;
    [[nodiscard]] bool executable(const Command& command) const;

    std::shared_ptr<sip::DigestReplay> replay = std::make_shared<sip::DigestReplay>();

  private:
    struct Endpoint {
        ruvia::worker_ref worker;
        std::shared_ptr<Controls> controls;
        std::weak_ptr<sip::SipServer> server;
    };

    struct Registration {
        Owner owner;
        bool online{ true };
        bool ready{};
    };

    struct Binding {
        Owner owner;
        std::string device;
    };

    struct Stream {
        Binding binding;
        std::unordered_map<std::string, bool> schemas;
        bool open{ true };
    };

    [[nodiscard]] bool live(const Binding& binding) const;
    [[nodiscard]] std::optional<Owner> lookup(const message::gb28181::ControlRequest& request) const;

    const bool enabled_;
    mutable std::mutex mutex_;
    media::MediaStatus media_;
    std::unordered_map<std::size_t, Endpoint> collectors_;
    std::unordered_map<std::string, Registration> devices_;
    std::unordered_map<std::string, Binding> sessions_;
    std::unordered_map<std::string, Stream> streams_;
};

} // namespace service::gb28181
