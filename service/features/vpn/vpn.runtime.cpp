#include "service/features/vpn/vpn.runtime.h"

#include "service/common/live/live.port.h"

namespace service::vpn {

void VpnHubRuntime::start(ruvia::web_worker_ref worker) {
    if (stopped_) {
        return;
    }
    stop_.emplace();
    service::utils::startWorkerTask(worker, stop_->token(), stopped_, [this](ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
        return run(context, ready, stop);
    });
}

void VpnHubRuntime::stop() noexcept {
    if (stop_) {
        stop_->request_stop();
        service::utils::joinWorkerTask(stopped_);
        stop_.reset();
    }
}

ruvia::task<void> VpnHubRuntime::watch(ruvia::web_worker_context& context, service::utils::WorkerReady& startup, ruvia::stop_token stop) {
    const auto& hub = context.worker_state<std::shared_ptr<service::common::LivePort>>();
    if (!hub) {
        throw std::runtime_error("VPN deadline scheduler requires the Worker live port");
    }
    const auto scheduleChannel = processor_.scheduleChannel();
    const auto& channels = context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels;
    const auto authChannel = service::message::live::channel(channels, service::message::live::topic::kAuth);
    const auto releaseChannel = service::message::live::channel(channels, service::message::vpn::kHubReleaseTopic);
    service::utils::WorkerWake wake(context.worker());
    bool authPending = startup.signalled(); // Rebuild once after a failed watch.
    const auto watcher = hub->watch(
        std::vector<std::string>{ scheduleChannel, authChannel, releaseChannel },
        [&scheduleChannel, &authPending, &wake](std::string_view channel, std::string_view) {
            if (channel != scheduleChannel) {
                authPending = true;
            }
            wake.notify();
        },
        [&startup, &authPending, &wake](bool ready) {
            if (ready && startup.signalled()) {
                authPending = true;
            }
            wake.notify();
        }
    );
    while (!watcher->confirmed() && !stop.stop_requested()) {
        const auto status = co_await wake.wait({ .timeout_ = std::chrono::seconds(10), .stop_token_ = stop });
        if (status == ruvia::wait_status::timed_out) {
            throw std::runtime_error("VPN schedule subscription timed out");
        }
        if (status != ruvia::wait_status::value) {
            co_return;
        }
    }
    if (stop.stop_requested()) {
        co_return;
    }
    if (!startup.signalled()) {
        // The first subscribed Worker persists startup work once. Later
        // registrations cannot turn a completed snapshot into another run.
        co_await processor_.initialize(context);
        startup.set_value();
    }
    while (!stop.stop_requested()) {
        if (std::exchange(authPending, false)) {
            // Coalesce only events covered by the same not-yet-claimed snapshot.
            co_await processor_.scheduleImmediate(context);
        }
        co_await processor_.executeDue(context, stop);
        if (authPending) {
            continue;
        }
        const auto deadline = co_await processor_.nextDeadline(context);
        const auto wakeStatus = deadline ? co_await wake.wait({ .timeout_ = *deadline, .stop_token_ = stop })
                                         : co_await wake.wait({ .stop_token_ = stop });
        if (wakeStatus != ruvia::wait_status::value &&
            wakeStatus != ruvia::wait_status::timed_out) {
            break;
        }
    }
}

ruvia::task<void> VpnHubRuntime::run(ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
    while (!stop.stop_requested()) {
        bool failed = false;
        try {
            co_await watch(context, ready, stop);
        } catch (const std::exception& error) {
            if (!ready.signalled()) {
                throw;
            }
            if (!stop.stop_requested()) {
                LOG_WARN << "VPN deadline scheduler failed: " << error.what();
                failed = true;
            }
        }
        if (failed) {
            // Connection/operation recovery only; business retry deadlines
            // stay durable and are claimed rather than rescanned here.
            (void)co_await ruvia::sleep_for(context.worker(), std::chrono::seconds(5), stop);
        }
    }
}

} // namespace service::vpn
