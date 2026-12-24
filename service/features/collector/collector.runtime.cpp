#include "service/features/collector/collector.runtime.h"

#include <chrono>
#include <exception>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/asio_bridge.h>
#include <ruvia/task_group.h>

#include "service/infra/logging/log.h"

namespace service::collector {

CollectorWorker::CollectorWorker(ruvia::event_loop_ref loop, common::UuidV7State& uuidState, ruvia::redis_executor redis, const common::WorkerIdentity& identity, Directory& directory, Commands& commands, SnapshotStore& snapshots, telemetry::Buffer& buffer)
    : identity_(identity), directory_(directory), commands_(commands), snapshots_(snapshots), worker_(loop.worker()), wake_(std::make_shared<infra::WakeLatch>(worker_)), scheduler_(loop),
      tcp_(uuidState, ruvia::asio_context(loop), scheduler_.borrowTcpDeadlines(), identity_.index, directory.targets, [this](ProtocolConnectionInfo info) {
          sessions_.connected(std::move(info));
      },
           [this](IngressPacket packet) {
               sessions_.received(std::move(packet));
           },
           [this](std::string id, std::string reason) {
               sessions_.disconnected(std::move(id), std::move(reason));
           },
           [this](const std::string& id) {
               if (auto state = tcp_.linkState(id)) {
                   directory_.update(std::move(*state));
               }
           }),
      sessions_(redis.with_options({ .timeout_ = std::chrono::seconds(30) }), buffer, uuidState, identity_, directory_, commands_, snapshots_, worker_, scheduler_, tcp_) {}

void CollectorWorker::initialize() {
    directory_.registerWorker(identity_.index, worker_, [this](std::string_view id) {
        tcp_.close(id, "device_re_registered");
    });
    commands_.bind(identity_.index, worker_, wake_);
    sessions_.initialize(snapshots_.subscribe(identity_.index, worker_, wake_));
}

ruvia::task<void> CollectorWorker::run(ruvia::stop_token stop) {
    while (!stop.stop_requested()) {
        const auto next = snapshots_.current();
        if (next != sessions_.snapshot()) {
            const auto plan = sessions_.reconcile(next);
            for (const auto& id : plan.affectedLinks) {
                if (!next->findLink(id)) {
                    directory_.eraseLink(identity_.index, id);
                }
            }
            co_await sessions_.refresh(plan);
        }
        bool handled = false;
        for (const bool high : { true, false }) {
            auto tasks = commands_.take(identity_.index, high, 16);
            if (tasks.empty()) {
                continue;
            }
            handled = true;
            ruvia::task_group batch(worker_);
            for (auto& task : tasks) {
                batch.spawn(sessions_.dispatch(std::move(task), high));
            }
            co_await batch.join();
        }
        if (!handled && co_await wake_->wait({ .stop_token_ = stop }) != ruvia::wait_status::value) {
            break;
        }
    }
}

ruvia::task<void> CollectorWorker::shutdown() {
    snapshots_.unsubscribe(identity_.index);
    commands_.unbind(identity_.index);
    directory_.unregisterWorker(identity_.index);
    wake_->close();
    tcp_.stop();
    sessions_.stop();
    try {
        co_await sessions_.join();
    } catch (const std::exception& error) {
        LOG_ERROR << "[Collector] shutdown_sessions_failed: " << error.what();
    } catch (...) {
        LOG_ERROR << "[Collector] shutdown_sessions_failed: unknown error";
    }
    scheduler_.stop();
}

} // namespace service::collector
