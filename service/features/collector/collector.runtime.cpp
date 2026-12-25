#include "service/features/collector/collector.runtime.h"

#include <chrono>
#include <exception>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/asio_bridge.h>

#include "service/infra/logging/log.h"

namespace service::collector {
namespace {

constexpr std::size_t kDispatchWindow = 16;

} // namespace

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
    sessions_.initialize(snapshots_.subscribe(identity_.index, worker_, wake_, [this](const auto& next) {
        applySnapshot(next);
    }));
}

void CollectorWorker::applySnapshot(const std::shared_ptr<const RuntimeSnapshot>& next) {
    const auto plan = sessions_.reconcile(next);
    for (const auto& id : plan.affectedLinks) {
        if (!next->findLink(id)) {
            directory_.eraseLink(identity_.index, id);
        }
    }
}

ruvia::task<void> CollectorWorker::dispatch(message::ProtocolTask task, bool high) {
    try {
        co_await sessions_.dispatch(std::move(task), high);
    } catch (const std::exception& error) {
        LOG_ERROR << "[Collector] command_dispatch_failed: " << error.what();
        dispatchFailure_ = std::current_exception();
    } catch (...) {
        LOG_ERROR << "[Collector] command_dispatch_failed: unknown error";
        dispatchFailure_ = std::current_exception();
    }
    if (active_[high]-- == kDispatchWindow || dispatchFailure_) {
        wake_->notify();
    }
}

ruvia::task<void> CollectorWorker::run(ruvia::stop_token stop) {
    while (!stop.stop_requested()) {
        if (dispatchFailure_) {
            std::rethrow_exception(dispatchFailure_);
        }
        const auto next = snapshots_.current();
        if (next != sessions_.snapshot()) {
            applySnapshot(next);
        }
        bool handled = false;
        // 每个优先级独立限流。连接内仍在原 ingress 串行；只要有名额就继续取，
        // 不等待同批慢连接。任务占用的字节直到命令回执结算才由 inbox 释放。
        for (const bool high : { true, false }) {
            const auto free = kDispatchWindow - active_[high];
            if (!free) {
                continue;
            }
            auto tasks = commands_.take(identity_.index, high, free);
            for (auto& task : tasks) {
                handled = true;
                ++active_[high];
                dispatches_.spawn(dispatch(std::move(task), high));
            }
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
    // 命令可能仍排在等待遥测接管的 ingress 之后，先撤销 commitWaits 再排空。
    co_await dispatches_.join();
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
