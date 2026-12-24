#include <chrono>
#include <future>
#include <iostream>
#include <stdexcept>
#include <string_view>

#include <ruvia/event_loop_ref.h>
#include <ruvia/task.h>
#include <ruvia/worker_pool.h>

#include "service/common/messaging/redis_scope.h"
#include "service/features/collector/connection/route_registry.h"
#include "service/features/collector/state/state.processor.h"

namespace {
inline const service::message::RedisChannelScope kChannels{ 0 };

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

void verifyRouteHandoff() {
    using namespace service::collector;
    Directory directory(2);
    const auto port = directory.port();
    std::promise<bool> closed;
    auto completion = closed.get_future();
    const service::common::WorkerIdentity first{ "process", 0, 2, kChannels };
    const service::common::WorkerIdentity second{ "process", 1, 2, kChannels };
    ConnectionRegistry oldSockets;
    ConnectionRegistry newSockets;
    RouteRegistry oldRoutes(directory, first, oldSockets);
    RouteRegistry newRoutes(directory, second, newSockets);
    const ProtocolConnectionInfo oldInfo{ .connectionId = "old", .linkId = "link", .sessionEpoch = 12 };
    const ProtocolConnectionInfo newInfo{ .connectionId = "new", .linkId = "link", .sessionEpoch = 1 };
    const ProtocolAction oldAction{ .kind = ProtocolActionKind::BindDevice, .connectionId = oldInfo.connectionId, .deviceId = "device", .deviceCode = "D" };
    const ProtocolAction newAction{ .kind = ProtocolActionKind::BindDevice, .connectionId = newInfo.connectionId, .deviceId = "device", .deviceCode = "D" };

    ruvia::worker_pool pool({ .loop_count_ = 2 });
    pool.start();
    const auto owner = pool.loop(0);
    const auto peer = pool.loop(1);
    auto bindFirst = [&]() -> ruvia::task<void> {
        directory.registerWorker(0, owner.worker(), [&, worker = owner.worker()](std::string_view id) {
            const bool rightSocket = id == oldInfo.connectionId && worker.is_current();
            // 旧 Worker 的关闭通知尚未执行，socket 和本地协议代次仍在；共享目录已撤销整条连接。
            const bool rejected = rightSocket && oldSockets.live(id, oldInfo.sessionEpoch) &&
                !oldRoutes.current("device", id, oldInfo.sessionEpoch) &&
                !oldRoutes.current("sibling", id, oldInfo.sessionEpoch) &&
                !oldRoutes.bind(oldAction, oldInfo.sessionEpoch);
            if (rightSocket) {
                (void)oldSockets.closed(id);
                oldRoutes.offline(id, oldInfo.sessionEpoch);
                oldRoutes.disconnect(id, oldInfo.sessionEpoch);
            }
            closed.set_value(rejected);
        });
        oldSockets.opened(oldInfo);
        require(oldSockets.activate(oldInfo) && oldRoutes.bind(oldAction, oldInfo.sessionEpoch), "first route rejected");
        auto sibling = oldAction;
        sibling.deviceId = "sibling";
        require(oldRoutes.bind(sibling, oldInfo.sessionEpoch) && oldRoutes.current("sibling", oldInfo.connectionId, oldInfo.sessionEpoch), "sibling was not routable on the shared socket");
        co_return;
    };
    auto replace = [&]() -> ruvia::task<void> {
        directory.registerWorker(1, peer.worker(), [](std::string_view) {
            throw std::runtime_error("new connection was closed");
        });
        newSockets.opened(newInfo);
        require(newSockets.activate(newInfo) && newRoutes.bind(newAction, newInfo.sessionEpoch), "replacement rejected");
        require(newRoutes.current("device", newInfo.connectionId, newInfo.sessionEpoch), "new owner could not admit a send");
        co_return;
    };
    auto retireFirst = [&]() -> ruvia::task<void> {
        directory.unregisterWorker(0);
        co_return;
    };
    auto retireSecond = [&]() -> ruvia::task<void> {
        directory.unregisterWorker(1);
        co_return;
    };
    owner.submit(bindFirst()).take_value().take_value();
    const auto initial = port.route("device");
    require(initial && initial->connectionId == "old", "first route invisible");
    peer.submit(replace()).take_value().take_value();
    require(completion.wait_for(std::chrono::seconds(2)) == std::future_status::ready && completion.get(), "replacement did not retire the old socket on its Worker");
    owner.submit(retireFirst()).take_value().take_value();
    const auto route = port.route("device");
    require(route && route->connectionId == "new" && route->sessionEpoch == 1 && route->workerIndex == 1, "late disconnect or shutdown erased the replacement");
    peer.submit(retireSecond()).take_value().take_value();
    require(!port.connected("device") && !port.route("device"), "stopped Worker remained routable");
    pool.request_stop();
    pool.join();
}

} // namespace

int main() {
    try {
        verifyRouteHandoff();
        std::cout << "collector route handoff passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "collector route integration failed: " << error.what() << '\n';
        return 1;
    }
}
