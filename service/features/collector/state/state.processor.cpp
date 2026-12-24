#include "service/features/collector/state/state.processor.h"

#include <algorithm>
#include <map>
#include <mutex>
#include <set>
#include <shared_mutex>
#include <stdexcept>
#include <vector>

#include "service/common/live/live.message.h"

namespace service::collector {
namespace {
namespace topic = message::live::topic;

int rank(std::string_view state) {
    if (state == "connected") {
        return 6;
    }
    if (state == "listening") {
        return 5;
    }
    if (state == "reconnecting") {
        return 4;
    }
    if (state == "connecting") {
        return 3;
    }
    if (state == "error") {
        return 2;
    }
    if (state == "idle") {
        return 1;
    }
    return 0;
}

struct Snapshot {
    std::shared_ptr<const LinkState> state;
    std::uint64_t revision{};
};

common::CollectorLink aggregate(std::vector<Snapshot> workers) {
    common::CollectorLink result;
    for (const auto& snapshot : workers) {
        const auto& endpoints = snapshot.state->remoteEndpoints;
        result.clients.insert(result.clients.end(), endpoints.begin(), endpoints.end());
    }
    // 客户端列表按 Worker 排列；状态同级时取最后一次变更的完整原因与错误。
    std::ranges::sort(workers, std::less<>{}, &Snapshot::revision);
    std::int64_t latest{};
    for (const auto& snapshot : workers) {
        const auto& link = *snapshot.state;
        latest = std::max(latest, link.lastActivityAtMs);
        if (rank(link.state) >= rank(result.status.state)) {
            result.status = { link.state, link.reason, link.error };
        }
        for (const auto& target : link.targets) {
            auto& status = result.targets[target.id];
            if (rank(target.state) >= rank(status.state)) {
                status = { target.state, target.reason, target.error, target.lastActivityAtMs };
            }
        }
    }
    result.status.lastActivityAtMs = latest;
    return result;
}
} // namespace

struct Directory::State {
    struct Worker {
        ruvia::worker_ref handle;
        std::shared_ptr<Close> close;
        std::set<std::string, std::less<>> closing;
        std::map<std::string, Snapshot, std::less<>> links;
    };

    explicit State(std::size_t count) : workers(count) {}

    const common::CollectorRoute* lookup(std::string_view id) const {
        const auto it = routes.find(id);
        if (it == routes.end() || workers[it->second.workerIndex].closing.contains(it->second.connectionId)) {
            return nullptr;
        }
        return &it->second;
    }

    std::shared_mutex mutex;
    std::vector<Worker> workers;
    std::map<std::string, common::CollectorRoute, std::less<>> routes;
    std::uint64_t revision{};
};

Directory::Directory(std::size_t count) : targets(count), state_(std::make_shared<State>(count)) {}

common::CollectorPort Directory::port() const {
    return {
        .route = [state = state_](std::string_view id) -> std::optional<common::CollectorRoute> {
            std::shared_lock lock(state->mutex);
            if (const auto* route = state->lookup(id)) {
                return *route;
            }
            return std::nullopt;
        },
        .connected = [state = state_](std::string_view id) {
            std::shared_lock lock(state->mutex);
            return state->lookup(id) != nullptr;
        },
        .link = [state = state_](std::string_view id) {
            std::vector<Snapshot> snapshots;
            {
                std::shared_lock lock(state->mutex);
                for (const auto& worker : state->workers) {
                    if (const auto it = worker.links.find(id); it != worker.links.end()) {
                        snapshots.push_back(it->second);
                    }
                }
            }
            return aggregate(std::move(snapshots));
        }
    };
}

void Directory::registerWorker(std::size_t index, ruvia::worker_ref worker, Close close) {
    auto handler = std::make_shared<Close>(std::move(close));
    std::unique_lock lock(state_->mutex);
    auto& slot = state_->workers.at(index);
    if (slot.close) {
        throw std::logic_error("Worker already registered in collector directory");
    }
    slot.handle = std::move(worker);
    slot.close = std::move(handler);
}

void Directory::unregisterWorker(std::size_t index) {
    State::Worker retired;
    std::vector<std::string> devices;
    {
        std::unique_lock lock(state_->mutex);
        retired = std::exchange(state_->workers.at(index), {});
        std::erase_if(state_->routes, [&](const auto& item) {
            if (item.second.workerIndex != index) {
                return false;
            }
            if (notify_ && devices.size() <= message::live::kMaximumIds) {
                devices.push_back(item.first);
            }
            return true;
        });
    }
    retired.close.reset();
    if (notify_ && !devices.empty()) {
        notify_(topic::kDeviceState, message::live::joinIds(devices));
    }
    if (notify_ && !retired.links.empty()) {
        std::vector<std::string> links;
        if (retired.links.size() <= message::live::kMaximumIds) {
            links.reserve(retired.links.size());
            for (const auto& [id, snapshot] : retired.links) {
                links.push_back(id);
            }
        }
        notify_(topic::kLink, message::live::joinIds(links));
    }
}

bool Directory::owns(std::string_view deviceId, std::size_t index, std::string_view connectionId, std::uint64_t epoch) const {
    std::shared_lock lock(state_->mutex);
    const auto* route = state_->lookup(deviceId);
    return route && route->workerIndex == index && route->connectionId == connectionId && route->sessionEpoch == epoch;
}

bool Directory::bind(const std::string& deviceId, std::size_t index, const std::string& connectionId, std::uint64_t epoch) {
    std::weak_ptr<Close> close;
    ruvia::worker_ref owner;
    std::string replaced;
    bool local = false;
    {
        std::unique_lock lock(state_->mutex);
        const auto& slot = state_->workers.at(index);
        if (!slot.close || slot.closing.contains(connectionId)) {
            return false;
        }
        auto [it, inserted] = state_->routes.try_emplace(deviceId, index, connectionId, epoch);
        if (!inserted) {
            auto& current = it->second;
            local = current.workerIndex == index;
            if (local && current.connectionId == connectionId) {
                if (current.sessionEpoch > epoch) {
                    return false;
                }
                current.sessionEpoch = epoch;
                return true;
            }
            auto& previous = state_->workers[current.workerIndex];
            // 同一 socket 可能绑定多个设备。只排一次关闭，且在所属 Worker 执行前禁止旧连接抢回路由。
            if (previous.closing.insert(current.connectionId).second) {
                close = previous.close;
                owner = previous.handle;
                replaced = std::move(current.connectionId);
            }
            current = { index, connectionId, epoch };
        }
    }
    if (!replaced.empty()) {
        auto finish = [close, id = std::move(replaced)] {
            if (const auto handler = close.lock()) {
                (*handler)(id);
            }
        };
        if (local) {
            finish();
        } else {
            // 已接入连接的清理走完成通道；Worker 注销后弱引用失效。
            (void)owner.defer_completion(std::move(finish));
        }
    }
    if (notify_) {
        notify_(topic::kDeviceState, deviceId);
    }
    return true;
}

void Directory::offline(std::string_view deviceId, std::size_t index, std::string_view connectionId, std::uint64_t epoch) {
    {
        std::unique_lock lock(state_->mutex);
        const auto it = state_->routes.find(deviceId);
        if (it == state_->routes.end() || it->second.workerIndex != index || it->second.connectionId != connectionId || it->second.sessionEpoch != epoch) {
            return;
        }
        state_->routes.erase(it);
    }
    if (notify_) {
        notify_(topic::kDeviceState, deviceId);
    }
}

void Directory::closed(std::size_t index, std::string_view connectionId) {
    std::unique_lock lock(state_->mutex);
    auto& closing = state_->workers.at(index).closing;
    if (const auto it = closing.find(connectionId); it != closing.end()) {
        closing.erase(it);
    }
}

void Directory::update(LinkState state) {
    // 每个槽位仅由所属 Worker 写入；比较和销毁大型目标列表均在锁外进行。
    std::shared_ptr<const LinkState> previous;
    auto& worker = state_->workers.at(state.workerIndex);
    {
        std::shared_lock lock(state_->mutex);
        if (!worker.close) {
            return;
        }
        const auto it = worker.links.find(state.linkId);
        if (it != worker.links.end()) {
            previous = it->second.state;
        }
    }
    if (previous && *previous == state) {
        return;
    }
    auto next = std::make_shared<const LinkState>(std::move(state));
    {
        std::unique_lock lock(state_->mutex);
        worker.links[next->linkId] = { next, ++state_->revision };
    }
    if (notify_) {
        notify_(topic::kLink, next->linkId);
    }
}

void Directory::eraseLink(std::size_t index, std::string_view linkId) {
    Snapshot removed;
    {
        std::unique_lock lock(state_->mutex);
        auto& links = state_->workers.at(index).links;
        const auto it = links.find(linkId);
        if (it == links.end()) {
            return;
        }
        removed = std::move(it->second);
        links.erase(it);
    }
    if (notify_) {
        notify_(topic::kLink, removed.state->linkId);
    }
}

} // namespace service::collector
