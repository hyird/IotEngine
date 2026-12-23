#include "service/features/edge/session/session.processor.h"

#include <exception>
#include <stdexcept>
#include <utility>

#include "service/infra/logging/log.h"

namespace service::edge {

void SessionDispatcher::activate() {
    if (running_) {
        throw std::runtime_error("edge dispatcher is already running");
    }
    running_ = true;
}

void SessionDispatcher::clear() noexcept {
    running_ = false;
    sessions_.clear();
}

void SessionDispatcher::registerSession(const std::string& nodeId, std::uint64_t epoch, SessionCallbacks callbacks) {
    if (!running_) {
        throw std::runtime_error("edge dispatcher is not ready");
    }
    Target target{ epoch, std::move(callbacks) };
    if (const auto [current, inserted] = sessions_.try_emplace(nodeId, std::move(target)); !inserted) {
        // 先登记新会话再通知旧会话，旧会话注销时按 epoch 识别，不影响新会话。
        std::swap(current->second, target);
        target.callbacks.replaced();
    }
}

void SessionDispatcher::unregisterSession(std::string_view nodeId, std::uint64_t epoch) noexcept {
    const auto current = sessions_.find(nodeId);
    if (current != sessions_.end() && current->second.epoch == epoch) {
        sessions_.erase(current);
    }
}

bool SessionDispatcher::deliver(std::string_view nodeId) {
    const auto current = sessions_.find(nodeId);
    if (current == sessions_.end()) {
        return true;
    }
    try {
        current->second.callbacks.wake();
        return true;
    } catch (const std::exception& error) {
        LOG_WARN << "edge session wake failed: node=" << nodeId << " error=" << error.what();
    }
    return false;
}

void SessionDispatcher::notifyChanged(std::span<const std::string_view> ids) const {
    for (const auto& [nodeId, target] : sessions_) {
        target.callbacks.changed(ids);
    }
}

} // namespace service::edge
