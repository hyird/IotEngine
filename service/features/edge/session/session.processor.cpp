#include "service/features/edge/session/session.processor.h"

#include <exception>
#include <stdexcept>
#include <utility>

#include "service/infra/logging/log.h"

namespace service::edge {

void SessionDispatcher::activate(std::size_t index) {
    if (running_) {
        throw std::runtime_error("edge dispatcher is already running");
    }
    workerIndex_ = index;
    failed_ = false;
    running_ = true;
}

void SessionDispatcher::clear() noexcept {
    running_ = false;
    sessions_.clear();
}

std::size_t SessionDispatcher::workerIndex() const {
    if (!workerIndex_) {
        throw std::runtime_error("edge dispatcher is not ready");
    }
    return *workerIndex_;
}

void SessionDispatcher::registerSession(std::string nodeId, std::uint64_t epoch, SessionWake wake, SessionFailure failure) {
    if (!running_ || failed_ || !wake) {
        throw std::runtime_error("edge dispatcher is not ready");
    }
    sessions_.insert_or_assign(std::move(nodeId), SessionTarget{ epoch, std::move(wake), std::move(failure) });
}

void SessionDispatcher::unregisterSession(std::string_view nodeId, std::uint64_t epoch) noexcept {
    const auto current = sessions_.find(nodeId);
    if (current != sessions_.end() && current->second.epoch == epoch) {
        sessions_.erase(current);
    }
}

bool SessionDispatcher::failed() const noexcept {
    return failed_;
}

void SessionDispatcher::failSessions(std::string_view reason) noexcept {
    failed_ = true;
    // Socket abort can synchronously unregister the session or its peers.
    while (!sessions_.empty()) {
        auto session = sessions_.extract(sessions_.begin());
        auto& target = session.mapped();
        try {
            if (target.failure) {
                target.failure(reason);
            }
        } catch (const std::exception& error) {
            LOG_WARN << "edge session failure notification failed: " << error.what();
        } catch (...) {
            LOG_WARN << "edge session failure notification failed: unknown error";
        }
    }
}

bool SessionDispatcher::deliver(std::string_view nodeId) {
    const auto current = sessions_.find(nodeId);
    if (current == sessions_.end()) {
        return true;
    }
    try {
        current->second.wake();
        return true;
    } catch (const std::exception& error) {
        LOG_WARN << "edge dispatch worker " << workerIndex() << " wake failed: " << error.what();
    } catch (...) {
        LOG_WARN << "edge dispatch worker " << workerIndex() << " wake failed: unknown error";
    }
    return false;
}

} // namespace service::edge
