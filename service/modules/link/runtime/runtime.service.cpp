#include "service/modules/link/runtime/runtime.service.h"

#include <cstdint>
#include <utility>

#include "service/common/types/timestamp.h"

namespace service::link {

RuntimeDto LinkRuntimeService::describe(const common::CollectorLink& runtime, std::optional<std::string_view> targetId) {
    RuntimeDto result{};
    const auto* status = &runtime.status;
    if (targetId) {
        const auto target = runtime.targets.find(*targetId);
        if (target == runtime.targets.end()) {
            result.set<"state">("stopped").set<"reason">("").set<"error">("");
            return result;
        }
        status = &target->second;
    } else {
        ruvia::model_boxed_array<ruvia::model_string> clients{};
        clients.reserve(runtime.clients.size());
        for (const auto& endpoint : runtime.clients) {
            clients.emplace_back(endpoint);
        }
        result.set<"clientCount">(static_cast<std::int64_t>(clients.size()));
        result.set<"clients">(std::move(clients));
    }
    result.set<"state">(status->state).set<"reason">(status->reason).set<"error">(status->error);
    if (status->lastActivityAtMs > 0) {
        result.set<"lastActivityAt">(service::common::utcTimestampFromMilliseconds(status->lastActivityAtMs));
    }
    return result;
}

} // namespace service::link
