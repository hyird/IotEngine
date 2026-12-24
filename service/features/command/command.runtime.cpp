#include "service/features/command/command.runtime.h"

#include <array>

#include "service/features/command/dispatch/command_dispatcher.h"

namespace service::command {

void CommandDispatchRuntime::start(const infra::WorkerLaunch& launch) {
    tasks_.start(launch, [](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t index) {
        static constexpr auto roots = std::array{ &CommandDispatcher::settle, &CommandDispatcher::verify, &CommandDispatcher::expire, &CommandDispatcher::run };
        return roots[index](context, ready, stop);
    });
}

} // namespace service::command
