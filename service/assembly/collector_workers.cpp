#include <exception>
#include <future>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <ruvia/event_loop_ref.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>

#include "service/assembly/workers.h"
#include "service/common/live/live.message.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/messaging/stream.h"
#include "service/common/worker/identity.h"
#include "service/features/collector/collector.runtime.h"
#include "service/features/gb28181/gb28181.runtime.h"
#include "service/features/live/hub/hub.processor.h"
#include "service/features/live/live.runtime.h"
#include "service/infra/worker/completion.h"
#include "service/infra/worker/wake.h"

namespace service::assembly {
namespace {

struct CollectorOwner {
    std::unique_ptr<service::collector::CollectorWorker> collector;
    std::unique_ptr<service::gb28181::CollectorRuntime> gb28181;
    std::shared_ptr<service::live::LiveHub> pubSubHub;
    std::unique_ptr<ruvia::task_group> pubSubScope;
};

ruvia::task<void> shutdown(CollectorOwner& owner) {
    if (owner.gb28181) {
        try {
            co_await owner.gb28181->shutdown();
        } catch (...) {
            service::collector::logShutdownFailure("gb28181");
        }
    }
    if (owner.collector) {
        try {
            co_await owner.collector->shutdown();
        } catch (...) {
            service::collector::logShutdownFailure("business");
        }
    }
    owner.gb28181.reset();
    if (owner.pubSubScope) {
        owner.pubSubScope->request_stop();
        try {
            co_await owner.pubSubScope->join();
        } catch (...) {
            service::collector::logShutdownFailure("pubsub_mux");
        }
        owner.pubSubScope.reset();
    }
    owner.pubSubHub.reset();
    if (owner.collector) {
        try {
            co_await owner.collector->shutdownRedis();
        } catch (...) {
            service::collector::logShutdownFailure("redis");
        }
    }
    owner.collector.reset();
}

ruvia::task<void> runCollector(
    ruvia::event_loop_ref loop,
    ruvia::redis_config redisConfig,
    service::gb28181::Config gbConfig,
    service::common::WorkerIdentity identity,
    std::shared_ptr<const service::telemetry::Router> router,
    std::promise<void> ready,
    ruvia::stop_token stopped
) {
    CollectorOwner owner;
    std::unique_ptr<ruvia::redis_client> redis;
    bool initialized = false;
    std::exception_ptr failure;
    try {
        redis = std::make_unique<ruvia::redis_client>(loop, redisConfig);
        co_await redis->connect();
        owner.pubSubHub = std::make_shared<service::live::LiveHub>();
        std::vector<std::string> collectorChannels{
            service::message::live::channel(identity.channels, service::message::live::topic::kRuntimeConfig),
            service::message::consumer::inputChannel(identity.channels, service::message::controlStream(identity.index, identity.instanceId)),
            service::message::consumer::inputChannel(identity.channels, service::message::commandStream(identity.index, true, identity.instanceId)),
            service::message::consumer::inputChannel(identity.channels, service::message::commandStream(identity.index, false, identity.instanceId)),
        };
        owner.pubSubHub->configureChannels({}, collectorChannels);
        owner.pubSubScope = std::make_unique<ruvia::task_group>(loop.worker());
        auto [pubSubReadySender, pubSubReady] = service::infra::makeWorkerCompletion<void>(loop.worker());
        auto readySender = std::make_shared<std::optional<service::infra::WorkerCompletionSender<void>>>(std::move(pubSubReadySender));
        owner.pubSubScope->spawn(service::live::runPubSubMux(redis->executor(), loop.worker(), owner.pubSubHub, std::move(collectorChannels), std::nullopt, [readySender] {
            if (*readySender) {
                (void)(*readySender)->complete();
                readySender->reset();
            }
        },
                                                             owner.pubSubScope->token()));
        const auto readyWait = co_await pubSubReady.wait({ .stop_token_ = stopped });
        if (!readyWait.has_value()) {
            throw std::runtime_error("Collector Pub/Sub multiplexer startup interrupted");
        }
        owner.collector = std::make_unique<service::collector::CollectorWorker>(
            loop,
            std::move(redis),
            identity,
            owner.pubSubHub,
            std::move(router)
        );
        if (gbConfig.enabled) {
            owner.gb28181 = std::make_unique<service::gb28181::CollectorRuntime>(
                loop,
                owner.collector->redisExecutor(),
                std::move(gbConfig),
                identity,
                owner.pubSubHub
            );
            co_await owner.gb28181->initialize();
        }
        co_await owner.collector->initialize();
        ready.set_value();
        initialized = true;
        service::infra::WakeLatch idle(loop.worker());
        (void)co_await idle.wait({ .stop_token_ = stopped });
    } catch (...) {
        if (initialized) {
            failure = std::current_exception();
        } else {
            ready.set_exception(std::current_exception());
        }
    }
    co_await shutdown(owner);
    if (redis) {
        try {
            co_await redis->shutdown();
        } catch (...) {
            service::collector::logShutdownFailure("startup_redis");
        }
    }
    if (failure) {
        std::rethrow_exception(failure);
    }
}

} // namespace

void CollectorWorkers::start(ruvia::redis_config redis, std::size_t count, const gb28181::Config& gbConfig, const std::string& instance, std::shared_ptr<const telemetry::Router> router) {
    if (pool_) {
        return;
    }
    redis.pool_size_per_worker_ = 1;
    redis.command_timeout_ = std::nullopt;
    // Standalone Redis clients resolve DNS hosts on their loop's blocking
    // pool; these loops run no other blocking work.
    hostLookups_.emplace(ruvia::blocking_pool_options{ .thread_count_ = 1 });
    pool_ = std::make_unique<ruvia::worker_pool>(
        ruvia::worker_pool_options{ .loop_count_ = count, .queue_capacity_ = 8192, .blocking_pool_ = &*hostLookups_ }
    );
    try {
        pool_->start();
        tasks_.reserve(count);
        std::vector<std::future<void>> readiness;
        readiness.reserve(count);
        for (std::size_t index = 0; index < count; ++index) {
            const auto loop = pool_->loop(index);
            auto stop = std::make_unique<ruvia::stop_source>();
            std::promise<void> ready;
            readiness.push_back(ready.get_future());
            auto submitted = loop.submit(runCollector(
                loop,
                redis,
                gbConfig,
                service::common::WorkerIdentity{ instance, index, count, service::message::RedisChannelScope{ redis.database_ }, count },
                router,
                std::move(ready),
                stop->token()
            ));
            if (!submitted.accepted()) {
                throw std::runtime_error("Collector Worker rejected startup");
            }
            tasks_.push_back(CollectorTask{ std::move(stop), std::move(submitted).take_value() });
        }
        for (auto& ready : readiness) {
            ready.get();
        }
    } catch (...) {
        stop();
        throw;
    }
}

void CollectorWorkers::stop() noexcept {
    if (!pool_) {
        return;
    }
    for (auto& task : tasks_) {
        (void)task.stop->request_stop();
    }
    for (auto& task : tasks_) {
        try {
            std::move(task.completion).take_value();
        } catch (...) {
            service::collector::logShutdownFailure("worker");
        }
    }
    pool_->request_stop();
    try {
        pool_->join();
    } catch (...) {
        service::collector::logShutdownFailure("worker_pool");
    }
    tasks_.clear();
    pool_.reset();
    try {
        hostLookups_->join();
    } catch (...) {
        service::collector::logShutdownFailure("host_lookup_pool");
    }
    hostLookups_.reset();
}

} // namespace service::assembly
