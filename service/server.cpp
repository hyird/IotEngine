#include <algorithm>
#include <array>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <future>
#include <iostream>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/app.h>
#include <ruvia/blocking_pool.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_migration.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/event_loop_ref.h>
#include <ruvia/http_client_ip.h>
#include <ruvia/http_error.h>
#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/worker_pool.h>
#include <ruvia/worker_ref.h>

#include "service/common/advisory_lock.h"
#include "service/common/feature_ports.h"
#include "service/common/http.h"
#include "service/common/live_hub.h"
#include "service/common/message_collector.h"
#include "service/common/message_edge.h"
#include "service/common/message_vpn.h"
#include "service/common/redis_scope.h"
#include "service/common/secret_key.h"
#include "service/common/worker.h"
#include "service/config/process.h"
#include "service/config/schema.h"
#include "service/config/storage.h"
#include "service/features/access/access.runtime.h"
#include "service/features/access/access.service.h"
#include "service/features/alert/alert.runtime.h"
#include "service/features/alert/alert.service.h"
#include "service/features/collector/collector.runtime.h"
#include "service/features/command/command.runtime.h"
#include "service/features/command/command.service.h"
#include "service/features/configuration/configuration.runtime.h"
#include "service/features/configuration/configuration.service.h"
#include "service/features/edge/edge.config.h"
#include "service/features/edge/edge.runtime.h"
#include "service/features/edge/edge.service.h"
#include "service/features/edge/gateway/gateway.runtime.h"
#include "service/features/edge/gateway/gateway.service.h"
#include "service/features/edge/gateway/gateway.transport.h"
#include "service/features/edge/projection/projection.runtime.h"
#include "service/features/edge/serial_debug/serial_debug.service.h"
#include "service/features/edge/terminal/terminal.service.h"
#include "service/features/gb28181/gb28181.runtime.h"
#include "service/features/gb28181/gb28181.service.h"
#include "service/features/gb28181/media/media.transport.h"
#include "service/features/live/live.runtime.h"
#include "service/features/messaging/messaging.runtime.h"
#include "service/features/observability/observability.runtime.h"
#include "service/features/packet_log/packet_log.transport.h"
#include "service/features/sync/sync.runtime.h"
#include "service/features/sync/sync.service.h"
#include "service/features/telemetry/telemetry.runtime.h"
#include "service/features/telemetry/telemetry.service.h"
#include "service/features/vpn/vpn.config.h"
#include "service/features/vpn/vpn.runtime.h"
#include "service/features/vpn/vpn.service.h"
#include "service/middleware/request_context.h"
#include "service/middleware/validation.h"
#include "service/modules/command/command.service.h"
#include "service/modules/device/device.service.h"
#include "service/modules/edge_node/edge_node.service.h"
#include "service/modules/edge_node/edge_node.types.h"
#include "service/modules/system/auth/auth.controller.h"
#include "service/modules/system/user/user.entity.h"
#include "service/utils/log.h"
#include "service/utils/password.h"
#include "service/utils/uuid.h"

namespace {

std::filesystem::path runtimeDirectory(const char* executable) {
    if (!executable || *executable == '\0') {
        return std::filesystem::current_path();
    }
    std::error_code error;
    auto path = std::filesystem::weakly_canonical(std::filesystem::absolute(executable), error);
    if (error) {
        path = std::filesystem::absolute(executable);
    }
    return path.parent_path();
}

struct CommandLineOptions {
    bool migrateOnly{};
};

CommandLineOptions parseCommandLine(int argc, char* argv[]) {
    const bool migrateOnly = argc == 2 && std::string_view(argv[1]) == "--migrate-only";
    if (argc > 1 && !migrateOnly) {
        throw std::invalid_argument("usage: server [--migrate-only]");
    }
    return CommandLineOptions{ .migrateOnly = migrateOnly };
}

struct DatabaseMigrationReport final {
    ruvia::db_migration_report schema;
    bool storagePolicyChanged{};
};

ruvia::task<DatabaseMigrationReport> migrateDatabaseOnLoop(
    ruvia::db_client& client,
    const ruvia::db_migrator& migrator,
    const service::config::DeviceDataStoragePolicy& storagePolicy
) {
    std::optional<DatabaseMigrationReport> report;
    std::exception_ptr failure;
    try {
        co_await client.connect();
        const auto database = client.executor();
        auto schema = co_await migrator.migrate(service::config::kSchemaMigrations);
        const bool storagePolicyChanged = co_await service::config::applyDeviceDataStoragePolicy(database, storagePolicy);
        report.emplace(DatabaseMigrationReport{ std::move(schema), storagePolicyChanged });
    } catch (...) {
        failure = std::current_exception();
    }
    co_await client.shutdown();
    if (failure) {
        std::rethrow_exception(failure);
    }
    co_return std::move(*report);
}

ruvia::db_config migrateDatabase(ruvia::db_config db, const ruvia::env& env) {
    const auto storagePolicy = service::config::deviceDataStoragePolicy(env);
    // One loop whose blocking pool resolves a DNS database host.
    ruvia::worker_pool loops({ .loop_count_ = 1 });
    ruvia::db_client client(loops.loop(0), db);
    const ruvia::db_migrator migrator(loops.loop(0), db, { .table_ = service::config::kSchemaMigrationTable });
    auto migration = migrateDatabaseOnLoop(client, migrator, storagePolicy);
    loops.start();
    auto root = loops.loop(0).submit(std::move(migration)).take_value();
    root.wait();
    loops.join();
    const auto report = std::move(root).take_value();
    std::cout << "database migrations: applied=" << report.schema.applied().size()
              << ", skipped=" << report.schema.skipped().size() << '\n';
    std::cout << "device_data storage policy: chunk="
              << storagePolicy.chunkIntervalHours << "h, compression="
              << (storagePolicy.compressionEnabled
                      ? std::to_string(storagePolicy.compressionAfterHours) + "h"
                      : "disabled")
              << ", mutable-window=" << storagePolicy.mutableWindowHours << "h, "
              << (report.storagePolicyChanged ? "applied" : "unchanged") << '\n';
    return db;
}

std::string generateInitialAdminPassword() {
    static constexpr std::string_view kAlphabet =
        "ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz23456789";
    std::array<std::byte, 20> entropy{};
    if (!ruvia::fill_random_bytes(entropy)) {
        throw std::runtime_error("failed to generate initial admin password");
    }
    std::string password;
    password.reserve(entropy.size());
    for (const auto byte : entropy) {
        password.push_back(kAlphabet[static_cast<std::size_t>(std::to_integer<unsigned char>(byte)) % kAlphabet.size()]);
    }
    return password;
}

ruvia::task<void> bootstrapInitialAdminOnLoop(ruvia::db_client& client, std::string password, bool generated) {
    std::exception_ptr failure;
    try {
        co_await client.connect();
        const bool created = co_await client.executor().in_transaction([&password](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAdminBootstrap);

            using User = service::user::entities::UserEntity;
            using UserRole = service::user::entities::UserRoleEntity;
            using Type = ruvia::db_data_type;
            auto users = transaction.repository<User>();
            if (co_await users.exists({ .where_ = User::column<"deleted_at">().to_expr().is_null() })) {
                co_return false;
            }
            service::common::UuidV7State uuidState;
            const auto userId = service::utils::nextUuid(uuidState);
            const auto passwordHash = service::utils::hashPassword(password);

            const std::array<std::string_view, 5> userCols{
                User::column_name<"id">(),
                User::column_name<"username">(),
                User::column_name<"password_hash">(),
                User::column_name<"nickname">(),
                User::column_name<"status">(),
            };
            ruvia::db_values_builder userVals(userCols);
            userVals.row({
                ruvia::db_expr::value(userId).cast(Type::uuid),
                ruvia::db_expr::value("admin"),
                ruvia::db_expr::value(passwordHash),
                ruvia::db_expr::value("系统管理员"),
                ruvia::db_expr::value("enabled").cast({ .custom_name_ = "status_enum" }),
            });
            auto userInsert = users.insert_builder();
            userInsert.insert_from(userCols, userVals.query());
            (void)co_await userInsert.execute();

            const auto userRoleId = service::utils::nextUuid(uuidState);
            const std::array<std::string_view, 3> roleCols{
                UserRole::column_name<"id">(),
                UserRole::column_name<"user_id">(),
                UserRole::column_name<"role_id">(),
            };
            ruvia::db_values_builder roleVals(roleCols);
            roleVals.row({
                ruvia::db_expr::value(userRoleId).cast(Type::uuid),
                ruvia::db_expr::value(userId).cast(Type::uuid),
                ruvia::db_expr::value("00000000-0000-7000-8000-000000000001").cast(Type::uuid),
            });
            auto roleInsert = transaction.template repository<UserRole>().insert_builder();
            roleInsert.insert_from(roleCols, roleVals.query());
            (void)co_await roleInsert.execute();

            co_return true;
        });
        if (created && generated) {
            LOG_WARN << "Initial superadmin account 'admin' bootstrapped with one-time password: " << password;
        }
    } catch (...) {
        failure = std::current_exception();
    }
    co_await client.shutdown();
    if (failure) {
        std::rethrow_exception(failure);
    }
}

void bootstrapInitialAdmin(const ruvia::db_config& db, const std::optional<std::string>& configured) {
    const bool generated = !configured.has_value();
    const std::string password = configured ? *configured : generateInitialAdminPassword();
    ruvia::worker_pool loops({ .loop_count_ = 1 });
    ruvia::db_client client(loops.loop(0), db);
    auto task = bootstrapInitialAdminOnLoop(client, password, generated);
    loops.start();
    auto root = loops.loop(0).submit(std::move(task)).take_value();
    root.wait();
    loops.join();
    (void)std::move(root).take_value();
}

struct ServiceWorkerComponents {
    ruvia::worker_shutdown_registration shutdownRegistration;
    ruvia::stop_source backgroundStop;

    // The dispatcher ends worker waits before the Web Worker stop hook runs.
    // Cancel business tasks before the dispatcher terminates their waits.
    void worker_stopping() noexcept { backgroundStop.request_stop(); }

    std::shared_ptr<service::edge::DispatcherRuntime> sessionDispatcherRuntime;
    std::shared_ptr<service::observability::RuntimeDiagnostics> observability;
    std::shared_ptr<service::observability::ComponentLifecycle> componentLifecycle;
    std::shared_ptr<service::telemetry::PersistenceRuntime> telemetry;
    std::shared_ptr<service::common::LiveHub> liveHub;
    std::shared_ptr<service::auth::AuthSessionCache> authSessionCache;
    std::shared_ptr<service::live::LiveChangeRuntime> liveChanges;
    std::shared_ptr<service::command::CommandProcessingRuntime> commandProcessing;
    std::shared_ptr<service::access::DeliveryRuntime> openDeliveries;
    std::shared_ptr<service::configuration::Reconciler> configReconciler;
    std::shared_ptr<service::edge::projection::ProjectionRuntime> edgeProjection;
    std::shared_ptr<service::edge::gateway::FirmwareCleanupRuntime> firmwareCleanup;
    // Serves the "vpn" RPC component; its background scheduling runs only when VPN_HUB_ENABLED.
    std::shared_ptr<service::vpn::VpnHubService> vpnHubService;
    std::shared_ptr<service::vpn::VpnHubRuntime> vpnHubRuntime;
    std::shared_ptr<service::gb28181::GbProjectionRuntime> gbProjection;
    std::shared_ptr<service::alert::AlertRuntime> alerts;
    std::shared_ptr<service::sync::SyncRuntime> dataSync;
    std::shared_ptr<service::messaging::outbox::OutboxRuntime> outboxRuntime;
};

// The supervisor holds only control handles. Each admitted task owns its
// Collector and shuts it down on the same loop without a second queue admission.
class CollectorWorkers final {
  public:
    ~CollectorWorkers() { stop(); }

    void start(ruvia::redis_config redis, std::size_t count, service::gb28181::Config gb28181, std::string instance) {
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
                auto submitted = loop.submit(run(
                    loop,
                    redis,
                    gb28181,
                    service::common::WorkerIdentity{ instance, index, count, service::message::RedisChannelScope{ redis.database_ } },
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

    void stop() noexcept {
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

  private:
    struct CollectorTask {
        std::unique_ptr<ruvia::stop_source> stop;
        ruvia::root_task<void> completion;
    };

    struct Owner {
        std::unique_ptr<service::collector::CollectorWorker> collector;
        std::unique_ptr<service::gb28181::CollectorRuntime> gb28181;
        std::shared_ptr<service::common::LiveHub> pubSubHub;
        std::unique_ptr<ruvia::task_group> pubSubScope;
    };

    static ruvia::task<void> shutdown(Owner& owner) {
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

    static ruvia::task<void> run(
        ruvia::event_loop_ref loop,
        ruvia::redis_config redisConfig,
        service::gb28181::Config gbConfig,
        service::common::WorkerIdentity identity,
        std::promise<void> ready,
        ruvia::stop_token stopped
    ) {
        Owner owner;
        std::unique_ptr<ruvia::redis_client> redis;
        bool initialized = false;
        std::exception_ptr failure;
        try {
            redis = std::make_unique<ruvia::redis_client>(loop, redisConfig);
            co_await redis->connect();
            owner.pubSubHub = std::make_shared<service::common::LiveHub>();
            std::vector<std::string> collectorChannels{
                service::message::consumer::inputChannel(identity.channels, service::message::configStream(identity.index, identity.instanceId)),
                service::message::consumer::inputChannel(identity.channels, service::message::controlStream(identity.index, identity.instanceId)),
                service::message::consumer::inputChannel(identity.channels, service::message::commandStream(identity.index, true, identity.instanceId)),
                service::message::consumer::inputChannel(identity.channels, service::message::commandStream(identity.index, false, identity.instanceId)),
            };
            owner.pubSubHub->configureChannels({}, {}, collectorChannels);
            owner.pubSubScope = std::make_unique<ruvia::task_group>(loop.worker());
            auto [pubSubReadySender, pubSubReady] = service::utils::makeWorkerCompletion<void>(loop.worker());
            auto readySender = std::make_shared<std::optional<service::utils::WorkerCompletionSender<void>>>(std::move(pubSubReadySender));
            owner.pubSubScope->spawn(service::utils::redis::runPubSubMux(redis->executor(), loop.worker(), owner.pubSubHub, std::move(collectorChannels), std::nullopt, [readySender] {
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
                owner.pubSubHub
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
            service::utils::WorkerWake idle(loop.worker());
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

    std::optional<ruvia::blocking_pool> hostLookups_;
    std::unique_ptr<ruvia::worker_pool> pool_;
    std::vector<CollectorTask> tasks_;
};

struct ApplicationComponents {
    service::gb28181::Config gb28181;
    ruvia::db_config database;
    ruvia::redis_config serviceRedis;
    ruvia::redis_config collectorRedis;
    service::edge::config::Config edge;
    std::string host;
    std::uint16_t port{};
    bool accessLog{ false };
    std::vector<std::string> trustedProxies;
    std::string publicIpEndpoint;
    std::string internalMetricsToken;
    std::string secretKey;
    std::string instanceId;
    std::vector<std::shared_ptr<ServiceWorkerComponents>> workers;
    std::shared_ptr<CollectorWorkers> collectorWorkers;
    std::shared_ptr<service::observability::RuntimeDiagnostics> observability;
    std::shared_ptr<service::observability::ComponentLifecycle> applicationLifecycle;
};

ApplicationComponents createComponents(
    service::config::ProcessConfig process,
    service::edge::config::Config edge,
    const service::vpn::config::Config& vpn,
    const service::gb28181::Config& gb28181,
    const service::config::WorkerBudget& budget,
    service::messaging::outbox::Policy policy
) {
    ApplicationComponents components;
    components.gb28181 = gb28181;
    components.database = std::move(process.database);
    components.serviceRedis = std::move(process.redis);
    components.collectorRedis = components.serviceRedis;
    // 3 + 2 Redis connection architecture:
    // - Service Worker: 2 command pool + 1 LiveHub Pub/Sub mux + 0 blocking
    // - Collector Worker: 1 command pool + 1 LiveHub Pub/Sub mux + 0 blocking
    // Ruvia validates blocking_pool_size_per_worker_ >= 1 and connects lazily (0 TCP sockets).
    components.collectorRedis.blocking_pool_size_per_worker_ = 1;
    components.serviceRedis.blocking_pool_size_per_worker_ = 1;
    components.edge = std::move(edge);
    components.host = std::move(process.host);
    components.port = process.port;
    components.accessLog = process.accessLog;
    components.trustedProxies = std::move(process.trustedProxies);
    components.publicIpEndpoint = std::move(process.publicIpEndpoint);
    components.internalMetricsToken = std::move(process.internalMetricsToken);
    components.secretKey = std::move(process.secretKey);
    service::common::UuidV7State processUuid;
    components.instanceId = service::utils::nextUuid(processUuid);
    components.collectorWorkers = std::make_shared<CollectorWorkers>();
    components.observability = std::make_shared<service::observability::RuntimeDiagnostics>();
    for (std::size_t index = 0; index < budget.service; ++index) {
        auto owner = std::make_shared<ServiceWorkerComponents>();
        auto& workerComponents = *owner;
        workerComponents.observability = std::make_shared<service::observability::RuntimeDiagnostics>();
        workerComponents.observability->identifyWorker(index);
        workerComponents.observability->setGauge("iot_engine_service_workers", budget.service);
        workerComponents.observability->setGauge("iot_engine_collector_workers", budget.collector);
        workerComponents.componentLifecycle = std::make_shared<service::observability::ComponentLifecycle>(*workerComponents.observability);
        workerComponents.sessionDispatcherRuntime = std::make_shared<service::edge::DispatcherRuntime>();
        workerComponents.telemetry = std::make_shared<service::telemetry::PersistenceRuntime>();
        workerComponents.liveHub = std::make_shared<service::common::LiveHub>();
        workerComponents.authSessionCache = std::make_shared<service::auth::AuthSessionCache>();
        workerComponents.liveHub->setAuthRevoke(
            [cache = workerComponents.authSessionCache](std::string_view kind, std::string_view targetId) {
                cache->applyRevocation(kind, targetId);
            }
        );
        workerComponents.liveChanges = std::make_shared<service::live::LiveChangeRuntime>(
            budget.collector,
            workerComponents.liveHub
        );
        workerComponents.firmwareCleanup = std::make_shared<service::edge::gateway::FirmwareCleanupRuntime>(
            components.edge.firmwareDirectory
        );
        workerComponents.commandProcessing = std::make_shared<service::command::CommandProcessingRuntime>();
        workerComponents.openDeliveries = std::make_shared<service::access::DeliveryRuntime>();
        workerComponents.configReconciler = std::make_shared<service::configuration::Reconciler>();
        workerComponents.edgeProjection = std::make_shared<service::edge::projection::ProjectionRuntime>(
            *workerComponents.observability
        );
        workerComponents.vpnHubService = std::make_shared<service::vpn::VpnHubService>(
            vpn.hub,
            components.instanceId,
            service::message::RedisChannelScope(components.serviceRedis.database_),
            vpn.enabled
        );
        workerComponents.vpnHubRuntime = std::make_shared<service::vpn::VpnHubRuntime>(
            *workerComponents.vpnHubService
        );
        workerComponents.gbProjection = gb28181.enabled
            ? std::make_shared<service::gb28181::GbProjectionRuntime>(
                  service::common::WorkerIdentity{ components.instanceId, index, budget.service, service::message::RedisChannelScope{ components.serviceRedis.database_ } }
              )
            : nullptr;
        workerComponents.alerts = std::make_shared<service::alert::AlertRuntime>();
        workerComponents.dataSync = std::make_shared<service::sync::SyncRuntime>();
        workerComponents.outboxRuntime = std::make_shared<service::messaging::outbox::OutboxRuntime>(
            *workerComponents.observability,
            budget.collector,
            budget.service,
            policy,
            workerComponents.liveHub
        );
        components.workers.push_back(std::move(owner));
    }
    components.applicationLifecycle = std::make_shared<service::observability::ComponentLifecycle>(*components.observability);
    return components;
}

void configureWeb(ruvia::application& app, const std::filesystem::path& runtime) {
    const auto webRoot = runtime / "web";
    if (!std::filesystem::is_directory(webRoot)) {
        return;
    }
    ruvia::static_root_publisher_config config;
    config.root_ = webRoot;
    config.static_options_.index_file_ = "index.html";
    config.static_options_.cache_control_ = "no-cache";
    config.static_options_.file_types_.kind_ = ruvia::static_file_type_policy::kind::all;
    app.set_static_root(std::move(config));
}

ruvia::task<ruvia::http_response> handleError(
    ruvia::context& c,
    ruvia::http_error_view info
) {
    const auto resolved = service::common::resolveError(c, info);
    const auto message = resolved.message().empty() ? std::string_view("请求失败") : resolved.message();
    co_return c.json(service::common::error(service::middleware::requestErrorCode(c, resolved), message), { .status_ = resolved.status() });
}

// Only the supervisor visits the owner collection. Each posted operation owns one
// worker's components; business workers never receive another worker's handle.

void registerServiceWorkerLifecycle(ServiceWorkerComponents& components, ruvia::web_worker_ref worker) {
    auto& lifecycle = *components.componentLifecycle;
    lifecycle.addRuntime("live-queries", components.liveChanges, worker);
    lifecycle.addRuntime("outbox", components.outboxRuntime, worker);
    lifecycle.addRuntime("telemetry", components.telemetry, worker);
    lifecycle.addRuntime("command-results", components.commandProcessing, worker);
    lifecycle.addRuntime("open-access-delivery", components.openDeliveries, worker);
    lifecycle.addRuntime("edge-dispatcher", components.sessionDispatcherRuntime, worker);
    lifecycle.addRuntime("edge-projector", components.edgeProjection, worker);
    lifecycle.addRuntime("firmware-cleanup", components.firmwareCleanup, worker);
    lifecycle.addRuntime("alerts", components.alerts, worker);
    lifecycle.addRuntime("data-sync", components.dataSync, worker);
    lifecycle.addRuntime("vpn", components.vpnHubRuntime, worker);
    lifecycle.addRuntime("config-reconciler", components.configReconciler, worker);
    if (components.gbProjection) {
        lifecycle.addRuntime("gb28181-projector", components.gbProjection, worker);
    }
}

auto makeApplicationStart(ruvia::application& app, ApplicationComponents& components, std::size_t collectors) {
    return [&app, &components, collectors] {
        const auto workers = app.worker_refs();
        if (workers.empty() || workers.size() != components.workers.size()) {
            throw std::runtime_error("service worker ownership does not match configuration");
        }
        auto& supervisor = *components.applicationLifecycle;
        supervisor.add({ .name = "prepare-workers", .start = [workers, &components] {
                            std::vector<ruvia::root_task<void>> readiness;
                            readiness.reserve(workers.size());
                            std::exception_ptr failure;
                            for (std::size_t index = 0; index < workers.size(); ++index) {
                                try {
                                    auto submitted = workers[index].submit(
                                        [worker = workers[index],
                                         owner = components.workers[index],
                                         identity = service::common::WorkerIdentity{
                                             components.instanceId,
                                             index,
                                             workers.size(),
                                             service::message::RedisChannelScope{ components.serviceRedis.database_ } },
                                         directory = components.edge.firmwareDirectory](ruvia::web_worker_context& context) -> ruvia::task<void> {
                                            if (!context.worker().register_shutdown(owner, &ServiceWorkerComponents::shutdownRegistration)) {
                                                throw std::runtime_error("service worker stopped during initialization");
                                            }
                                            context.worker_state<ruvia::stop_token>() = owner->backgroundStop.token();
                                            context.worker_state<ruvia::web_worker_ref>() = worker;
                                            context.worker_state<std::optional<service::common::WorkerIdentity>>().emplace(identity);
                                            context.worker_state<std::shared_ptr<service::common::LiveHub>>() = owner->liveHub;
                                            context.worker_state<std::shared_ptr<service::auth::AuthSessionCache>>() = owner->authSessionCache;
                                            context.worker_state<std::optional<service::common::TelemetryPort>>().emplace(
                                                service::common::TelemetryPort{
                                                    .initializeDevice = [](ruvia::context& c, std::string_view id, std::string_view code) {
                                                        return service::telemetry::TelemetryService::initializeDevice(c, id, code);
                                                    },
                                                    .projectDevice = [](ruvia::context& c, std::string_view id) {
                                                        return service::telemetry::TelemetryService::projectDevice(c, id);
                                                    },
                                                    .projectProtocol = [](ruvia::context& c, std::string_view id) {
                                                        return service::telemetry::TelemetryService::projectProtocol(c, id);
                                                    },
                                                    .eraseDevice = [](ruvia::context& c, std::string_view id) {
                                                        return service::telemetry::TelemetryService::eraseDevice(c, id);
                                                    },
                                                }
                                            );
                                            context.worker_state<std::optional<service::common::AlertControlPort>>().emplace(
                                                service::common::AlertControlPort{
                                                    .refresh = [](ruvia::context& c) {
                                                        return service::alert::metadata::refresh(c);
                                                    },
                                                }
                                            );
                                            context.worker_state<std::optional<service::common::SyncControlPort>>().emplace(
                                                service::common::SyncControlPort{
                                                    .refresh = [](ruvia::context& c) {
                                                        return service::sync::projection::refresh(c);
                                                    },
                                                }
                                            );
                                            context.worker_state<std::optional<service::common::AccessControlPort>>().emplace(
                                                service::common::AccessControlPort{
                                                    .refresh = [](ruvia::context& c) {
                                                        return service::access::session::refresh(c);
                                                    },
                                                    .audit = [](ruvia::context& c, const service::message::access::AuditRequest& req) {
                                                        return service::access::AccessOperationService::audit(c, req);
                                                    },
                                                }
                                            );
                                            context.worker_state<std::optional<service::common::CommandDispatchPort>>().emplace(
                                                service::common::CommandDispatchPort{
                                                    .submit = [](ruvia::context& c, const service::message::command::SubmitRequest& req) {
                                                        return service::command::SubmissionService::submitRequest(c, req, c.stop_token());
                                                    },
                                                }
                                            );
                                            context.worker_state<std::optional<service::common::EdgeControlPort>>().emplace(
                                                service::common::EdgeControlPort{
                                                    .queueSnapshot = [](ruvia::context& c, std::string_view nodeId, std::string_view actorId) -> ruvia::task<std::int64_t> {
                                                        const auto rev = co_await service::edge::ConfigService::queueSnapshot(c, nodeId, actorId);
                                                        co_return static_cast<std::int64_t>(rev);
                                                    },
                                                    .queueSnapshotFromWorker = [](ruvia::web_worker_context& c, std::string_view nodeId, std::string_view actorId) -> ruvia::task<std::int64_t> {
                                                        const auto rev = co_await service::edge::ConfigService::queueSnapshot(c, nodeId, actorId);
                                                        co_return static_cast<std::int64_t>(rev);
                                                    },
                                                    .executeNodeOperation = [](ruvia::context& c, std::string_view op, std::string_view nodeId, std::string_view payload) {
                                                        return service::edge::EdgeControlService::executeOperation(c, op, nodeId, payload, c.stop_token());
                                                    },
                                                    .executeSerialOperation = [](ruvia::upgraded_context& c, std::string_view op, const service::message::serial_debug::Request& req) {
                                                        return service::edge::serial_debug::Service::executeBrowserOperation(c, op, req, c.stop_token());
                                                    },
                                                    .executeTerminalOperation = [](ruvia::upgraded_context& c, std::string_view op, const service::message::terminal::Request& req) {
                                                        return service::edge::terminal_state::TerminalService::executeBrowserOperation(c, op, req, c.stop_token());
                                                    },
                                                    .scheduleFirmwareCleanup = [](ruvia::context& c) {
                                                        return service::edge::gateway::GatewayService::requestFirmwareCleanup(c);
                                                    },
                                                }
                                            );
                                            context.worker_state<std::optional<service::common::VpnControlPort>>().emplace(
                                                service::common::VpnControlPort{
                                                    .executeOperation = [vpnHub = owner->vpnHubService](ruvia::context& c, std::string_view op, std::string_view payload) {
                                                        return vpnHub->executeOperation(c, op, payload, c.stop_token());
                                                    },
                                                    .notifyFromWorker = [vpnHub = owner->vpnHubService](ruvia::web_worker_context& c, std::string_view op, std::string_view payload) {
                                                        return vpnHub->executeOperation(c, op, payload, c.stop_token());
                                                    },
                                                }
                                            );
                                            context.worker_state<std::optional<service::common::Gb28181ControlPort>>().emplace(
                                                service::common::Gb28181ControlPort{
                                                    .executeOperation = [](ruvia::context& c, std::string_view op, std::string_view payload) {
                                                        return service::gb28181::GbControlService::executeOperation(c, op, payload, c.stop_token());
                                                    },
                                                }
                                            );
                                            (void)co_await service::edge_node::EdgeService::recoverFirmwareUploads(context, directory);
                                            co_await service::configuration::ConfigurationService::initialize(context);
                                            co_await service::telemetry::latest::hydrate(context);
                                        }
                                    );
                                    if (!submitted.accepted()) {
                                        throw std::runtime_error("service worker rejected initialization");
                                    }
                                    readiness.push_back(std::move(submitted).take_value());
                                } catch (...) {
                                    failure = std::current_exception();
                                    break;
                                }
                            }
                            for (auto& ready : readiness) {
                                try {
                                    std::move(ready).take_value();
                                } catch (...) {
                                    if (!failure) {
                                        failure = std::current_exception();
                                    }
                                }
                            }
                            if (failure) {
                                std::rethrow_exception(failure);
                            }
                        },
                         .stop = [] {
                         } });
        std::vector<std::string> dependencies{ "prepare-workers" };
        if (components.gb28181.enabled) {
            supervisor.add({ .name = "gb28181-sdk", .dependencies = dependencies, .start = [] {
                                if (!service::gb28181::media::sdkSupervisor().started()) {
                                    throw std::runtime_error("ZLMediaKit SDK is not ready");
                                }
                            },
                             .stop = [] {
                                 service::gb28181::media::sdkSupervisor().stop();
                             } });
            dependencies.push_back("gb28181-sdk");
        }
        supervisor.add({ .name = "collector", .dependencies = std::move(dependencies), .start = [&components, collectors] {
                            components.collectorWorkers->start(
                                components.collectorRedis,
                                collectors,
                                components.gb28181,
                                components.instanceId
                            );
                            for (const auto& owner : components.workers) {
                                owner->observability->setComponentStatus(
                                    "collector",
                                    service::observability::ComponentState::Ready
                                );
                            }
                        },
                         .stop = [&components] {
                             components.collectorWorkers->stop();
                             for (const auto& owner : components.workers) {
                                 owner->observability->setComponentStatus(
                                     "collector",
                                     service::observability::ComponentState::Stopped
                                 );
                             }
                         } });
        for (std::size_t index = 0; index < workers.size(); ++index) {
            const auto owner = components.workers[index];
            registerServiceWorkerLifecycle(*owner, workers[index]);
            supervisor.add({ .name = "service-worker-" + std::to_string(index), .dependencies = { "collector" }, .start = [owner] {
                                owner->componentLifecycle->start();
                            },
                             .stop = [owner] {
                                 owner->componentLifecycle->stop();
                             } });
        }
        supervisor.start();
    };
}

// 响应头提交时记录；起始时刻为日志时间减去耗时。挂起未响应的请求不会出现。
void logAccess(const ruvia::access_log_record& record) noexcept {
    try {
        LOG_INFO << "access " << record.method() << ' ' << record.path() << " status=" << record.status().value() << " duration_us=" << record.duration_micros();
    } catch (...) {
    }
}

void configureServer(
    ruvia::application& app,
    ApplicationComponents& components,
    const service::config::WorkerBudget& budget
) {
    auto applicationStart = makeApplicationStart(app, components, budget.collector);
    const auto applicationLifecycle = components.applicationLifecycle;
    const auto observability = components.observability;
    auto namedPool = components.database;
    namedPool.pool_size_per_worker_ = 2;
    for (const auto alias : { "coordination", "fence", "background" }) {
        app.install(ruvia::use_db(ruvia::db_registration_config{
            .alias_ = alias,
            .config_ = namedPool,
        }));
    }
    // 请求、SSE 快照与 Worker 业务任务共用主池；容量覆盖并发请求峰值，避免取连接超时。
    components.database.pool_size_per_worker_ = 6;
    if (components.accessLog) {
        app.set_callbacks(ruvia::http_server_callbacks{ .access_ = &logAccess });
    }
    app.use<service::middleware::ValidationErrorCodeMiddleware<service::common::kValidationErrorCode>>()
        .use_worker_state<ruvia::web_worker_ref>()
        .use_worker_state<std::optional<service::common::WorkerIdentity>>()
        .use_worker_state<std::shared_ptr<service::common::LiveHub>>()
        .use_worker_state<std::shared_ptr<service::auth::AuthSessionCache>>()
        .use_worker_state<std::optional<service::common::TelemetryPort>>()
        .use_worker_state<std::optional<service::common::AlertControlPort>>()
        .use_worker_state<std::optional<service::common::SyncControlPort>>()
        .use_worker_state<std::optional<service::common::AccessControlPort>>()
        .use_worker_state<std::optional<service::common::CommandDispatchPort>>()
        .use_worker_state<std::optional<service::common::EdgeControlPort>>()
        .use_worker_state<std::optional<service::common::VpnControlPort>>()
        .use_worker_state<std::optional<service::common::Gb28181ControlPort>>()
        .use_worker_state<ruvia::stop_token>()
        .use_worker_state<service::common::UuidV7State>()
        .use_worker_state<service::common::MasterSecretKey>(
            [secret = components.secretKey] {
                return service::common::MasterSecretKey{ secret };
            }
        )
        .use_worker_state<service::edge::config::PlatformIdentity>(
            [platformId = components.edge.platformId] {
                return service::edge::config::PlatformIdentity{ platformId };
            }
        )
        .use_worker_state<service::edge_node::FirmwareStorageConfig>(
            [directory = components.edge.firmwareDirectory] {
                return service::edge_node::FirmwareStorageConfig{ directory };
            }
        )
        .use_worker_state<service::edge::gateway::transport::ConnectionDriver>([] {
            return service::edge::gateway::transport::ConnectionDriver{
                &service::edge::gateway::GatewayRuntime::runConnection
            };
        })
        .use_worker_state<service::edge::SessionDispatcher>()
        .use_worker_state<service::edge::gateway::FirmwareCleanupSignal>()
        .use_worker_state<service::device::DeviceCommandPort>([] {
            return service::device::DeviceCommandPort{
                &service::command::CommandService::statuses<service::middleware::RequestContext>,
                &service::command::CommandService::fillOperations<service::middleware::RequestContext>,
            };
        })
        .use_worker_state<service::common::ClientIpResolver>([trustedProxies = components.trustedProxies, token = components.internalMetricsToken] {
            ruvia::http_client_ip_options options;
            options.enabled_ = !trustedProxies.empty();
            options.trusted_proxies_ = trustedProxies;
            return service::common::ClientIpResolver(std::move(options), token);
        })
        .use_worker_state<service::middleware::AuthPort>(&service::auth::AuthController::port)
        .install(ruvia::use_db(std::move(components.database)))
        .install(ruvia::use_redis(std::move(components.serviceRedis)));
    if (!components.publicIpEndpoint.empty()) {
        app.register_http_client({
            .alias_ = "link-public-ip",
            .base_url_ = components.publicIpEndpoint,
            .max_response_bytes_ = 64U * 1024U,
            .user_agent_ = "curl/8.0",
        });
    }
    app.add_start_hook(std::move(applicationStart))
        .add_stop_hook([applicationLifecycle, observability] {
            // Keep runtime diagnostics alive until every component has stopped.
            (void)observability;
            applicationLifecycle->stop();
        })
        .on_error(&handleError)
        .append_listener(ruvia::listen_config{
            .address_ = components.host,
            .http_ = components.port,
        })
        .set_workers(ruvia::application_worker_config{
            .worker_count_ = budget.service,
            .process_signal_handlers_ = ruvia::process_signal_handler_policy::install,
        })
        .set_server_config(ruvia::server_config{
            .max_stream_body_bytes_ = 129U * 1024U * 1024U,
            // Ruvia applies this limit to both incoming and outgoing frames.
            .max_websocket_message_bytes_ = 16U * 1024U * 1024U,
        })
        .run();
}

} // namespace

int main(int argc, char* argv[]) {
    try {
        const auto commandLine = parseCommandLine(argc, argv);
        auto& app = ruvia::app();
        app.load_dotenv();
        auto process = service::config::ProcessConfig::fromEnv(app.env(), !commandLine.migrateOnly);
        const auto edge = service::edge::config::Config::fromEnv(app.env());
        const auto vpn = service::vpn::config::fromEnv(app.env());
        const auto policy = service::messaging::outbox::Policy::fromEnv(app.env());
        const auto runtime = runtimeDirectory(argc > 0 ? argv[0] : nullptr);
        auto gb28181 = service::gb28181::Config::fromEnv(app.env());
        if (!commandLine.migrateOnly) {
            gb28181.validate();
        }

        process.database = migrateDatabase(std::move(process.database), app.env());
        if (commandLine.migrateOnly) {
            return 0;
        }
        bootstrapInitialAdmin(process.database, process.initialAdminPassword);
        service::packet_log::initialize(service::packet_log::fromEnv(app.env(), runtime));

        configureWeb(app, runtime);
        if (gb28181.enabled) {
            // Start the SDK before registering the worker-local HTTP origin so
            // port-zero configuration uses the actual bound SDK listener port.
            service::gb28181::media::sdkSupervisor().configure(gb28181.media);
            service::gb28181::media::sdkSupervisor().start();
            const auto mediaUrl = "http://127.0.0.1:" + std::to_string(service::gb28181::media::sdkSupervisor().ports().http);
            app.register_http_client({ .alias_ = "gb-media", .base_url_ = mediaUrl, .connection_limits_ = { .max_open_ = 64 }, .request_timeout_ = std::nullopt, .max_response_bytes_ = 2U * 1024U * 1024U });
        }
        const auto budget = service::config::WorkerBudget::resolve(
            process,
            gb28181.enabled,
            static_cast<unsigned>(std::max(1, gb28181.media.workerThreads))
        );
        std::cout << "worker budget: cpu=" << budget.cpu
                  << ", service=" << budget.service
                  << ", collector=" << budget.collector
                  << ", gb28181=" << budget.gb28181 << '\n';
        auto components = createComponents(
            std::move(process),
            edge,
            vpn,
            gb28181,
            budget,
            policy
        );
        configureServer(app, components, budget);
        service::gb28181::media::sdkSupervisor().stop();
        service::packet_log::shutdown();
        return 0;
    } catch (...) {
        service::gb28181::media::sdkSupervisor().stop();
        service::packet_log::shutdown();
        std::cerr << "server failed: " << ruvia::exception_text(std::current_exception()) << '\n';
        return 1;
    }
}
