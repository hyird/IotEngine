#include <algorithm>
#include <chrono>
#include <cstddef>
#include <exception>
#include <filesystem>
#include <iostream>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include <ruvia/app.h>
#include <ruvia/db_client.h>
#include <ruvia/db_installer.h>
#include <ruvia/db_migration.h>
#include <ruvia/db_result.h>
#include <ruvia/event_loop_ref.h>
#include <ruvia/http_client_types.h>
#include <ruvia/http_error.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/worker_pool.h>

#include "service/assembly/component_lifecycle.h"
#include "service/assembly/workers.h"
#include "service/common/database/advisory_lock.h"
#include "service/common/http/http.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/types/uuid.h"
#include "service/config/process.h"
#include "service/config/schema.h"
#include "service/config/storage.h"
#include "service/features/edge/edge.config.h"
#include "service/features/gb28181/gb28181.config.h"
#include "service/features/gb28181/media/media.transport.h"
#include "service/features/messaging/messaging.config.h"
#include "service/features/packet_log/packet_log.transport.h"
#include "service/features/vpn/vpn.config.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/middleware/auth.h"
#include "service/middleware/request_context.h"
#include "service/middleware/validation.h"
#include "service/modules/system/auth/auth.controller.h"
#include "service/modules/system/identity/identity.service.h"
#include "service/utils/network.h"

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

// 旧版已从 PG 确认的事件、审计和回执可能只剩 Redis 副本。持有进程锁时只读检查，
// 不能清空旧库或把尚未投递的消息当成已经完成。新装和已升级的库不需要这个连接。
ruvia::task<void> checkUpgradeQueues(ruvia::event_loop_ref loop, const ruvia::redis_config& config) {
    ruvia::redis_client client(loop, config);
    std::exception_ptr failure;
    try {
        co_await client.connect({ .timeout_ = std::chrono::seconds(5) });
        const auto redis = client.executor();
        auto batch = redis.pipeline();
        batch.command("XLEN", "iot:channel:open-access:event")
            .command("XLEN", "iot:channel:open-access:audit")
            .command("XLEN", "iot:channel:open-access:delivery-result")
            .command("ZCARD", "iot:open-access:retry:schedule")
            .command("XLEN", "iot:v3:command-result")
            .command("XLEN", "iot:gb28181:projection");
        for (const auto& reply : co_await std::move(batch).exec()) {
            if (!reply.is_integer()) {
                throw std::runtime_error("cannot inspect legacy Redis queues before upgrade");
            }
            if (reply.integer() != 0) {
                throw std::runtime_error("drain legacy Redis queues with the previous IotEngine version before upgrade");
            }
        }
    } catch (...) {
        failure = std::current_exception();
    }
    co_await client.shutdown();
    if (failure) {
        std::rethrow_exception(failure);
    }
}

ruvia::task<DatabaseMigrationReport> prepareDatabaseOnLoop(
    ruvia::db_client& client,
    const ruvia::db_migrator& migrator,
    ruvia::event_loop_ref loop,
    const ruvia::redis_config& redis,
    const service::config::DeviceDataStoragePolicy& storagePolicy,
    bool runAdminBootstrap,
    const std::string& initialAdminPassword
) {
    std::optional<DatabaseMigrationReport> report;
    std::exception_ptr failure;
    try {
        co_await client.connect();
        const auto database = client.executor();
        // 迁移和管理员初始化也不能改动运行中的库。准备连接关闭后，运行期由 LISTEN 会话持锁。
        const auto lock = co_await database.query("SELECT pg_try_advisory_lock($1::bigint) AS acquired", service::message::lock::kServiceInstance);
        if (!lock.front().at("acquired").as<bool>().value()) {
            throw std::runtime_error("another IotEngine instance is already running on this database");
        }
        // 0001 安装这张表，0008 在三项本地化迁移的最后删除它。失败重试仍须检查。
        const auto legacy = co_await database.query("SELECT to_regclass('public.gb28181_owner_fence') IS NOT NULL AS upgrading");
        if (legacy.front().at("upgrading").as<bool>().value()) {
            co_await checkUpgradeQueues(loop, redis);
        }
        auto schema = co_await migrator.migrate(service::config::kSchemaMigrations);
        const bool storagePolicyChanged = co_await service::config::applyDeviceDataStoragePolicy(database, storagePolicy);
        if (runAdminBootstrap) {
            (void)co_await service::identity::bootstrapInitialAdmin(database, initialAdminPassword);
        }
        report.emplace(DatabaseMigrationReport{ std::move(schema), storagePolicyChanged });
    } catch (const ruvia::db_error& error) {
        // The driver exposes SQLSTATE, not the server's exception text.
        failure = error.sqlstate() == "IE001"
            ? std::make_exception_ptr(std::runtime_error("IotEngine requires an empty database or its installed baseline"))
            : std::current_exception();
    } catch (...) {
        failure = std::current_exception();
    }
    co_await client.shutdown();
    if (failure) {
        std::rethrow_exception(failure);
    }
    co_return std::move(*report);
}

ruvia::db_config prepareDatabase(
    ruvia::db_config db,
    const ruvia::redis_config& redis,
    const ruvia::env& env,
    bool runAdminBootstrap,
    const std::optional<std::string>& configuredAdminPassword
) {
    const auto storagePolicy = service::config::deviceDataStoragePolicy(env);
    const auto initialAdminPassword = configuredAdminPassword.value_or("");
    // One loop whose blocking pool resolves a DNS database host and runs
    // schema migrations, storage policy reconciliation, and admin bootstrap.
    ruvia::worker_pool loops({ .loop_count_ = 1 });
    ruvia::db_client client(loops.loop(0), db);
    const ruvia::db_migrator migrator(loops.loop(0), db, { .table_ = service::config::kSchemaMigrationTable });
    auto preparation = prepareDatabaseOnLoop(
        client,
        migrator,
        loops.loop(0),
        redis,
        storagePolicy,
        runAdminBootstrap,
        initialAdminPassword
    );
    loops.start();
    auto root = loops.loop(0).submit(std::move(preparation)).take_value();
    root.wait();
    loops.join();
    const auto report = std::move(root).take_value();
    std::cout << "database migrations: applied=" << report.schema.applied().size()
              << ", skipped=" << report.schema.skipped().size() << '\n';
    std::cout << "telemetry_frame storage policy: chunk="
              << storagePolicy.chunkIntervalHours << "h, compression="
              << (storagePolicy.compressionEnabled
                      ? std::to_string(storagePolicy.compressionAfterHours) + "h"
                      : "disabled")
              << ", mutable-window=" << storagePolicy.mutableWindowHours << "h, "
              << (report.storagePolicyChanged ? "applied" : "unchanged") << '\n';
    return db;
}

// The application hooks own this state together. The lifecycle borrows the
// diagnostics and worker owners; destroy it first, after the stop hook runs.
struct ApplicationComponents final {
    ApplicationComponents(const service::config::WorkerBudget& workersBudget, service::gb28181::Config gb, const ruvia::redis_config& redis)
        : budget(workersBudget), gb28181(std::move(gb)), links(budget.count, gb28181.enabled), channels(redis.database_) {}

    service::config::WorkerBudget budget;
    service::gb28181::Config gb28181;
    service::assembly::WorkerLinks links;
    service::message::RedisChannelScope channels;
    std::string instanceId;
    service::assembly::Workers workers;
    service::observability::RuntimeDiagnostics observability;
    service::assembly::ComponentLifecycle lifecycle{ observability };
};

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

void startApplication(ruvia::application& app, ApplicationComponents& components) {
    auto workers = app.worker_refs();
    if (workers.empty() || workers.size() != components.workers.size()) {
        throw std::runtime_error("worker count does not match configuration");
    }
    for (std::size_t index = 0; index < workers.size(); ++index) {
        service::assembly::registerWorkerLifecycle(*components.workers[index], workers[index]);
    }

    auto& supervisor = components.lifecycle;
    service::assembly::prepareWorkers(components.workers, workers, components.instanceId, components.channels, components.links);
    std::vector<std::string> dependencies;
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
    supervisor.add({ .name = "workers", .dependencies = std::move(dependencies), .start = [&components] {
                        service::assembly::startWorkers(components.workers);
                    },
                     .stop = [&components] {
                         service::assembly::stopWorkers(components.workers);
                     } });
    supervisor.start();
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
    service::config::ProcessConfig& process,
    const service::edge::config::Config& edge,
    const std::shared_ptr<ApplicationComponents>& components
) {
    // 只扩大业务池，启动迁移和初始化仍使用单连接。
    process.database.pool_size_per_worker_ = process.databasePoolSize;
    if (process.accessLog) {
        app.set_callbacks(ruvia::http_server_callbacks{ .access_ = &logAccess });
    }
    app.use<service::middleware::ValidationErrorCodeMiddleware<service::common::kValidationErrorCode>>();
    service::assembly::installWorkerState(app, process, edge, components->links);
    app.use_worker_state<service::middleware::AuthPort>(&service::auth::AuthController::port)
        .install(ruvia::use_db(std::move(process.database)))
        .install(ruvia::use_redis(std::move(process.redis)));
    if (!process.trustedProxies.empty()) {
        app.set_trusted_proxies(ruvia::trusted_proxy_config{ .cidrs_ = std::move(process.trustedProxies) });
    }
    if (!process.publicIpEndpoint.empty()) {
        app.install(ruvia::use_http_client({
            .alias_ = "link-public-ip",
            .base_url_ = process.publicIpEndpoint,
            .address_validator_ = std::make_shared<const ruvia::http_client_address_validator>([allowPrivate = process.allowPrivateOutbound](const ruvia::ip_address& address, ruvia::port_number) noexcept {
                return service::utils::network::isAllowedOutboundAddress(address, allowPrivate);
            }),
            .max_response_bytes_ = 64U * 1024U,
            .user_agent_ = "curl/8.0",
        }));
    }
    app.add_start_hook([&app, components] {
           startApplication(app, *components);
       })
        .add_stop_hook([components] {
            components->lifecycle.stop();
        })
        .on_error(&handleError)
        .append_listener(ruvia::listen_config{
            .address_ = process.host,
            .http_ = process.port,
        })
        .set_workers(ruvia::application_worker_config{
            .worker_count_ = components->budget.count,
            .process_signal_handlers_ = ruvia::process_signal_handler_policy::install,
        })
        .set_server_config(ruvia::server_config{
            .max_stream_body_bytes_ = 129U * 1024U * 1024U,
            // Ruvia applies this limit to both incoming and outgoing frames.
            .max_websocket_message_bytes_ = 16U * 1024U * 1024U,
        })
        .run();
}

struct ProcessShutdownGuard final {
    ~ProcessShutdownGuard() noexcept {
        service::gb28181::media::sdkSupervisor().stop();
        service::packet_log::shutdown();
    }
};

} // namespace

int main(int argc, char* argv[]) {
    ProcessShutdownGuard shutdownGuard;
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

        process.database = prepareDatabase(
            std::move(process.database),
            process.redis,
            app.env(),
            !commandLine.migrateOnly,
            process.initialAdminPassword
        );
        if (commandLine.migrateOnly) {
            return 0;
        }
        service::packet_log::initialize(service::packet_log::fromEnv(app.env(), runtime));

        configureWeb(app, runtime);
        if (gb28181.enabled) {
            // Start the SDK before registering the worker-local HTTP origin so
            // port-zero configuration uses the actual bound SDK listener port.
            service::gb28181::media::sdkSupervisor().configure(gb28181.media);
            service::gb28181::media::sdkSupervisor().start();
            const auto mediaUrl = "http://127.0.0.1:" + std::to_string(service::gb28181::media::sdkSupervisor().ports().http);
            app.install(ruvia::use_http_client({ .alias_ = "gb-media", .base_url_ = mediaUrl, .connection_limits_ = { .max_open_ = 64 }, .request_timeout_ = std::nullopt, .max_response_bytes_ = 2U * 1024U * 1024U }));
        }
        const auto budget = service::config::WorkerBudget::resolve(
            process,
            gb28181.enabled,
            static_cast<unsigned>(std::max(1, gb28181.media.workerThreads))
        );
        std::cout << "worker budget: cpu=" << budget.cpu
                  << ", workers=" << budget.count
                  << ", gb28181=" << budget.gb28181 << '\n';
        process.initialAdminPassword.reset();
        // 每个 Worker 复用一个订阅。阻塞池容量必须为正，未使用时不建连。
        process.redis.blocking_pool_size_per_worker_ = 1;
        auto components = std::make_shared<ApplicationComponents>(budget, std::move(gb28181), process.redis);
        service::common::UuidV7State processUuid;
        components->instanceId = service::infra::nextUuidV7(processUuid);
        components->workers = service::assembly::createWorkers(
            process,
            budget,
            components->instanceId,
            edge,
            vpn,
            components->gb28181,
            components->links,
            policy
        );
        configureServer(app, process, edge, components);
        return 0;
    } catch (...) {
        std::cerr << "server failed: " << ruvia::exception_text(std::current_exception()) << '\n';
        return 1;
    }
}
