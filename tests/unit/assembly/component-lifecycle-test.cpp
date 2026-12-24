#include <chrono>
#include <cstdlib>
#include <future>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/app.h>
#include <ruvia/worker_timer.h>

#include "service/assembly/component_lifecycle.h"
#include "service/infra/worker/task_group.h"

#include "tests/fixtures/network/port_reservation.fixture.h"

namespace {
void require(bool condition, std::string_view message) {
    if (!condition) {
        throw std::runtime_error(std::string(message));
    }
}

void testLifecycleOrder() {
    service::observability::RuntimeDiagnostics metrics;
    service::assembly::ComponentLifecycle runtime(metrics);
    std::vector<std::string> calls;
    runtime.add({ .name = "database", .start = [&] {
                     calls.emplace_back("start-database");
                 },
                  .stop = [&] {
                      calls.emplace_back("stop-database");
                  } });
    runtime.add({ .name = "consumer", .dependencies = { "database" }, .start = [&] {
                     calls.emplace_back("start-consumer");
                 },
                  .stop = [&] {
                      calls.emplace_back("stop-consumer");
                  } });
    runtime.start();
    metrics.heartbeat(std::chrono::steady_clock::now());
    const auto health = metrics.health();
    require(health.get<"status">().view() == "ready", "runtime did not become ready");
    runtime.stop();
    const std::vector<std::string> expected{ "start-database", "start-consumer", "stop-consumer", "stop-database" };
    require(calls == expected, "runtime lifecycle order is incorrect");
}

void testLifecycleSealing() {
    service::observability::RuntimeDiagnostics metrics;
    service::assembly::ComponentLifecycle lifecycle(metrics);
    int stopped = 0;
    const auto rejectLateRegistration = [&] {
        try {
            lifecycle.add({ .name = "late", .start = [] {
                           },
                            .stop = [] {
                            } });
        } catch (const std::logic_error&) {
            return;
        }
        throw std::runtime_error("registration reopened after start");
    };
    lifecycle.add({ .name = "first", .start = rejectLateRegistration, .stop = [&] {
                       ++stopped;
                       lifecycle.stop();
                   } });
    lifecycle.start();
    rejectLateRegistration();
    lifecycle.stop();
    lifecycle.stop();
    rejectLateRegistration();
    require(stopped == 1, "shutdown must release each component exactly once");

    service::assembly::ComponentLifecycle interrupted(metrics);
    interrupted.add({ .name = "interrupt", .start = [&] {
                         interrupted.stop();
                     },
                      .stop = [&] {
                          ++stopped;
                      } });
    bool cancelled = false;
    try {
        interrupted.start();
    } catch (const std::runtime_error&) {
        cancelled = true;
    }
    require(cancelled && stopped == 2, "stop during startup did not roll back the admitted component");
}

void testLifecycleRollback() {
    service::observability::RuntimeDiagnostics metrics;
    service::assembly::ComponentLifecycle runtime(metrics);
    bool stopped = false;
    runtime.add({ .name = "first", .start = [] {
                 },
                  .stop = [&] {
                      stopped = true;
                  } });
    runtime.add({ .name = "broken", .dependencies = { "first" }, .start = [] {
                     throw std::runtime_error("expected");
                 },
                  .stop = [] {
                  } });
    runtime.add({ .name = "waiting", .dependencies = { "broken" }, .start = [] {
                     throw std::logic_error("dependent started after failure");
                 },
                  .stop = [] {
                      throw std::logic_error("unstarted dependent was stopped");
                  } });
    bool rejected = false;
    try {
        runtime.start();
    } catch (const std::runtime_error& error) {
        rejected = std::string_view(error.what()) == "expected";
    }
    require(rejected && stopped, "runtime did not propagate failure and roll back started components");
    metrics.heartbeat(std::chrono::steady_clock::now());
    const auto health = metrics.health();
    require(health.get<"status">().view() == "not_ready", "failed runtime reported ready");
    const auto& broken = health.get<"components">().at("broken");
    require(broken.get<"state">().view() == "failed" && broken.get<"detail">().view() == "expected", "startup failure lost its cause");
    require(health.get<"components">().at("waiting").get<"state">().view() == "stopped", "unstarted dependent was blamed for startup failure");
}

void testFailureDuringStartup() {
    using namespace service;
    observability::RuntimeDiagnostics metrics;
    assembly::ComponentLifecycle lifecycle(metrics);
    bool stopped = false;
    lifecycle.add({ .name = "projector", .start = [&] {
                       metrics.setComponentStatus("projector", observability::ComponentState::Failed, "lease lost");
                   },
                    .stop = [&] {
                        stopped = true;
                        throw std::runtime_error("secondary cleanup failure");
                    } });
    bool rejected = false;
    try {
        lifecycle.start();
    } catch (const std::runtime_error&) {
        rejected = true;
    }
    require(rejected && stopped, "failure during startup did not roll back the admitted component");
    metrics.heartbeat(std::chrono::steady_clock::now());
    const auto health = metrics.health();
    const auto& projector = health.get<"components">().at("projector");
    require(projector.get<"state">().view() == "failed" && projector.get<"detail">().view() == "lease lost", "rollback replaced the first failure");
}

void testOperationalAlerts() {
    service::observability::RuntimeDiagnostics metrics;
    metrics.identifyWorker(0);
    metrics.heartbeat(std::chrono::steady_clock::now());
    metrics.setComponentStatus("outbox", service::observability::ComponentState::Ready);
    require(metrics.setAlertState("outbox_dead_lettered", true, "value=1, threshold=1"), "activating an alert did not report a transition");
    const auto active = metrics.health();
    require(active.get<"status">().view() == "degraded", "active operational alert does not degrade health status");
    const auto text = service::observability::RuntimeDiagnostics::prometheus({ &metrics, 1 });
    require(text.find("iot_engine_alert_active{worker=\"0\",alert=\"outbox_dead_lettered\"} 1") != std::string::npos, "active operational alert is missing from metrics");
    require(metrics.setAlertState("outbox_dead_lettered", false, "value=0, threshold=1"), "clearing an alert did not report a transition");
    const auto cleared = metrics.health();
    require(cleared.get<"status">().view() == "ready" && active.get<"alerts">()->at("outbox_dead_lettered").get<"active">(), "clearing an alert failed to restore readiness or changed an earlier snapshot");
}

void testWorkerSupervision(const ruvia::web_worker_ref& worker) {
    using namespace service::infra;
    using namespace std::chrono_literals;
    for (const bool throws : { false, true }) {
        service::observability::RuntimeDiagnostics metrics;
        metrics.setComponentStatus("consumer", service::observability::ComponentState::Starting);
        std::promise<void> failed;
        auto failure = failed.get_future();
        WorkerTaskGroup<> tasks;
        ruvia::stop_source finish;
        tasks.start({ worker, [&metrics, &failed](std::string_view reason) {
                         metrics.setComponentStatus("consumer", service::observability::ComponentState::Failed, std::string(reason));
                         failed.set_value();
                     } },
                    [throws, trigger = finish.token()](ruvia::web_worker_context& context, StartupSignal& ready, ruvia::stop_token stop, std::size_t) -> ruvia::task<void> {
                        ruvia::stop_group cancelled({ stop, trigger });
                        ready.markReady();
                        (void)co_await ruvia::sleep_for(context.worker(), 1min, cancelled.token());
                        if (throws) {
                            throw std::runtime_error("consumer failed");
                        }
                    });
        metrics.heartbeat(std::chrono::steady_clock::now());
        require(metrics.markComponentReady("consumer"), "consumer failed during startup");
        const auto ready = metrics.health();
        require(ready.get<"status">().view() == "ready", "healthy Worker did not become ready");
        finish.request_stop();
        require(failure.wait_for(5s) == std::future_status::ready, "Worker failure was not reported");
        tasks.stop();
        require(!metrics.markComponentReady("consumer"), "late startup overwrote Worker failure");
        const auto health = metrics.health();
        require(health.get<"status">().view() == "not_ready", "failed Worker remained ready");
        require(health.get<"components">().at("consumer").get<"detail">().view().find(throws ? "threw" : "exited") != std::string_view::npos, "Worker exit reason was lost");
    }
    {
        WorkerTaskGroup<2> consumers;
        ruvia::stop_source fault;
        std::promise<void> siblingStopped;
        auto stopped = siblingStopped.get_future();
        std::vector<std::string> failures;
        consumers.start({ worker, [&failures](std::string_view reason) {
                             failures.emplace_back(reason);
                         } },
                        [&consumers, &siblingStopped, trigger = fault.token()](ruvia::web_worker_context& context, StartupSignal& ready, ruvia::stop_token stop, std::size_t index) -> ruvia::task<void> {
                            ready.markReady();
                            if (index == 0) {
                                ruvia::stop_group cancelled({ stop, trigger });
                                (void)co_await ruvia::sleep_for(context.worker(), 1min, cancelled.token());
                                if (!stop.stop_requested()) {
                                    consumers.fail("lease lost");
                                    consumers.fail("secondary fault");
                                }
                            } else {
                                (void)co_await ruvia::sleep_for(context.worker(), 1min, stop);
                                if (stop.stop_requested()) {
                                    siblingStopped.set_value();
                                }
                            }
                        });
        fault.request_stop();
        const auto result = stopped.wait_for(5s);
        consumers.stop();
        require(result == std::future_status::ready, "terminal failure did not cancel sibling tasks");
        require(failures == std::vector<std::string>{ "lease lost" }, "duplicate failure replaced the first cause");
    }
    WorkerTaskGroup<2> group;
    bool retired = false;
    bool unexpectedFailure = false;
    bool rejected = false;
    try {
        group.start({ worker, [&unexpectedFailure](std::string_view) {
                         unexpectedFailure = true;
                     } },
                    [&retired](ruvia::web_worker_context& context, StartupSignal& ready, ruvia::stop_token stop, std::size_t index) -> ruvia::task<void> {
                        if (index != 0) {
                            throw std::invalid_argument("second task rejected");
                        }
                        ready.markReady();
                        (void)co_await ruvia::sleep_for(context.worker(), 1min, stop);
                        retired = stop.stop_requested();
                    });
    } catch (const std::invalid_argument& e) {
        rejected = std::string_view(e.what()) == "second task rejected";
    }
    require(rejected && retired && !unexpectedFailure, "partial startup did not cancel and join the admitted task");
}

void testOnWorker() {
    auto& app = ruvia::app();
    const auto port = test::reservePort(asio::ip::address_v4::loopback(), true);
    app.disable_blocking_pool()
        .append_listener({ .address_ = "127.0.0.1", .service_ = ruvia::http_service{ .port_ = port } })
        .set_workers({ .worker_count_ = 1, .process_signal_handlers_ = ruvia::process_signal_handler_policy::external_owner })
        .use_worker_state<ruvia::stop_token>()
        .add_start_hook([&app] {
            testWorkerSupervision(app.worker_for("background"));
            app.request_stop();
        });
    app.run();
}

} // namespace

int main() {
    try {
        testLifecycleOrder();
        testLifecycleSealing();
        testLifecycleRollback();
        testFailureDuringStartup();
        testOperationalAlerts();
        testOnWorker();
        std::cout << "component lifecycle tests passed\n";
        return EXIT_SUCCESS;
    } catch (const std::exception& error) {
        std::cerr << "component lifecycle test failed: " << error.what() << '\n';
        return EXIT_FAILURE;
    }
}
