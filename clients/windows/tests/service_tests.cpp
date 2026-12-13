#include <atomic>
#include <chrono>
#include <deque>
#include <iostream>
#include <thread>

#include "../common/product.h"
#include "../service/vpn_connection_service.h"

using namespace iotvpn;
using namespace iotvpn::service;
using namespace std::chrono_literals;

namespace {
const std::string Edge = "11111111-1111-4111-8111-111111111111";
const std::string Other = "22222222-2222-4222-8222-222222222222";
const std::string PeerTwo = "33333333-3333-4333-8333-333333333333";
const std::string Key = "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=";
const std::string KeyTwo = "AgEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=";

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

Json loginResponse(std::string token = "access", std::string refresh = "refresh") {
    return { { "token", token }, { "refresh_token", refresh }, { "user", { { "id", "account" }, { "username", "alice" } } } };
}

Json config(std::string route = "172.16.0.0/16", int revision = 1) {
    return { { "peerId", Edge }, { "publicKey", Key }, { "assignedIpv4", "100.96.0.2" }, { "hubPublicKey", Key }, { "hubEndpoint", "vpn.example" }, { "hubListenPort", 51820 }, { "mtu", 1420 }, { "persistentKeepalive", 25 }, { "edgeNodeIds", { Edge } }, { "allowedRoutes", { "100.96.0.1/32", route, "100.96.0.3/32" } }, { "edgeAddresses", { "100.96.0.3" } }, { "configRevision", revision } };
}

Json initialState(bool peer = true) {
    Json state{ { "session", { { "serverUrl", PlatformUrl }, { "userId", "account" }, { "username", "alice" }, { "token", "access" }, { "refreshToken", "refresh" } } } };
    if (peer) {
        state["peerId"] = Edge;
        state["publicKey"] = Key;
        state["privateKey"] = Key;
        state["edgeNodeIds"] = { Edge };
    }
    return state;
}

struct Store final : IClientStateStore {
    Json state = Json::object();
    bool failLoad = false, failSave = false;
    int saveCount = 0;

    Json load() override {
        if (failLoad) {
            throw std::runtime_error("corrupt DPAPI state");
        }
        return state;
    }

    void save(const Json& value) override {
        ++saveCount;
        if (failSave) {
            throw std::runtime_error("disk full");
        }
        state = value;
    }
};

struct TunnelLog {
    std::atomic<bool> on{ false };
    std::atomic<int> applies{ 0 }, stops{ 0 }, keys{ 0 };
    std::function<bool(std::stop_token)> readiness;
};

struct FakeTunnel final : WireGuardTunnel {
    std::shared_ptr<TunnelLog> log;

    explicit FakeTunnel(std::shared_ptr<TunnelLog> value) : log(std::move(value)) {}

    std::pair<std::string, std::string> generateKeys() override { return ++log->keys == 1 ? std::pair{ Key, Key } : std::pair{ KeyTwo, KeyTwo }; }

    bool running() override { return log->on; }
    bool waitForEdges(const std::string& source, const std::vector<std::string>& edges, std::stop_token stop) const override {
        require(source == "100.96.0.2" && edges == std::vector<std::string>{ "100.96.0.3" }, "unexpected probe route");
        return log->readiness ? log->readiness(stop) : true;
    }

    void stop() override {
        log->on = false;
        ++log->stops;
    }

    void apply(const Json& value, const std::string& privateKey) override {
        validateTunnelConfig(value, privateKey);
        log->on = true;
        ++log->applies;
    }
};

struct Api final : IPlatformVpnApi {
    std::atomic<int> closedSessions{ 0 };

    void closeSession() noexcept override { ++closedSessions; }

    std::atomic<int> loginCalls{ 0 }, refreshCalls{ 0 }, logoutCalls{ 0 }, deviceCalls{ 0 }, removeCalls{ 0 }, applyCalls{ 0 }, postCalls{ 0 };
    bool firstDeviceExpired = false, logoutFails = false, removeFails = false, losePostResponse = false, enrollmentAlreadyRevoked = false, enrollmentNetworkUnavailable = false, enrollmentInvalidEdge = false, peerUnavailable = false;
    bool configUnavailable = false;
    int removeFailures = 0;
    Json loginData = loginResponse(), refreshedData = loginResponse("new-access", "new-refresh"), current = ::config();
    Json lastApply;
    std::string lastPeer, lastAccess, lastRefresh;
    std::string registeredPublicKey, registeredPeer;
    std::vector<std::string> removedPeers;
    std::function<void()> beforeRemove;
    std::function<void(std::stop_token)> beforeDevices, beforeRefresh;
    std::function<void(const std::function<void(const Json&)>&, std::stop_token)> watch;

    Json login(std::string_view, std::string_view, std::stop_token) override {
        ++loginCalls;
        return loginData;
    }

    Json refresh(std::string_view token, std::stop_token stop) override {
        ++refreshCalls;
        lastRefresh = token;
        if (beforeRefresh) {
            beforeRefresh(stop);
        }
        return refreshedData;
    }

    void logout(std::string_view token, std::stop_token) override {
        ++logoutCalls;
        lastAccess = token;
        if (logoutFails) {
            throw PlatformHttpError("platform offline", 503);
        }
    }

    Json devices(std::string_view token, std::stop_token stop) override {
        lastAccess = token;
        if (++deviceCalls == 1 && firstDeviceExpired) {
            throw PlatformHttpError("expired", 401, 11005);
        }
        if (beforeDevices) {
            beforeDevices(stop);
        }
        return Json::array({ { { "id", Edge } } });
    }

    Json apply(std::string_view, std::string_view peer, const Json& body, std::stop_token) override {
        ++applyCalls;
        lastPeer = peer;
        lastApply = body;
        Json result = current;
        if (peer.empty()) {
            ++postCalls;
            if (enrollmentNetworkUnavailable) {
                throw PlatformHttpError("network unavailable", 404);
            }
            if (enrollmentInvalidEdge) {
                throw PlatformHttpError("invalid edge selection", 400, 21001);
            }
            if (enrollmentAlreadyRevoked) {
                enrollmentAlreadyRevoked = false;
                throw PlatformHttpError("enrollment already revoked", 410, 21009);
            }
            const auto publicKey = body.at("publicKey").get<std::string>();
            if (registeredPublicKey != publicKey || registeredPeer.empty()) {
                registeredPublicKey = publicKey;
                registeredPeer = PeerTwo;
            }
            result["peerId"] = registeredPeer;
            result["publicKey"] = registeredPublicKey;
        } else {
            if (peerUnavailable) {
                peerUnavailable = false;
                throw PlatformHttpError("peer reclaimed", 404, 21004);
            }
            result["peerId"] = std::string(peer);
            result["publicKey"] = Json(Key);
        }
        result["edgeNodeIds"] = body.at("edgeNodeIds");
        if (body.at("edgeNodeIds").empty()) {
            result["allowedRoutes"] = Json::array();
            result["edgeAddresses"] = Json::array();
        }
        if (peer.empty() && losePostResponse) {
            losePostResponse = false;
            throw std::runtime_error("response lost after registration");
        }
        return result;
    }

    Json config(std::string_view, std::string_view, std::stop_token) override {
        if (configUnavailable) throw PlatformHttpError("platform offline", 503);
        if (peerUnavailable) {
            peerUnavailable = false;
            throw PlatformHttpError("peer reclaimed", 404, 21004);
        }
        return current;
    }

    void remove(std::string_view, std::string_view peer, std::stop_token) override {
        ++removeCalls;
        removedPeers.emplace_back(peer);
        if (beforeRemove) {
            beforeRemove();
        }
        if (removeFailures > 0) {
            --removeFailures;
            throw PlatformHttpError("platform offline", 503);
        }
        if (removeFails) {
            throw PlatformHttpError("platform offline", 503);
        }
    }

    void watchConfig(std::string_view, std::string_view, const std::function<void(const Json&)>& receive, std::stop_token stop) override {
        if (watch) {
            watch(receive, stop);
        }
    }
};

struct Fixture {
    std::shared_ptr<Store> store = std::make_shared<Store>();
    std::shared_ptr<Api> api = std::make_shared<Api>();
    std::shared_ptr<TunnelLog> tunnel = std::make_shared<TunnelLog>();
    std::unique_ptr<VpnConnectionService> connectionService;

    explicit Fixture(Json state = initialState(), RetryTiming retryTiming = {}) {
        if (state.contains("publicKey")) {
            tunnel->keys = 1;
        }
        store->state = std::move(state);
        connectionService = std::make_unique<VpnConnectionService>(store, api, std::make_unique<FakeTunnel>(tunnel), retryTiming);
    }

    Json command(const char* name) { return connectionService->executeCommand({ { "command", name } }); }

    std::jthread start() {
        return std::jthread([this](std::stop_token stop) {
            connectionService->run(stop);
        });
    }
};

void waitFor(const std::function<bool()>& condition) {
    const auto deadline = std::chrono::steady_clock::now() + 3s;
    while (!condition()) {
        if (std::chrono::steady_clock::now() >= deadline) {
            throw std::runtime_error("timed out waiting for test event");
        }
        std::this_thread::sleep_for(2ms);
    }
}

void holdUntilCancelled(std::stop_token stop) {
    std::mutex mutex;
    std::condition_variable_any condition;
    std::unique_lock lock(mutex);
    condition.wait(lock, stop, [] {
        return false;
    });
}

int passedTestCount = 0, failedTestCount = 0;

template <class Test>
void test(const char* name, Test body) {
    try {
        body();
        ++passedTestCount;
        std::cout << "PASS " << name << '\n';
    } catch (const std::exception& error) {
        ++failedTestCount;
        std::cerr << "FAIL " << name << ": " << error.what() << '\n';
    }
}
} // namespace

int main(int argc, char** argv) {
    if (argc == 2 && std::string_view(argv[1]) == "--retry-boundary") {
        test("flapping SSE exhausts retries and manual sync resumes without polling", [] {
            auto state = initialState();
            state["connectRequested"] = true;
            Fixture fixture(state, { std::chrono::milliseconds(5), std::chrono::milliseconds(20), std::chrono::milliseconds(50) });
            std::atomic<int> attempts{ 0 };
            std::atomic<bool> recover{ false };
            fixture.api->watch = [&](const auto& receive, std::stop_token stop) {
                ++attempts;
                receive(config());
                if (recover) {
                    holdUntilCancelled(stop);
                } else {
                    throw std::runtime_error("fixture connection dropped after initial snapshot");
                }
            };
            std::jthread worker([&](std::stop_token stop) {
                fixture.connectionService->run(stop);
            });
            const auto deadline = std::chrono::steady_clock::now() + 5s;
            while (fixture.connectionService->status().state != "Error") {
                require(std::chrono::steady_clock::now() < deadline, "retry limit was not reached");
                std::this_thread::sleep_for(5ms);
            }
            require(attempts == 9 && !fixture.tunnel->on, "exhausted subscription retained tunnel or wrong retry count");
            std::this_thread::sleep_for(150ms);
            require(attempts == 9 && fixture.api->deviceCalls == 0, "exhausted subscription retried or polled");
            recover = true;
            require(fixture.command("sync").value("success", false), "manual sync failed");
            waitFor([&] {
                return attempts == 10 && fixture.connectionService->status().state == "Connected";
            });
            worker.request_stop();
            worker.join();
        });
        return failedTestCount ? 1 : 0;
    }
    test("fixed origin and prior-origin state", [] {
        Fixture fixture;
        const auto response = fixture.connectionService->executeCommand({ { "command", "login" }, { "serverUrl", "https://foreign.test" }, { "username", "alice" }, { "password", "secret" } });
        require(!response.value("success", true) && fixture.api->loginCalls == 0, "foreign credentials reached transport");
        auto state = initialState();
        state["session"]["serverUrl"] = "https://foreign.test";
        Fixture migrated(state);
        require(migrated.store->state.empty(), "foreign-origin state retained");
    });
    test("idle restart verifies and renews once before reporting authenticated", [] {
        auto state = initialState(false);
        state["edgeNodeIds"] = { Edge };
        Fixture fixture(state);
        require(fixture.command("status")["status"]["state"] == "Disconnected" && fixture.api->deviceCalls == 0, "cached login was trusted or constructor blocked on the platform");
        fixture.api->firstDeviceExpired = true;
        auto worker = fixture.start();
        waitFor([&] { return fixture.connectionService->status().state == "Authenticated"; });
        const auto snapshot = fixture.command("status").at("status");
        require(!snapshot.at("vpnEnabled").get<bool>() && !fixture.tunnel->on && snapshot["edgeNodeIds"] == state["edgeNodeIds"], "session check changed the saved VPN intent");
        require(fixture.api->deviceCalls == 2 && fixture.api->refreshCalls == 1 && fixture.api->lastAccess == "new-access" &&
            fixture.store->state["session"]["refreshToken"] == "new-refresh", "idle restore did not rotate and verify the session");
        require(fixture.command("devices").value("success", false) && fixture.api->deviceCalls == 3, "later GUI used a stale startup device list");
    });
    test("invalid idle session requires login and never refreshes or re-enrolls", [] {
        Fixture fixture;
        fixture.api->beforeDevices = [](std::stop_token) {
            throw PlatformHttpError("session revoked", 401, 11006);
        };
        auto worker = fixture.start();
        waitFor([&] { return fixture.connectionService->status().state == "AuthorizationRequired"; });
        worker.request_stop();
        worker.join();
        require(fixture.api->refreshCalls == 0 && fixture.api->deviceCalls == 1 && fixture.api->postCalls == 0 &&
            fixture.store->state["authenticationRequired"] == true && !fixture.store->state.contains("peerId") &&
            fixture.store->state["pendingRevocations"][0]["peerId"] == Edge && fixture.store->state["edgeNodeIds"] == Json::array({ Edge }), "revoked session was retried or lost pending cleanup");
        Fixture restarted(fixture.store->state);
        auto next = restarted.start();
        require(restarted.connectionService->status().state == "AuthorizationRequired" &&
            !restarted.command("devices").value("success", true) && restarted.api->deviceCalls == 0, "persisted revocation was bypassed");
    });
    test("idle restore rejects rotated account mismatch and expired refresh", [] {
        for (bool mismatch : { true, false }) {
            Fixture fixture(initialState(false));
            fixture.api->firstDeviceExpired = true;
            if (mismatch) {
                fixture.api->refreshedData["user"]["id"] = "different";
            } else {
                fixture.api->beforeRefresh = [](std::stop_token) {
                    throw PlatformHttpError("refresh expired", 401, 11006);
                };
            }
            auto worker = fixture.start();
            waitFor([&] { return fixture.connectionService->status().state == "AuthorizationRequired"; });
            worker.request_stop();
            worker.join();
            require(fixture.api->deviceCalls == 1 && fixture.api->refreshCalls == 1 && fixture.store->state["session"]["userId"] == "account" &&
                fixture.store->state["authenticationRequired"] == true, "rejected refresh resumed the prior session or crossed accounts");
        }
    });
    test("failed idle check keeps configuration until manual recovery", [] {
        auto state = initialState();
        state["lastConfig"] = config();
        Fixture fixture(state);
        fixture.api->beforeDevices = [&](std::stop_token) {
            if (fixture.api->deviceCalls == 1) {
                throw PlatformHttpError("devices unavailable", 404);
            }
        };
        auto worker = fixture.start();
        waitFor([&] { return fixture.connectionService->status().state == "Error"; });
        require(fixture.command("status")["status"]["error"] == "devices unavailable" && fixture.store->state == state && !fixture.tunnel->on, "device outage revoked the peer or destroyed saved configuration");
        auto response = fixture.command("devices");
        require(response.value("success", false) && response["status"]["state"] == "Authenticated" && response["status"]["error"] == "" &&
            fixture.api->deviceCalls == 2 && fixture.api->refreshCalls == 0, "manual device request did not resolve the one-shot failure");
    });
    test("logout cancels pending validation and ignores a late rejection", [] {
        Fixture fixture(initialState(false));
        fixture.api->beforeDevices = [](std::stop_token stop) {
            holdUntilCancelled(stop);
            throw PlatformHttpError("stale rejection", 401, 11006);
        };
        auto worker = fixture.start();
        waitFor([&] { return fixture.api->deviceCalls == 1; });
        require(fixture.command("status")["status"]["state"] == "Disconnected", "blocked validation exposed a logged-in session");
        const auto result = fixture.command("logout");
        worker.request_stop();
        worker.join();
        require(result.value("success", false) && fixture.connectionService->status().state == "LoggedOut" &&
            fixture.store->state.empty() && fixture.api->refreshCalls == 0, "late validation overwrote logout");
    });
    test("service cancellation during idle token rotation cannot publish success", [] {
        const auto state = initialState(false);
        Fixture fixture(state);
        fixture.api->firstDeviceExpired = true;
        fixture.api->beforeRefresh = holdUntilCancelled;
        auto worker = fixture.start();
        waitFor([&] { return fixture.api->refreshCalls == 1; });
        worker.request_stop();
        worker.join();
        require(fixture.store->state == state && fixture.api->deviceCalls == 1 && fixture.connectionService->status().state != "Authenticated", "cancelled refresh saved or retried a session");
    });
    test("login and actual expired-token refresh", [] {
        Fixture fixture(Json::object());
        require(fixture.connectionService->executeCommand({ { "command", "login" }, { "username", "alice" }, { "password", "secret" } }).value("success", false), "login failed");
        fixture.api->firstDeviceExpired = true;
        require(fixture.command("devices").value("success", false), "refresh request failed");
        require(fixture.api->refreshCalls == 1 && fixture.api->deviceCalls == 2 && fixture.api->lastRefresh == "refresh" && fixture.api->lastAccess == "new-access", "token retry contract incorrect");
        require(fixture.store->state["session"]["refreshToken"] == "new-refresh", "rotated refresh token not saved");
    });
    test("first selection registers public key without private key", [] {
        Fixture fixture(initialState(false));
        require(fixture.connectionService->executeCommand({ { "command", "apply" }, { "edgeNodeIds", { Edge } } }).value("success", false), "first selection failed");
        require(fixture.api->lastPeer.empty() && fixture.api->lastApply["publicKey"] == Key && !fixture.api->lastApply.contains("privateKey"), "POST body leaks key or uses existing peer");
        require(fixture.tunnel->keys == 1 && fixture.tunnel->on, "local keys and connection missing");
    });
    test("VPN off saves selection without enrollment and connect uses current selection", [] {
        Fixture fixture(initialState(false));
        require(fixture.connectionService->executeCommand({ { "command", "apply" }, { "edgeNodeIds", { Edge } }, { "vpnEnabled", false } }).value("success", false), "saving disconnected selection failed");
        require(fixture.tunnel->keys == 0 && !fixture.tunnel->on && fixture.api->lastApply.empty(), "disabled VPN enrolled or started a tunnel");
        require(fixture.store->state["edgeNodeIds"] == Json::array({ Edge }) && !fixture.connectionService->status().vpnEnabled, "disconnected selection or switch lost");
        require(fixture.connectionService->executeCommand({ { "command", "connect" }, { "edgeNodeIds", { Edge } } }).value("success", false), "VPN enable failed");
        require(fixture.tunnel->on && fixture.connectionService->status().vpnEnabled, "VPN enable did not start tunnel");
        require(fixture.command("disconnect").value("success", false), "VPN disable failed");
        require(!fixture.tunnel->on && !fixture.connectionService->status().vpnEnabled && fixture.store->state["edgeNodeIds"] == Json::array({ Edge }), "VPN disable lost selection or retained tunnel");
    });
    test("existing selection uses peer and empty selection stops", [] {
        Fixture fixture;
        require(fixture.connectionService->executeCommand({ { "command", "apply" }, { "edgeNodeIds", { Edge } } }).value("success", false), "selection failed");
        require(fixture.api->lastPeer == Edge && !fixture.api->lastApply.contains("publicKey"), "existing selection did not use PATCH contract");
        fixture.api->beforeRemove = [&] {
            require(!fixture.tunnel->on, "DELETE happened before tunnel stop");
        };
        require(fixture.connectionService->executeCommand({ { "command", "apply" }, { "edgeNodeIds", Json::array() } }).value("success", false), "empty selection failed");
        require(!fixture.tunnel->on && !fixture.store->state["connectRequested"].get<bool>() && fixture.api->removeCalls == 1 && !fixture.store->state.contains("peerId") && !fixture.store->state.contains("privateKey") && fixture.store->state["edgeNodeIds"].empty(), "clearing selection did not release the peer");
    });
    test("disconnect sync and reconnect", [] {
        Fixture fixture;
        require(fixture.command("connect").value("success", false) && fixture.tunnel->on, "connect failed");
        require(fixture.command("disconnect").value("success", false) && !fixture.tunnel->on && fixture.api->removeCalls == 1, "disconnect failed");
        require(!fixture.store->state.contains("peerId") && fixture.store->state.contains("session") && fixture.store->state["edgeNodeIds"].size() == 1, "disconnect did not preserve the session and selection");
        fixture.api->current = config("172.17.0.0/16", 2);
        require(!fixture.command("sync").value("success", true) && !fixture.tunnel->on, "sync bypassed peer registration");
        require(fixture.command("connect").value("success", false) && fixture.tunnel->applies == 2 && fixture.api->postCalls == 1 && fixture.api->lastPeer.empty() && fixture.api->lastApply["publicKey"] == KeyTwo && fixture.store->state["peerId"] == PeerTwo, "reconnect did not register a fresh key and peer");
    });
    test("disconnect failure retains identity and reconnect retries revoke", [] {
        Fixture fixture;
        require(fixture.command("connect").value("success", false), "setup connect");
        fixture.api->removeFailures = 1;
        const auto failed = fixture.command("disconnect");
        require(!failed.value("success", true) && !fixture.tunnel->on && fixture.store->state["peerId"] == Edge && fixture.store->state["pendingRevocations"].size() == 1, "failed disconnect lost the pending peer");
        require(fixture.command("connect").value("success", false) && fixture.api->removeCalls == 2 && fixture.api->postCalls == 1 && fixture.store->state["peerId"] == PeerTwo && !fixture.store->state.contains("pendingRevocations") && fixture.api->lastApply["publicKey"] == KeyTwo, "reconnect did not retry revoke before registering");
    });
    test("logout clears local state on platform failure", [] {
        Fixture fixture;
        require(fixture.command("connect").value("success", false), "setup connect");
        fixture.api->removeFails = true;
        fixture.api->logoutFails = true;
        const auto result = fixture.command("logout");
        require(fixture.api->logoutCalls == 1 && fixture.api->closedSessions == 1, "logout retained the authenticated platform connection");
        require(result.value("success", false) && result.contains("message") && fixture.store->state.empty() == false && !fixture.store->state.contains("session") && !fixture.store->state.contains("peerId") && fixture.store->state["pendingRevocations"].size() == 1 && !fixture.tunnel->on, "logout lost the pending revoke");
    });
    test("logout revokes active session on platform", [] {
        Fixture fixture;
        require(fixture.command("connect").value("success", false), "setup connect");
        const auto result = fixture.command("logout");
        require(fixture.api->logoutCalls == 1 && fixture.api->closedSessions == 1 && result.value("success", false) && !fixture.store->state.contains("session"), "online logout did not revoke server session");
    });
    test("account switch keeps an old account pending revoke", [] {
        Fixture fixture;
        require(fixture.command("connect").value("success", false), "setup connect");
        fixture.api->removeFailures = 1;
        fixture.api->loginData["user"]["id"] = "second-account";
        const auto result = fixture.connectionService->executeCommand({ { "command", "login" }, { "username", "bob" }, { "password", "secret" } });
        require(!result.value("success", true) && fixture.store->state["session"]["userId"] == "account" && fixture.store->state["peerId"] == Edge && fixture.store->state["pendingRevocations"].size() == 1 && !fixture.tunnel->on, "account switch crossed an uncleared peer");
        fixture.api->removeFailures = 0;
        const auto retried = fixture.connectionService->executeCommand({ { "command", "login" }, { "username", "bob" }, { "password", "secret" } });
        require(retried.value("success", false) && fixture.store->state["session"]["userId"] == "second-account" && !fixture.store->state.contains("peerId") && !fixture.store->state.contains("pendingRevocations"), "account switch did not complete after revoke retry");
    });
    test("lost registration response reuses the same enrollment key", [] {
        Fixture fixture(initialState(false));
        fixture.api->losePostResponse = true;
        const auto failed = fixture.connectionService->executeCommand({ { "command", "apply" }, { "edgeNodeIds", { Edge } } });
        require(!failed.value("success", true) && fixture.tunnel->keys == 1 && !fixture.store->state.contains("peerId") && fixture.store->state["pendingEnrollment"]["publicKey"] == Key && fixture.store->state["pendingEnrollment"]["edgeNodeIds"] == Json::array({ Edge }), "lost registration response did not persist the enrollment request");
        const auto retry = fixture.connectionService->executeCommand({ { "command", "apply" }, { "edgeNodeIds", { Edge } } });
        require(retry.value("success", false) && fixture.api->postCalls == 2 && fixture.tunnel->keys == 1 && fixture.api->lastApply["publicKey"] == Key && fixture.store->state["peerId"] == PeerTwo && !fixture.store->state.contains("pendingEnrollment"), "lost registration response generated a new key");
    });
    test("already revoked enrollment is replaced after the explicit server result", [] {
        Fixture fixture(initialState(false));
        fixture.api->losePostResponse = true;
        require(!fixture.connectionService->executeCommand({ { "command", "apply" }, { "edgeNodeIds", { Edge } } }).value("success", true), "setup lost POST did not fail");
        fixture.api->enrollmentAlreadyRevoked = true;
        const auto retry = fixture.connectionService->executeCommand({ { "command", "apply" }, { "edgeNodeIds", { Edge } } });
        require(retry.value("success", false) && fixture.api->postCalls == 3 && fixture.tunnel->keys == 2 && fixture.api->lastApply["publicKey"] == KeyTwo && fixture.store->state["peerId"] == PeerTwo && !fixture.store->state.contains("pendingEnrollment"), "explicit revoked enrollment was not replaced");
    });
    test("network failure never clears an unconfirmed enrollment", [] {
        Fixture fixture(initialState(false));
        fixture.api->losePostResponse = true;
        require(!fixture.connectionService->executeCommand({ { "command", "apply" }, { "edgeNodeIds", { Edge } } }).value("success", true), "setup lost POST did not fail");
        fixture.api->enrollmentNetworkUnavailable = true;
        const auto failed = fixture.connectionService->executeCommand({ { "command", "apply" }, { "edgeNodeIds", { Edge } } });
        require(!failed.value("success", true) && fixture.tunnel->keys == 1 && fixture.store->state["pendingEnrollment"]["publicKey"] == Key, "network failure discarded the pending enrollment");
        fixture.api->enrollmentNetworkUnavailable = false;
        const auto retry = fixture.connectionService->executeCommand({ { "command", "apply" }, { "edgeNodeIds", { Edge } } });
        require(retry.value("success", false) && fixture.tunnel->keys == 1 && fixture.api->postCalls == 3 && fixture.store->state["peerId"] == PeerTwo && !fixture.store->state.contains("pendingEnrollment"), "enrollment did not retry after network recovery");
    });
    test("release intent survives restart after enrollment recovery", [] {
        Fixture fixture(initialState(false));
        fixture.api->losePostResponse = true;
        require(!fixture.connectionService->executeCommand({ { "command", "apply" }, { "edgeNodeIds", { Edge } } }).value("success", true), "setup lost POST did not fail");
        fixture.api->beforeRemove = [] {
            throw std::runtime_error("simulated process interruption");
        };
        const auto failed = fixture.command("disconnect");
        require(!failed.value("success", true) && fixture.store->state["pendingRevocations"].size() == 1 && !fixture.store->state.contains("pendingEnrollment") && fixture.store->state["peerId"] == PeerTwo, "recovered enrollment did not persist release intent");
        fixture.connectionService.reset();
        fixture.api->beforeRemove = {};
        fixture.connectionService = std::make_unique<VpnConnectionService>(fixture.store, fixture.api, std::make_unique<FakeTunnel>(fixture.tunnel));
        require(fixture.command("connect").value("success", false) && fixture.api->removeCalls == 2 && fixture.api->postCalls == 3 && fixture.tunnel->keys == 2 && fixture.store->state["peerId"] == PeerTwo && !fixture.store->state.contains("pendingRevocations"), "restart lost the release intent");
    });
    test("selection change and empty selection resolve an unconfirmed registration first", [] {
        Fixture fixture(initialState(false));
        fixture.api->losePostResponse = true;
        require(!fixture.connectionService->executeCommand({ { "command", "apply" }, { "edgeNodeIds", { Edge } } }).value("success", true), "setup lost POST did not fail");
        const auto changed = fixture.connectionService->executeCommand({ { "command", "apply" }, { "edgeNodeIds", { Other } } });
        require(changed.value("success", false) && fixture.api->postCalls == 3 && fixture.api->removeCalls == 1 && fixture.tunnel->keys == 2 && fixture.api->lastApply["publicKey"] == KeyTwo && fixture.store->state["edgeNodeIds"] == Json::array({ Other }), "selection change abandoned the unconfirmed registration");
        const auto cleared = fixture.connectionService->executeCommand({ { "command", "apply" }, { "edgeNodeIds", Json::array() } });
        require(cleared.value("success", false) && fixture.api->removeCalls == 2 && !fixture.store->state.contains("peerId") && !fixture.store->state.contains("pendingEnrollment") && !fixture.store->state.contains("privateKey") && fixture.store->state["edgeNodeIds"].empty(), "empty selection did not release the replacement peer");
    });
    test("offline logout preserves pending enrollment for re-login", [] {
        Fixture fixture(initialState(false));
        fixture.api->losePostResponse = true;
        require(!fixture.connectionService->executeCommand({ { "command", "apply" }, { "edgeNodeIds", { Edge } } }).value("success", true), "setup lost POST did not fail");
        fixture.api->losePostResponse = true;
        const auto loggedOut = fixture.command("logout");
        require(loggedOut.value("success", false) && fixture.store->state["pendingEnrollment"]["userId"] == "account" && fixture.store->state.contains("publicKey") && fixture.store->state.contains("privateKey") && !fixture.store->state.contains("session"), "logout discarded the unconfirmed enrollment");
        fixture.api->losePostResponse = true;
        const auto blocked = fixture.connectionService->executeCommand({ { "command", "login" }, { "username", "alice" }, { "password", "secret" } });
        require(!blocked.value("success", true) && fixture.store->state["session"]["userId"] == "account" && fixture.store->state.contains("pendingEnrollment"), "offline re-login discarded pending enrollment");
        fixture.api->losePostResponse = false;
        const auto retried = fixture.connectionService->executeCommand({ { "command", "login" }, { "username", "alice" }, { "password", "secret" } });
        require(retried.value("success", false) && fixture.api->postCalls == 4 && !fixture.store->state.contains("pendingEnrollment") && !fixture.store->state.contains("pendingRevocations"), "re-login did not recover and release pending enrollment");
    });
    test("cross-account login revokes previous peer", [] {
        Fixture fixture;
        fixture.command("connect");
        fixture.api->loginData["user"]["id"] = "second-account";
        const auto result = fixture.connectionService->executeCommand({ { "command", "login" }, { "username", "bob" }, { "password", "secret" } });
        require(result.value("success", false) && fixture.api->removeCalls == 1 && !fixture.store->state.contains("privateKey") && !fixture.tunnel->on, "account state crossed login boundary");
    });
    test("effective configuration ignores revision and route ordering", [] {
        auto previous = config();
        auto same = config("172.16.0.0/16", 2);
        std::reverse(same["allowedRoutes"].begin(), same["allowedRoutes"].end());
        require(VpnConnectionService::equivalentConfig(previous, same), "revision caused effective change");
        require(!VpnConnectionService::equivalentConfig(previous, config("172.17.0.0/16")), "route change ignored");
    });
    test("consecutive pushed configurations apply only effective changes", [] {
        auto state = initialState();
        state["connectRequested"] = true;
        Fixture fixture(state);
        fixture.api->watch = [](const auto& receive, std::stop_token stop) {
            receive(config());
            receive(config("172.16.0.0/16", 2));
            receive(config("172.17.0.0/16", 3));
            holdUntilCancelled(stop);
        };
        std::jthread worker([&](std::stop_token stop) {
            fixture.connectionService->run(stop);
        });
        waitFor([&] {
            return fixture.tunnel->applies == 2;
        });
        worker.request_stop();
        worker.join();
        require(fixture.tunnel->applies == 2, "unnecessary tunnel restart on revision change");
        require(fixture.api->deviceCalls == 0 && fixture.api->refreshCalls == 0, "enabled VPN did not reuse its configuration subscription for recovery");
    });
    test("stale stream event cannot reconnect after disconnect", [] {
        auto state = initialState();
        state["connectRequested"] = true;
        Fixture fixture(state);
        std::atomic<bool> release{ false }, delivered{ false };
        fixture.api->watch = [&](const auto& receive, std::stop_token) {
            receive(config());
            const auto deadline = std::chrono::steady_clock::now() + 2s;
            while (!release && std::chrono::steady_clock::now() < deadline) {
                std::this_thread::sleep_for(2ms);
            }
            if (release) {
                receive(config("172.17.0.0/16", 2));
                delivered = true;
            }
        };
        std::jthread worker([&](std::stop_token stop) {
            fixture.connectionService->run(stop);
        });
        waitFor([&] {
            return fixture.tunnel->applies == 1;
        });
        require(fixture.command("disconnect").value("success", false), "disconnect failed");
        release = true;
        waitFor([&] {
            return delivered.load();
        });
        worker.request_stop();
        worker.join();
        require(!fixture.tunnel->on && fixture.tunnel->applies == 1, "stale callback restarted tunnel");
    });
    test("permission revocation stops a live stream", [] {
        auto state = initialState();
        state["connectRequested"] = true;
        Fixture fixture(state);
        fixture.api->watch = [](const auto& receive, std::stop_token) {
            receive(config());
            throw PlatformHttpError("permission removed", 403, 11007);
        };
        std::jthread worker([&](std::stop_token stop) {
            fixture.connectionService->run(stop);
        });
        waitFor([&] {
            return fixture.connectionService->status().state == "AuthorizationRequired";
        });
        worker.request_stop();
        worker.join();
        require(!fixture.tunnel->on && fixture.tunnel->applies == 1, "revoked tunnel remained active");
    });
    test("repeated token expirations across long-running stream snapshots refresh every cycle", [] {
        auto state = initialState();
        state["connectRequested"] = true;
        Fixture fixture(state);
        std::atomic<int> streams{ 0 };
        fixture.api->watch = [&](const auto& receive, std::stop_token stop) {
            const int attempt = ++streams;
            receive(config("172.16.0.0/16", attempt));
            if (attempt == 1) {
                fixture.api->refreshedData = loginResponse("access-two", "refresh-two");
                throw PlatformHttpError("first token expired", 401, 11005);
            }
            if (attempt == 2) {
                fixture.api->refreshedData = loginResponse("access-three", "refresh-three");
                throw PlatformHttpError("second token expired", 401, 11005);
            }
            holdUntilCancelled(stop);
        };
        std::jthread worker([&](std::stop_token stop) {
            fixture.connectionService->run(stop);
        });
        waitFor([&] {
            return streams == 3 && fixture.connectionService->status().state == "Connected";
        });
        worker.request_stop();
        worker.join();
        require(fixture.api->refreshCalls == 2 && fixture.store->state["session"]["token"] == "access-three" && fixture.tunnel->on, "second token expiration did not refresh");
    });
    test("adapter startup waits for an Edge reply and disconnect discards a late reply", [] {
        Fixture fixture;
        std::atomic<bool> probing{ false };
        fixture.tunnel->readiness = [&](std::stop_token stop) {
            probing = true;
            holdUntilCancelled(stop);
            return true;
        };
        fixture.api->watch = [](const auto& receive, std::stop_token stop) {
            receive(config());
            holdUntilCancelled(stop);
        };
        const auto started = fixture.command("connect");
        require(started.at("status").at("state") == "Connecting" && fixture.tunnel->on, "reported success before the lease opened");
        auto worker = fixture.start();
        waitFor([&] { return probing.load(); });
        require(fixture.connectionService->status().state == "Connecting", "local adapter was enough for readiness");
        require(fixture.command("disconnect").at("success").get<bool>(), "disconnect failed");
        worker.request_stop();
        worker.join();
        require(!fixture.tunnel->on && fixture.connectionService->status().state == "Disconnected", "late reply restored a disconnected tunnel");
    });
    test("repeating connect and apply preserves the in-flight and confirmed Edge lease", [] {
        Fixture fixture;
        std::stop_source reply, dropped;
        std::atomic<int> probes{ 0 };
        fixture.tunnel->readiness = [&](std::stop_token stop) {
            std::stop_callback cancel(stop, [&] { reply.request_stop(); });
            ++probes;
            holdUntilCancelled(reply.get_token());
            return true;
        };
        fixture.api->watch = [&](const auto& receive, std::stop_token stop) {
            std::stop_callback cancel(stop, [&] { dropped.request_stop(); });
            receive(config());
            holdUntilCancelled(stop);
        };
        require(fixture.command("connect").value("success", false), "initial connection failed");
        auto worker = fixture.start();
        waitFor([&] { return probes > 0; });
        const auto apply = [&](const char* command) {
            return fixture.connectionService->executeCommand({ { "command", command }, { "edgeNodeIds", { Edge, Edge } } });
        };
        require(apply("apply").at("status").at("state") == "Connecting" && !dropped.stop_requested(), "repeat apply stopped the starting node");
        fixture.api->configUnavailable = true;
        require(!fixture.command("sync").value("success", true) && fixture.connectionService->status().state == "Connecting", "failed sync discarded the in-flight check");
        fixture.api->configUnavailable = false;
        reply.request_stop();
        waitFor([&] { return fixture.connectionService->status().state == "Connected"; });
        require(apply("connect").at("status").at("state") == "Connected" && fixture.command("connect").at("status").at("state") == "Connected", "reconnect lost a confirmed tunnel");
        require(!dropped.stop_requested() && probes == 1 && fixture.tunnel->applies == 1, "duplicate selection restarted the lease or probe");
        fixture.api->peerUnavailable = true;
        const auto replaced = apply("apply");
        require(replaced.at("status").at("state") == "Connecting" && replaced.at("status").at("peerId") == PeerTwo && dropped.stop_requested(), "replacement peer inherited old readiness");
    });
    test("an expired lease cannot confirm a new subscription before its first snapshot", [] {
        Fixture fixture;
        std::stop_source expire, resume;
        std::atomic<int> streams{ 0 }, probes{ 0 };
        fixture.tunnel->readiness = [&](std::stop_token) { ++probes; return true; };
        fixture.api->watch = [&](const auto& receive, std::stop_token stop) {
            std::stop_callback cancel(stop, [&] { expire.request_stop(); resume.request_stop(); });
            if (++streams == 1) {
                receive(config());
                holdUntilCancelled(expire.get_token());
                throw PlatformHttpError("expired stream", 401, 11005);
            }
            holdUntilCancelled(resume.get_token());
            receive(config());
            holdUntilCancelled(stop);
        };
        require(fixture.command("connect").value("success", false), "initial connection failed");
        auto worker = fixture.start();
        waitFor([&] { return fixture.connectionService->status().state == "Connected"; });
        expire.request_stop();
        waitFor([&] { return streams == 2; });
        require(fixture.connectionService->status().state != "Connected", "expired lease still marked connected");
        resume.request_stop();
        waitFor([&] { return fixture.connectionService->status().state == "Connected"; });
        require(probes == 2, "new subscription skipped Edge confirmation");
    });
    test("a missing Edge reply stays unconfirmed until manual sync succeeds", [] {
        auto state = initialState();
        state["connectRequested"] = true;
        Fixture fixture(state);
        std::atomic<int> attempts{ 0 };
        fixture.tunnel->readiness = [&](std::stop_token) { return ++attempts == 2; };
        fixture.api->watch = [](const auto& receive, std::stop_token stop) {
            receive(config());
            holdUntilCancelled(stop);
        };
        auto worker = fixture.start();
        waitFor([&] { return fixture.connectionService->status().state == "Error"; });
        require(!fixture.connectionService->status().error.empty() && fixture.tunnel->on, "an unanswered probe removed the configured tunnel");
        require(fixture.command("sync").value("success", false), "manual sync failed");
        waitFor([&] { return fixture.connectionService->status().state == "Connected"; });
        require(attempts == 2 && fixture.tunnel->applies == 1, "retry rebuilt the adapter or repeated the readiness check");
    });
    test("manual sync keeps the active Edge lease while applying a new route", [] {
        auto state = initialState();
        state["connectRequested"] = true;
        Fixture fixture(state);
        std::stop_source dropped;
        fixture.api->watch = [&](const auto& receive, std::stop_token stop) {
            std::stop_callback cancel(stop, [&] { dropped.request_stop(); });
            receive(config());
            holdUntilCancelled(stop);
        };
        auto worker = fixture.start();
        waitFor([&] { return fixture.connectionService->status().state == "Connected"; });
        fixture.api->current = config("172.17.0.0/16", 2);
        require(fixture.command("sync").value("success", false), "sync failed");
        waitFor([&] { return fixture.connectionService->status().state == "Connected"; });
        const auto routes = fixture.connectionService->status().allowedRoutes;
        require(!dropped.stop_requested() && fixture.tunnel->on && std::find(routes.begin(), routes.end(), "172.17.0.0/16") != routes.end(), "sync dropped the live lease or ignored new routes");
    });
    test("late SSE expiry reuses the token rotated by the device request", [] {
        auto state = initialState();
        state["connectRequested"] = true;
        Fixture fixture(state);
        fixture.api->firstDeviceExpired = true;
        std::atomic<int> streams{ 0 };
        std::stop_source release;
        fixture.api->watch = [&](const auto& receive, std::stop_token stop) {
            if (++streams == 1) {
                std::stop_callback cancel(stop, [&] { release.request_stop(); });
                holdUntilCancelled(release.get_token());
                throw PlatformHttpError("expired stream", 401, 11005);
            }
            receive(config());
            holdUntilCancelled(stop);
        };
        auto worker = fixture.start();
        waitFor([&] { return streams == 1; });
        require(fixture.command("devices").value("success", false), "foreground device refresh failed");
        release.request_stop();
        waitFor([&] { return fixture.connectionService->status().state == "Connected"; });
        require(streams == 2 && fixture.api->refreshCalls == 1 && fixture.api->deviceCalls == 2, "subscription replayed a single-use refresh token");
    });
    test("reclaimed server peer re-enrolls with fresh key and includes Hub route", [] {
        Fixture fixture;
        fixture.api->peerUnavailable = true;
        require(fixture.command("connect").value("success", false) && fixture.tunnel->on, "connect after server peer reclamation failed");
        require(fixture.api->postCalls == 1 && fixture.store->state["peerId"] == PeerTwo && fixture.api->lastApply["publicKey"] == KeyTwo, "reclaimed peer did not re-enroll");
        const auto routes = fixture.connectionService->status().allowedRoutes;
        require(std::find(routes.begin(), routes.end(), "100.96.0.1/32") != routes.end(), "connected status is missing Hub route");
    });
    test("configuration persistence failure stops a running tunnel", [] {
        Fixture fixture;
        require(fixture.command("connect").value("success", false), "setup connect");
        fixture.api->current = config("172.17.0.0/16", 2);
        fixture.store->failSave = true;
        require(!fixture.command("sync").value("success", true) && !fixture.tunnel->on, "failed persistence retained new tunnel");
    });
    test("invalid replacement configuration stops previous tunnel", [] {
        Fixture fixture;
        require(fixture.command("connect").value("success", false), "setup connect");
        fixture.api->current["allowedRoutes"] = { "0.0.0.0/0" };
        require(!fixture.command("sync").value("success", true) && !fixture.tunnel->on, "invalid replacement retained previous tunnel");
    });
    test("selection persistence failure stops previous tunnel", [] {
        Fixture fixture;
        require(fixture.command("connect").value("success", false), "setup connect");
        fixture.store->failSave = true;
        const auto result = fixture.connectionService->executeCommand({ { "command", "apply" }, { "edgeNodeIds", { Edge } } });
        require(!result.value("success", true) && !fixture.tunnel->on, "failed selection persistence retained tunnel");
    });
    test("state-load failure stops stale tunnel before throwing", [] {
        auto store = std::make_shared<Store>();
        store->failLoad = true;
        auto tunnel = std::make_shared<TunnelLog>();
        tunnel->on = true;
        bool threw = false;
        try {
            VpnConnectionService connectionService(store, std::make_shared<Api>(), std::make_unique<FakeTunnel>(tunnel));
        } catch (...) {
            threw = true;
        }
        require(threw && !tunnel->on && tunnel->stops == 1, "state load happened before tunnel stop");
    });
    test("admin peer revocation in SSE stops tunnel without auto re-enroll", [] {
        auto state = initialState();
        state["connectRequested"] = true;
        Fixture fixture(state);
        fixture.api->watch = [](const auto& receive, std::stop_token) {
            receive(config());
            throw PlatformHttpError("peer revoked", 404, 21004);
        };
        std::jthread worker([&](std::stop_token stop) {
            fixture.connectionService->run(stop);
        });
        waitFor([&] {
            return fixture.connectionService->status().state == "Revoked";
        });
        worker.request_stop();
        worker.join();
        require(!fixture.tunnel->on && fixture.api->postCalls == 0 && !fixture.store->state.contains("peerId"), "SSE peer revocation silently re-enrolled or kept tunnel active");
    });
    test("deterministic 4xx on fresh enrollment clears pendingEnrollment", [] {
        Fixture fixture(initialState(false));
        fixture.api->enrollmentNetworkUnavailable = true;
        const auto failed = fixture.connectionService->executeCommand({ { "command", "apply" }, { "edgeNodeIds", { Edge } } });
        require(!failed.value("success", true) && !fixture.store->state.contains("pendingEnrollment"), "deterministic 4xx left stale pendingEnrollment");
        fixture.api->enrollmentNetworkUnavailable = false;
        const auto ok = fixture.connectionService->executeCommand({ { "command", "apply" }, { "edgeNodeIds", { Other } } });
        require(ok.value("success", false) && fixture.store->state["edgeNodeIds"] == Json::array({ Other }), "client could not apply new selection after deterministic 4xx");
    });
    test("deleted user 404/11008 requires authorization and is not peer unavailable", [] {
        const PlatformHttpError deletedUser("用户不存在", 404, 11008);
        require(vpnAuthorizationRequired(deletedUser) && !vpnPeerUnavailable(deletedUser), "404/11008 must be classified as authorization required");
        const PlatformHttpError conflict("路由冲突", 409, 21003);
        require(!vpnPeerUnavailable(conflict), "21003 must not be treated as peer unavailable");
    });
    test("failed login and transient device fetch do not tear down active VPN", [] {
        Fixture fixture;
        fixture.api->watch = [](const auto& receive, std::stop_token stop) {
            receive(config());
            holdUntilCancelled(stop);
        };
        require(fixture.command("connect").value("success", false) && fixture.tunnel->on, "setup connect");
        auto worker = fixture.start();
        waitFor([&] { return fixture.connectionService->status().state == "Connected"; });
        const auto badLogin = fixture.connectionService->executeCommand({ { "command", "login" }, { "username", "bob" }, { "password", "" } });
        require(!badLogin.value("success", true) && fixture.tunnel->on && fixture.connectionService->status().state == "Connected", "failed login tore down active tunnel");
        fixture.api->beforeDevices = [](std::stop_token) {
            throw PlatformHttpError("offline", 503);
        };
        const auto response = fixture.command("devices");
        require(!response.value("success", true) && response["status"]["state"] == "Connected" && fixture.tunnel->on, "temporary device failure tore down active tunnel");
    });
    test("recoverPendingEnrollment clears stale enrollment on deterministic 400/21001", [] {
        Fixture fixture(initialState(false));
        fixture.api->losePostResponse = true;
        require(!fixture.connectionService->executeCommand({ { "command", "apply" }, { "edgeNodeIds", { Edge } } }).value("success", true), "setup lost POST");
        require(fixture.store->state.contains("pendingEnrollment"), "pendingEnrollment missing");
        fixture.api->enrollmentInvalidEdge = true;
        // Changing selection recovers the pending enrollment; deterministic 400/21001 clears it so new selection succeeds.
        const auto changed = fixture.connectionService->executeCommand({ { "command", "apply" }, { "edgeNodeIds", { Other } } });
        // Second apply call (with Other) also hits enrollmentInvalidEdge while flag is on, so first verify pendingEnrollment was cleared on first try:
        require(!changed.value("success", true) && !fixture.store->state.contains("pendingEnrollment"), "deterministic 400/21001 left stale pendingEnrollment");
        fixture.api->enrollmentInvalidEdge = false;
        const auto ok = fixture.connectionService->executeCommand({ { "command", "apply" }, { "edgeNodeIds", { Other } } });
        require(ok.value("success", false) && fixture.store->state["edgeNodeIds"] == Json::array({ Other }), "could not recover after clearing 400/21001 pendingEnrollment");
    });
    std::cout << passedTestCount << '/' << passedTestCount + failedTestCount << " groups passed\n";
    return failedTestCount ? 1 : 0;
}
