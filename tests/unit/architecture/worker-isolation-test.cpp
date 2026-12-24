#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <ruvia/task_combinators.h>
#include <ruvia/worker_pool.h>

#include "service/common/edge/edge.message.h"
#include "service/common/messaging/redis_scope.h"
#include "service/features/live/hub/hub.processor.h"
#include "service/features/live/session/session.processor.h"

namespace {

void require(bool condition, const char* reason) {
    if (!condition) {
        throw std::runtime_error(reason);
    }
}

// Directed channels isolate logical databases and distinct resources.
void verifyDirectedAddresses() {
    const service::message::RedisChannelScope scope(3);
    const service::message::RedisChannelScope otherScope(4);
    require(
        service::message::terminal::terminalEventTopic(scope, "node", "session-a") !=
                service::message::terminal::terminalEventTopic(scope, "node", "session-b") &&
            service::message::terminal::terminalEventTopic(scope, "node", "session-a") !=
                service::message::terminal::terminalEventTopic(otherScope, "node", "session-a") &&
            service::message::terminal::terminalEventTopic(scope, "node", "session-a") !=
                service::message::terminal::terminalAckTopic(scope, "node", "session-a") &&
            service::message::serial_debug::eventTopic(scope, "node", "session-a") !=
                service::message::serial_debug::eventTopic(otherScope, "node", "session-a"),
        "directed operation channels overlap"
    );
}

ruvia::task<void> verifyDirectedLiveScope(ruvia::worker_ref owner, ruvia::worker_ref peer) {
    using service::common::LiveSessionRef;
    constexpr LiveSessionRef session{ "first", "alice", "device" };
    const auto directory = std::make_shared<service::live::session::Directory>();
    std::vector<std::string> accepted;
    const auto receive = [&](std::string scope) {
        require(owner.is_current(), "scope applied outside its connection Worker");
        accepted.push_back(std::move(scope));
        return true;
    };
    auto active = directory->open(owner, session, receive);
    const auto sibling = directory->open(owner, { "second", "alice", "device" }, [](std::string) -> bool {
        throw std::runtime_error("scope leaked to another connection");
    });
    const auto remote = [directory, owner, peer](LiveSessionRef address, std::string scope) {
        return ruvia::call_on(owner, peer, [directory, peer, address, scope = std::move(scope)]() mutable {
            return directory->publishScope(peer, address, std::move(scope), {});
        });
    };

    require(!co_await remote({ session.id, "bob", session.endpoint }, "wrong user"), "different user changed a live scope");
    require(!co_await remote({ session.id, session.userId, "link" }, "wrong endpoint"), "different endpoint changed a live scope");
    auto delayed = directory->publishScope(owner, session, "older", {});
    require(co_await remote(session, "newer"), "cross-Worker scope was not acknowledged");
    require(!co_await std::move(delayed), "delayed scope overwrote a newer replacement");

    auto stale = directory->publishScope(owner, session, "stale", {});
    active.reset();
    require(!co_await remote(session, "closed"), "closed connection still accepted updates");
    active = directory->open(owner, session, receive);
    require(!co_await std::move(stale), "an old update crossed connection generations");
    require(co_await directory->publishScope(owner, session, "local", {}), "local scope failed after rebinding");
    require(accepted == std::vector<std::string>{ "newer", "local" }, "a rejected scope reached the listener");
}

void verifyLiveScopeWorkers() {
    ruvia::worker_pool pool({ .loop_count_ = 2 });
    pool.start();
    const auto owner = pool.loop(0);
    const auto peer = pool.loop(1);
    owner.submit(verifyDirectedLiveScope(owner.worker(), peer.worker())).take_value().take_value();
    pool.join();
}

// Verifies LiveHub's per-channel single-in-flight state machine prevents
// confirmation loss across rapid unregister/re-register, in-flight UNSUBSCRIBE,
// in-flight SUBSCRIBE cancellation, and reconnect recovery.
void verifyLiveHubDynamicStateMachine() {
    auto hub = std::make_shared<service::live::LiveHub>();
    service::common::LivePort& port = *hub;
    const std::vector<std::string> statics{ "static:auth" };
    hub->configureChannels({}, statics);
    int controlNotifies = 0;
    hub->setControlNotify([&] {
        ++controlNotifies;
    });
    require(hub->beginConnection().empty(), "fresh hub should have no dynamic channels");
    hub->onChannelConfirmed("static:auth");
    hub->onSubscriptionReady(false);

    std::vector<std::string> toSub;
    std::vector<std::string> toUnsub;

    // 1. Register -> SUBSCRIBE -> confirm -> unregister -> immediate re-register
    // BEFORE takePendingControl emits UNSUBSCRIBE: confirmation must NOT be lost!
    {
        int readyCount = 0;
        auto w1 = port.watch({ "dyn:a" }, {}, [&readyCount](bool ready) {
            if (ready) {
                ++readyCount;
            }
        });
        require(!w1->confirmed(), "unsubscribed dynamic channel reported confirmed");
        hub->takePendingControl(toSub, toUnsub);
        require(toSub == std::vector<std::string>{ "dyn:a" } && toUnsub.empty(), "expected SUBSCRIBE dyn:a");
        hub->onChannelConfirmed("dyn:a");
        require(w1->confirmed() && readyCount == 1, "dyn:a did not confirm after subscribed reply");

        // Unregister w1, then immediately register w2 before pumpControlWrites runs.
        w1.reset();
        const auto w2 = port.watch({ "dyn:a" }, {});
        require(w2->confirmed(), "immediate re-register lost confirmation state before UNSUBSCRIBE was sent");
        hub->takePendingControl(toSub, toUnsub);
        require(toSub.empty() && toUnsub.empty(), "immediate re-register emitted redundant wire ops");
    }

    // 2. Now w2 is gone -> UNSUBSCRIBE in flight -> w3 arrives BEFORE unsubscribed reply.
    hub->takePendingControl(toSub, toUnsub);
    require(toSub.empty() && toUnsub == std::vector<std::string>{ "dyn:a" }, "expected UNSUBSCRIBE dyn:a");
    {
        int w3Ready = 0;
        const auto w3 = port.watch({ "dyn:a" }, {}, [&w3Ready](bool ready) {
            if (ready) {
                ++w3Ready;
            }
        });
        require(!w3->confirmed(), "channel must not be confirmed while UNSUBSCRIBE is in flight");
        hub->takePendingControl(toSub, toUnsub);
        require(toSub.empty() && toUnsub.empty(), "must not overlap SUBSCRIBE while UNSUBSCRIBE is in flight");
        // Now Redis delivers unsubscribed for the old UNSUBSCRIBE -> transitions to Idle and schedules SUBSCRIBE.
        const int beforeControl = controlNotifies;
        hub->onChannelUnsubscribed("dyn:a");
        require(controlNotifies == beforeControl + 1, "onChannelUnsubscribed did not trigger re-subscribe");
        hub->takePendingControl(toSub, toUnsub);
        require(toSub == std::vector<std::string>{ "dyn:a" } && toUnsub.empty(), "expected re-SUBSCRIBE after unsubscribed");
        hub->onChannelConfirmed("dyn:a");
        require(w3->confirmed() && w3Ready == 1, "w3 did not confirm after re-SUBSCRIBE");
    }
    // Drain cleanup UNSUBSCRIBE for w3.
    hub->takePendingControl(toSub, toUnsub);
    require(toUnsub == std::vector<std::string>{ "dyn:a" }, "w3 cleanup did not emit UNSUBSCRIBE");
    hub->onChannelUnsubscribed("dyn:a");

    // 3. Watcher departs while SUBSCRIBE is still in flight -> must UNSUBSCRIBE once subscribed arrives.
    {
        const auto temp = port.watch({ "dyn:b" }, {});
        hub->takePendingControl(toSub, toUnsub);
        require(toSub == std::vector<std::string>{ "dyn:b" }, "expected SUBSCRIBE dyn:b");
    }
    hub->takePendingControl(toSub, toUnsub);
    require(toSub.empty() && toUnsub.empty(), "must wait for subscribed before sending UNSUBSCRIBE");
    const int beforeCancel = controlNotifies;
    hub->onChannelConfirmed("dyn:b");
    require(controlNotifies == beforeCancel + 1, "departed watcher did not schedule UNSUBSCRIBE after subscribed");
    hub->takePendingControl(toSub, toUnsub);
    require(toSub.empty() && toUnsub == std::vector<std::string>{ "dyn:b" }, "departed watcher leaked subscription");
    hub->onChannelUnsubscribed("dyn:b");

    // 4. Reconnect recovery re-subscribes active dynamic channels without duplicate SUBSCRIBE.
    {
        int stateEvents = 0;
        bool lastState = false;
        const auto w4 = port.watch({ "static:auth", "dyn:c" }, {}, [&stateEvents, &lastState](bool ready) {
            ++stateEvents;
            lastState = ready;
        });
        hub->takePendingControl(toSub, toUnsub);
        hub->onChannelConfirmed("dyn:c");
        require(w4->confirmed() && stateEvents == 1 && lastState, "w4 initial confirm failed");

        hub->onSubscriptionLost();
        require(!w4->confirmed() && stateEvents == 2 && !lastState, "w4 did not observe loss");
        const auto active = hub->beginConnection();
        require(active == std::vector<std::string>{ "dyn:c" }, "beginConnection did not collect dyn:c");
        hub->takePendingControl(toSub, toUnsub);
        require(toSub.empty() && toUnsub.empty(), "beginConnection channels emitted duplicate SUBSCRIBE");
        hub->onChannelConfirmed("static:auth");
        hub->onChannelConfirmed("dyn:c");
        hub->onSubscriptionReady(true);
        require(w4->confirmed() && stateEvents == 3 && lastState, "w4 did not recover after reconnect");
    }
}

// A wake can synchronously finish another request and install its successor.
// Neither the retired request nor the newcomer should receive the current event.
void verifyLiveUnbindDuringDispatch() {
    auto hub = std::make_shared<service::live::LiveHub>();
    service::common::LivePort& port = *hub;
    std::shared_ptr<service::common::LivePort::Watcher> next;
    std::vector<std::string> deliveries;
    const auto first = port.watch({ "shared", "shared" }, [&next, &deliveries, &port](std::string_view, std::string_view payload) {
        deliveries.emplace_back(payload);
        if (payload == "first") {
            next = port.watch({ "shared" }, [&deliveries](std::string_view, std::string_view message) {
                deliveries.emplace_back("new:" + std::string(message));
            });
        }
    });
    next = port.watch({ "shared" }, [&deliveries](std::string_view, std::string_view) {
        deliveries.emplace_back("retired");
    });
    hub->dispatch("shared", "first");
    hub->dispatch("shared", "second");
    require(deliveries == std::vector<std::string>{ "first", "second", "new:second" }, "dispatch crossed a live registration lifetime");
}
} // namespace

int main() {
    try {
        verifyDirectedAddresses();
        verifyLiveScopeWorkers();
        verifyLiveHubDynamicStateMachine();
        verifyLiveUnbindDuringDispatch();
        std::cout << "worker isolation tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "worker isolation test failed: " << error.what() << '\n';
        return 1;
    }
}
