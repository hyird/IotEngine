#include <iostream>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include "service/common/live_hub.h"
#include "service/common/message_edge.h"
#include "service/common/message_rpc.h"
#include "service/common/redis_scope.h"

namespace {

void require(bool condition, const char* reason) {
    if (!condition) {
        throw std::runtime_error(reason);
    }
}

// Requests stay on the accepting worker. Replies/frames have independent
// operation/session channels rather than a worker-wide notification stream.
void verifyDirectedAddresses() {
    using service::message::rpc::Contract;
    const service::message::RedisChannelScope scope(3);
    const service::message::RedisChannelScope otherScope(4);
    require(
        Contract::requests("instance", 0) != Contract::requests("instance", 1) &&
            Contract::requests("instance", 0) != Contract::requests("other", 0) &&
            Contract::replyChannel(scope, "request-a") != Contract::replyChannel(scope, "request-b") &&
            Contract::replyChannel(scope, "request-a") != Contract::replyChannel(otherScope, "request-a") &&
            service::message::terminal::terminalEventTopic(scope, "node", "session-a") !=
                service::message::terminal::terminalEventTopic(scope, "node", "session-b") &&
            service::message::terminal::terminalEventTopic(scope, "node", "session-a") !=
                service::message::terminal::terminalEventTopic(otherScope, "node", "session-a") &&
            service::message::terminal::terminalEventTopic(scope, "node", "session-a") !=
                service::message::terminal::terminalAckTopic(scope, "node", "session-a"),
        "directed requests or operation channels overlap"
    );
}

// Verifies LiveHub's per-channel single-in-flight state machine prevents
// confirmation loss across rapid unregister/re-register, in-flight UNSUBSCRIBE,
// in-flight SUBSCRIBE cancellation, and reconnect recovery.
void verifyLiveHubDynamicStateMachine() {
    auto hub = std::make_shared<service::common::LiveHub>();
    const std::vector<std::string> statics{ "static:auth" };
    hub->configureChannels({}, {}, statics);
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
        std::optional<service::common::LiveHub::ChannelWatcher> w1;
        w1.emplace(hub, std::vector<std::string>{ "dyn:a" }, [](std::string_view, std::string_view) {
        },
                   [&](bool ready) {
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
        service::common::LiveHub::ChannelWatcher w2(hub, { "dyn:a" }, [](std::string_view, std::string_view) {
        });
        require(w2.confirmed(), "immediate re-register lost confirmation state before UNSUBSCRIBE was sent");
        hub->takePendingControl(toSub, toUnsub);
        require(toSub.empty() && toUnsub.empty(), "immediate re-register emitted redundant wire ops");
    }

    // 2. Now w2 is gone -> UNSUBSCRIBE in flight -> w3 arrives BEFORE unsubscribed reply.
    hub->takePendingControl(toSub, toUnsub);
    require(toSub.empty() && toUnsub == std::vector<std::string>{ "dyn:a" }, "expected UNSUBSCRIBE dyn:a");
    {
        int w3Ready = 0;
        service::common::LiveHub::ChannelWatcher w3(hub, { "dyn:a" }, [](std::string_view, std::string_view) {
        },
                                                    [&](bool ready) {
                                                        if (ready) {
                                                            ++w3Ready;
                                                        }
                                                    });
        require(!w3.confirmed(), "channel must not be confirmed while UNSUBSCRIBE is in flight");
        hub->takePendingControl(toSub, toUnsub);
        require(toSub.empty() && toUnsub.empty(), "must not overlap SUBSCRIBE while UNSUBSCRIBE is in flight");
        // Now Redis delivers unsubscribed for the old UNSUBSCRIBE -> transitions to Idle and schedules SUBSCRIBE.
        const int beforeControl = controlNotifies;
        hub->onChannelUnsubscribed("dyn:a");
        require(controlNotifies == beforeControl + 1, "onChannelUnsubscribed did not trigger re-subscribe");
        hub->takePendingControl(toSub, toUnsub);
        require(toSub == std::vector<std::string>{ "dyn:a" } && toUnsub.empty(), "expected re-SUBSCRIBE after unsubscribed");
        hub->onChannelConfirmed("dyn:a");
        require(w3.confirmed() && w3Ready == 1, "w3 did not confirm after re-SUBSCRIBE");
    }
    // Drain cleanup UNSUBSCRIBE for w3.
    hub->takePendingControl(toSub, toUnsub);
    require(toUnsub == std::vector<std::string>{ "dyn:a" }, "w3 cleanup did not emit UNSUBSCRIBE");
    hub->onChannelUnsubscribed("dyn:a");

    // 3. Watcher departs while SUBSCRIBE is still in flight -> must UNSUBSCRIBE once subscribed arrives.
    {
        service::common::LiveHub::ChannelWatcher temp(hub, { "dyn:b" }, [](std::string_view, std::string_view) {
        });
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
        service::common::LiveHub::ChannelWatcher w4(hub, { "static:auth", "dyn:c" }, [](std::string_view, std::string_view) {
        },
                                                    [&](bool ready) {
                                                        ++stateEvents;
                                                        lastState = ready;
                                                    });
        hub->takePendingControl(toSub, toUnsub);
        hub->onChannelConfirmed("dyn:c");
        require(w4.confirmed() && stateEvents == 1 && lastState, "w4 initial confirm failed");

        hub->onSubscriptionLost();
        require(!w4.confirmed() && stateEvents == 2 && !lastState, "w4 did not observe loss");
        const auto active = hub->beginConnection();
        require(active == std::vector<std::string>{ "dyn:c" }, "beginConnection did not collect dyn:c");
        hub->takePendingControl(toSub, toUnsub);
        require(toSub.empty() && toUnsub.empty(), "beginConnection channels emitted duplicate SUBSCRIBE");
        hub->onChannelConfirmed("static:auth");
        hub->onChannelConfirmed("dyn:c");
        hub->onSubscriptionReady(true);
        require(w4.confirmed() && stateEvents == 3 && lastState, "w4 did not recover after reconnect");
    }
}
} // namespace

int main() {
    try {
        verifyDirectedAddresses();
        verifyLiveHubDynamicStateMachine();
        std::cout << "worker isolation tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "worker isolation test failed: " << error.what() << '\n';
        return 1;
    }
}
