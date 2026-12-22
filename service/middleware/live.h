#pragma once

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <exception>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include <ruvia/controller.h>
#include <ruvia/db_executor.h>
#include <ruvia/model_json.h>
#include <ruvia/operation_options.h>
#include <ruvia/redis_value.h>
#include <ruvia/streaming.h>
#include <ruvia/task_group.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/http/http.h"
#include "service/common/live/live.message.h"
#include "service/common/live/live.port.h"
#include "service/common/live/session.port.h"
#include "service/common/worker/identity.h"
#include "service/middleware/auth.h"
#include "service/middleware/request_context.h"
#include "service/utils/json.h"
#include "service/utils/log.h"
#include "service/utils/worker_task.h"

namespace service::middleware {

inline constexpr ruvia::http_header_view kSseHeaders[]{ { "X-Accel-Buffering", "no" }, { "Cache-Control", "no-store" }, { "Vary", "Accept" } };

// Negotiate before acquiring a connection-bound resource such as a VPN lease.
struct EventStreamRequest final {
    explicit EventStreamRequest(ruvia::context& source) : context(source) {
        if (!source.request().negotiate(ruvia::context_request::negotiable_field::media_type, { "text/event-stream" })) {
            service::common::fail(service::common::kNotAcceptableErrorCode, "此接口需要 text/event-stream", 406);
        }
    }

    ruvia::context& context;
};

template <typename Model>
std::string modelJson(const Model& model) {
    return ruvia::to_json(model);
}

// Success envelope around an already serialized JSON value.
inline std::string dataJson(std::string_view value) {
    return "{\"code\":0,\"message\":\"ok\",\"data\":" + std::string(value) + "}";
}

// Entity-level change of one collection channel: rows to insert or replace by
// id, and ids no longer visible. The client merges it into its cached snapshot.
inline std::string deltaJson(std::string_view upsertArray, std::string_view removeArray) {
    return "{\"code\":0,\"message\":\"ok\",\"delta\":{\"upsert\":" + std::string(upsertArray) +
        ",\"remove\":" + std::string(removeArray) + "}}";
}

inline std::string idArrayJson(const std::vector<std::string>& ids) {
    std::string result = "[";
    for (const auto& id : ids) {
        if (result.size() > 1) {
            result.push_back(',');
        }
        result += service::utils::jsonQuoted(id);
    }
    result.push_back(']');
    return result;
}

// One named SSE event stream of a page connection. The owning module declares
// which change topics affect it and how to answer them.
struct LiveChannel {
    std::string event;
    // Change topics (service::message::live::topic) this channel depends on.
    std::vector<std::string> topics;
    // Complete authorized payload: initial subscription, recovery and changes
    // whose scope cannot be narrowed to entities.
    std::function<ruvia::task<std::string>(RequestContext&)> snapshot;
    // Entity-level answer to `changes` (only this channel's topics). Returns the
    // payload to send (usually deltaJson) or nullopt when nothing visible
    // changed. Channels without it resend `snapshot` for every relevant change.
    std::function<ruvia::task<std::optional<std::string>>(RequestContext&, const service::message::live::ChangeSet&)> update;
    // Close the SSE stream after writing a 403/404 error event (only for dedicated single-channel streams).
    bool closeOnDenied = false;
    bool closeOnNotFound = false;
    // Identifies this channel's current filter/entity parameters across dynamic scope updates.
    std::string scopeKey{};
};

// Entity membership of one collection channel (protocol state, no I/O). The
// channel records the rows of its last snapshot (id and canonical JSON);
// re-queried rows of changed ids become a delta while the visible set stays
// expressible by rows alone, and rows whose content did not change are omitted.
class LiveCollection final {
  public:
    struct Row {
        std::string id;
        std::string json;
    };

    enum class Outcome {
        Unchanged,
        Delta,
        // The visible set gained ids, or a paginated page lost one: rows cannot
        // express the new order or page, so the channel resends its snapshot.
        Snapshot,
    };

    struct Answer {
        Outcome outcome = Outcome::Unchanged;
        std::string payload;
    };

    explicit LiveCollection(bool paginated = false) : paginated_(paginated) {}

    // Rows of the snapshot just sent, serialized like the delta rows.
    void assign(const std::vector<Row>& rows) {
        visible_.clear();
        for (const auto& row : rows) {
            visible_.insert_or_assign(row.id, row.json);
        }
    }

    [[nodiscard]] bool contains(std::string_view id) const { return visible_.contains(id); }

    // `requested`: changed ids; `rows`: those still visible in this channel's
    // scope, serialized in the snapshot row shape.
    [[nodiscard]] Answer answer(const std::set<std::string, std::less<>>& requested, const std::vector<Row>& rows) {
        std::set<std::string_view> present;
        for (const auto& row : rows) {
            if (!visible_.contains(row.id)) {
                return { Outcome::Snapshot, {} };
            }
            present.insert(row.id);
        }
        std::vector<std::string> removed;
        for (const auto& id : requested) {
            if (visible_.contains(id) && !present.contains(id)) {
                removed.push_back(id);
            }
        }
        if (!removed.empty() && paginated_) {
            return { Outcome::Snapshot, {} };
        }
        std::string upsert = "[";
        for (const auto& row : rows) {
            auto& current = visible_.find(row.id)->second;
            if (current == row.json) {
                continue;
            }
            current = row.json;
            if (upsert.size() > 1) {
                upsert.push_back(',');
            }
            upsert += row.json;
        }
        upsert.push_back(']');
        if (upsert.size() == 2 && removed.empty()) {
            return {};
        }
        for (const auto& id : removed) {
            visible_.erase(visible_.find(id));
        }
        return { Outcome::Delta, deltaJson(upsert, idArrayJson(removed)) };
    }

  private:
    bool paginated_;
    std::map<std::string, std::string, std::less<>> visible_;
};

enum class LiveWait {
    Changed,
    TimedOut,
    Stopped,
};

// Request-owned SSE transport backed by the Worker's single Pub/Sub
// multiplexer. Modules retain all query and authorization snapshot decisions.
class LiveSubscription final {
  public:
    LiveSubscription(
        ruvia::context& context,
        std::vector<std::string> topics,
        ruvia::stop_token cancellation,
        std::optional<std::string> sessionChannel = std::nullopt
    ) : hub_(context.template worker_state<std::shared_ptr<service::common::LivePort>>()),
        topics_(std::move(topics)),
        sessionChannel_(std::move(sessionChannel)),
        combinedStop_({ std::move(cancellation), revokedStop_.token() }),
        stopToken_(combinedStop_.token()),
        wake_(context.worker()) {
        if (!hub_) {
            service::common::fail(service::common::kServiceUnavailableErrorCode, "实时订阅服务未装配", 503);
        }
        std::sort(topics_.begin(), topics_.end());
        topics_.erase(std::unique(topics_.begin(), topics_.end()), topics_.end());
        const auto& scope = context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels;
        for (const auto& topic : topics_) {
            channels_.push_back(service::message::live::channel(scope, topic));
        }
        if (sessionChannel_) {
            channels_.push_back(*sessionChannel_);
        }
        std::string userId;
        std::string sessionId;
        if (const auto* auth = context.state().try_get<AuthenticatedUser>()) {
            userId = auth->userId;
            sessionId = auth->sessionId;
        }
        subscriber_ = hub_->subscribe(
            channels_,
            sessionChannel_,
            std::move(userId),
            std::move(sessionId),
            [this] {
                notify();
            }
        );
        syncFromHub();
    }

    ~LiveSubscription() { subscriber_.reset(); }

    [[nodiscard]] bool ready() {
        syncFromHub();
        return ready_;
    }

    [[nodiscard]] const ruvia::stop_token& stop_token() const { return stopToken_; }

    [[nodiscard]] auto generation() const { return authorization.generation(); }

    ruvia::task<LiveWait> wait(ruvia::operation_timeout timeout) {
        syncFromHub();
        if (subscriber_ && subscriber_->revoked()) {
            co_return LiveWait::Stopped;
        }
        if (ready_ && (!pending_.empty() || scopeChanged_)) {
            co_return LiveWait::Changed;
        }
        const auto status = co_await wake_.wait({ .timeout_ = timeout, .stop_token_ = stopToken_ });
        syncFromHub();
        if (subscriber_ && subscriber_->revoked()) {
            co_return LiveWait::Stopped;
        }
        if (status == ruvia::wait_status::value) {
            co_return LiveWait::Changed;
        }
        co_return status == ruvia::wait_status::timed_out ? LiveWait::TimedOut : LiveWait::Stopped;
    }

    [[nodiscard]] service::message::live::ChangeSet take() {
        syncFromHub();
        return std::exchange(pending_, {});
    }

    [[nodiscard]] bool takeScopeChanged() {
        syncFromHub();
        return std::exchange(scopeChanged_, false);
    }

    AuthorizationCache authorization;

  private:
    void notify() { wake_.notify(); }

    void syncFromHub() {
        if (!hub_ || !subscriber_) {
            return;
        }
        if (subscriber_->revoked()) {
            authorization.invalidate();
            revokedStop_.request_stop();
            return;
        }
        if (!hub_->ready()) {
            if (std::exchange(ready_, false)) {
                pending_ = {};
                authorization.invalidate();
            }
            return;
        }
        if (!ready_) {
            authorization.invalidate();
            ready_ = true;
            pending_.recovered = connectedOnce_;
            connectedOnce_ = true;
        }
        if (subscriber_->consumeOverflow()) {
            authorization.invalidate();
            pending_.recovered = true;
        }
        if (subscriber_->consumeScopeChanged()) {
            scopeChanged_ = true;
        }
        for (auto& [channel, payload] : subscriber_->drain()) {
            accept(channel, payload);
        }
    }

    void accept(std::string_view channel, std::string_view payload) {
        const auto found = std::find(channels_.begin(), channels_.end(), channel);
        if (found == channels_.end()) {
            return;
        }
        const auto index = static_cast<std::size_t>(found - channels_.begin());
        if (index >= topics_.size()) {
            return;
        }
        const auto& topic = topics_[index];
        if (topic == service::message::live::topic::kAuth || topic == service::message::live::topic::kAccess) {
            authorization.invalidate();
        }
        pending_.add(topic, payload);
    }

    std::shared_ptr<service::common::LivePort> hub_;
    std::vector<std::string> topics_;
    std::optional<std::string> sessionChannel_;
    std::vector<std::string> channels_;
    ruvia::stop_source revokedStop_;
    ruvia::stop_group combinedStop_;
    ruvia::stop_token stopToken_;
    service::utils::WorkerWake wake_;
    std::shared_ptr<service::common::LivePort::Subscription> subscriber_;
    service::message::live::ChangeSet pending_;
    bool scopeChanged_ = false;
    bool ready_ = false;
    bool connectedOnce_ = false;
};

// Wait for the Worker's live port to be ready, then run the SSE loop.
template <typename Serve>
ruvia::task<void> withLiveSubscription(ruvia::context& context, std::vector<std::string> topics, ruvia::stop_token cancellation, Serve serve, std::optional<std::string> sessionChannel = std::nullopt) {
    LiveSubscription subscription(context, std::move(topics), std::move(cancellation), std::move(sessionChannel));
    const auto stop = subscription.stop_token();
    while (!subscription.ready() && !stop.stop_requested()) {
        if (co_await subscription.wait(std::chrono::seconds(15)) == LiveWait::Stopped) {
            break;
        }
    }
    if (subscription.ready() && !stop.stop_requested()) {
        co_await serve(subscription);
    }
}

namespace live_detail {

inline std::string failurePayload(const service::common::HttpError& failure) {
    const auto info = failure.view();
    return modelJson(service::common::error(service::common::errorCode(info.code(), info.status().value()), info.message()));
}

inline constexpr std::string_view kInterrupted{ "{\"code\":10004,\"message\":\"实时订阅已中断\"}" };

inline service::message::live::ChangeSet relevant(const service::message::live::ChangeSet& changes, const LiveChannel& channel) {
    service::message::live::ChangeSet result;
    for (const auto& topic : channel.topics) {
        if (const auto* ids = changes.find(topic)) {
            result.topics.emplace(topic, *ids);
        }
    }
    return result;
}

inline const service::common::LiveSessionPort& sessionPort(ruvia::context& context) {
    const auto& port = context.worker_state<service::common::LiveSessionPort>();
    if (!port.initialize || !port.loadScope || !port.renew || !port.close || !port.publishScope) {
        service::common::fail(service::common::kServiceUnavailableErrorCode, "实时订阅会话服务未装配", 503);
    }
    return port;
}

} // namespace live_detail

template <typename Model>
ruvia::task<void> updateLiveScope(ruvia::context& context, service::common::LiveSessionRef session, const Model& scope) {
    const auto& port = live_detail::sessionPort(context);
    if (!co_await port.publishScope(context, session, ruvia::to_json(scope))) {
        service::common::fail(service::common::kNotFoundErrorCode, "实时订阅会话不存在或已关闭", 404);
    }
}

// Serves the page SSE connection. Each channel sends one snapshot on subscription
// and on recovery; afterwards only committed changes of its declared topics reach
// it, answered by `update` with the affected entities. Authorization changes
// (topic auth) re-run every channel because they may change the visible scope.
// Authorization facts are cached only by this connection and invalidated as
// soon as an auth notification or subscription interruption is observed.
template <typename CheckToken, typename OnKeepalive, typename ResolveChannels>
ruvia::task<void> serveLiveImpl(
    EventStreamRequest live,
    std::string userId,
    std::vector<LiveChannel> channels,
    std::optional<std::string> sessionId,
    std::string_view endpointName,
    std::vector<std::string> extraTopics,
    ResolveChannels resolveChannels,
    CheckToken checkToken,
    OnKeepalive onKeepalive
) {
    auto& context = live.context;
    const auto userSnapshot = context.state().get<AuthenticatedUserSnapshot>();
    auto appendUserChannel = [&userSnapshot](std::vector<LiveChannel>& list) {
        if (userSnapshot.query) {
            list.push_back({ "user", {}, userSnapshot.query, {} });
        }
    };
    appendUserChannel(channels);
    std::vector<std::string> topics{ std::string(service::message::live::topic::kAuth) };
    for (const auto& channel : channels) {
        for (const auto& topic : channel.topics) {
            if (std::find(topics.begin(), topics.end(), topic) == topics.end()) {
                topics.push_back(topic);
            }
        }
    }
    for (const auto& topic : extraTopics) {
        if (std::find(topics.begin(), topics.end(), topic) == topics.end()) {
            topics.push_back(topic);
        }
    }
    std::optional<std::string> sessionChannel;
    if (sessionId) {
        const auto& scope = context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels;
        sessionChannel = service::message::live::sessionChannel(scope, *sessionId);
    }
    const service::common::LiveSessionPort* sessions = nullptr;
    std::exception_ptr failure;
    try {
        co_await withLiveSubscription(context, std::move(topics), context.stop_token(), [&](LiveSubscription& subscription) -> ruvia::task<void> {
            struct ChannelResult final {
                std::optional<std::string> payload;
                bool terminal = false;
            };
            auto isTerminal = [](const LiveChannel& channel, const service::common::HttpError& error) {
                const auto code = error.status().value();
                return code == 401 || (channel.closeOnDenied && code == 403) || (channel.closeOnNotFound && code == 404);
            };
            auto snapshot = [&](const LiveChannel& channel) -> ruvia::task<ChannelResult> {
                try {
                    RequestContext request(context, userId, subscription.stop_token());
                    request.shareAuthorization(subscription.authorization);
                    co_return ChannelResult{ co_await channel.snapshot(request), false };
                } catch (const service::common::HttpError& error) {
                    if (subscription.stop_token().stop_requested()) {
                        co_return ChannelResult{};
                    }
                    co_return ChannelResult{ live_detail::failurePayload(error), isTerminal(channel, error) };
                } catch (const ruvia::db_error& error) {
                    if (subscription.stop_token().stop_requested() && error.code() == ruvia::backend_error_code::cancelled) {
                        co_return ChannelResult{};
                    }
                    LOG_WARN << "SSE snapshot failed: " << error.what();
                    co_return ChannelResult{ std::string(live_detail::kInterrupted), false };
                } catch (const ruvia::redis_error& error) {
                    if (subscription.stop_token().stop_requested() && error.code() == ruvia::backend_error_code::cancelled) {
                        co_return ChannelResult{};
                    }
                    LOG_WARN << "SSE snapshot failed: " << error.what();
                    co_return ChannelResult{ std::string(live_detail::kInterrupted), false };
                } catch (const std::system_error& error) {
                    if (subscription.stop_token().stop_requested() && error.code() == std::errc::operation_canceled) {
                        co_return ChannelResult{};
                    }
                    LOG_WARN << "SSE snapshot failed: " << error.what();
                    co_return ChannelResult{ std::string(live_detail::kInterrupted), false };
                } catch (const std::exception& error) {
                    LOG_WARN << "SSE snapshot failed: " << error.what();
                    co_return ChannelResult{ std::string(live_detail::kInterrupted), false };
                }
            };
            auto update = [&](const LiveChannel& channel, const service::message::live::ChangeSet& changes) -> ruvia::task<ChannelResult> {
                try {
                    RequestContext request(context, userId, subscription.stop_token());
                    request.shareAuthorization(subscription.authorization);
                    co_return ChannelResult{ co_await channel.update(request, changes), false };
                } catch (const service::common::HttpError& error) {
                    if (subscription.stop_token().stop_requested()) {
                        co_return ChannelResult{};
                    }
                    co_return ChannelResult{ live_detail::failurePayload(error), isTerminal(channel, error) };
                } catch (const ruvia::db_error& error) {
                    if (subscription.stop_token().stop_requested() && error.code() == ruvia::backend_error_code::cancelled) {
                        co_return ChannelResult{};
                    }
                    LOG_WARN << "SSE update failed: " << error.what();
                    co_return ChannelResult{ std::string(live_detail::kInterrupted), false };
                } catch (const ruvia::redis_error& error) {
                    if (subscription.stop_token().stop_requested() && error.code() == ruvia::backend_error_code::cancelled) {
                        co_return ChannelResult{};
                    }
                    LOG_WARN << "SSE update failed: " << error.what();
                    co_return ChannelResult{ std::string(live_detail::kInterrupted), false };
                } catch (const std::system_error& error) {
                    if (subscription.stop_token().stop_requested() && error.code() == std::errc::operation_canceled) {
                        co_return ChannelResult{};
                    }
                    LOG_WARN << "SSE update failed: " << error.what();
                    co_return ChannelResult{ std::string(live_detail::kInterrupted), false };
                } catch (const std::exception& error) {
                    LOG_WARN << "SSE update failed: " << error.what();
                    co_return ChannelResult{ std::string(live_detail::kInterrupted), false };
                }
            };
            checkToken();
            if (sessionId) {
                const auto& port = live_detail::sessionPort(context);
                co_await port.initialize(context, { *sessionId, userId, endpointName }, subscription.stop_token());
                sessions = &port;
            }
            std::vector<ruvia::http_header_view> headers(std::begin(kSseHeaders), std::end(kSseHeaders));
            if (sessionId) {
                headers.push_back({ "X-SSE-Session", *sessionId });
            }
            auto stream = context.stream_sse({ .headers_ = headers });
            if (co_await stream.commit() == ruvia::stream_commit_result::completed) {
                co_return;
            }
            std::map<std::string, std::pair<std::string, std::string>, std::less<>> sent;
            bool initial = true;
            bool refresh = true;
            bool recoveryPending = false;
            using Clock = std::chrono::steady_clock;
            constexpr auto kKeepaliveInterval = std::chrono::seconds(15);
            auto nextKeepalive = Clock::now() + kKeepaliveInterval;
            while (!stream.aborted() && !subscription.stop_token().stop_requested()) {
                auto changes = subscription.take();
                const bool scopeUpdated = subscription.takeScopeChanged();
                if (!subscription.ready()) {
                    refresh = true;
                    const auto woke = co_await subscription.wait(ruvia::operation_timeout(nextKeepalive));
                    if (woke == LiveWait::Stopped) {
                        co_return;
                    }
                    if (woke == LiveWait::TimedOut || Clock::now() >= nextKeepalive) {
                        std::string error;
                        try {
                            checkToken();
                        } catch (const service::common::HttpError& authError) {
                            error = live_detail::failurePayload(authError);
                        }
                        if (!error.empty()) {
                            co_await stream.write({ .data_ = error, .event_ = "error" });
                            co_return;
                        }
                        co_await context.stream().write(": keepalive\n\n");
                        nextKeepalive = Clock::now() + kKeepaliveInterval;
                    }
                    continue;
                }
                if (sessions && scopeUpdated) {
                    const auto scope = co_await sessions->loadScope(context, *sessionId, subscription.stop_token());
                    if (scope) {
                        channels = co_await resolveChannels(context, *scope);
                        appendUserChannel(channels);
                        std::set<std::string_view> activeEvents;
                        for (const auto& channel : channels) {
                            activeEvents.insert(channel.event);
                        }
                        for (auto it = sent.begin(); it != sent.end();) {
                            if (!activeEvents.contains(it->first)) {
                                it = sent.erase(it);
                            } else {
                                ++it;
                            }
                        }
                    }
                }
                recoveryPending = recoveryPending || changes.recovered;
                const bool resend = refresh || recoveryPending || changes.find(service::message::live::topic::kAuth);
                refresh = false;
                const auto generation = subscription.generation();
                std::vector<ChannelResult> payloads(channels.size());
                std::vector<bool> channelScopeChanged(channels.size(), false);
                for (std::size_t index = 0; index < channels.size(); ++index) {
                    if (subscription.stop_token().stop_requested()) {
                        co_return;
                    }
                    const auto& channel = channels[index];
                    const auto prev = sent.find(channel.event);
                    const bool scopeDiffers = prev == sent.end() || prev->second.first != channel.scopeKey;
                    channelScopeChanged[index] = scopeDiffers;
                    const auto relevant = live_detail::relevant(changes, channel);
                    if (!resend && !scopeDiffers && relevant.topics.empty()) {
                        continue;
                    }
                    if (resend || scopeDiffers || !channel.update) {
                        payloads[index] = co_await snapshot(channel);
                    } else {
                        payloads[index] = co_await update(channel, relevant);
                    }
                }
                if (subscription.stop_token().stop_requested()) {
                    co_return;
                }
                // An auth event or connection loss during an awaited DB query
                // invalidates its result too, not merely the next cached lookup.
                if (!subscription.ready() || generation != subscription.generation()) {
                    refresh = true;
                    continue;
                }
                // Recheck once per business batch after the awaited queries,
                // before writing any payload. A delayed outbox notification
                // cannot authorize delivery, and comment heartbeats do no I/O
                // against the session store.
                if (resend || scopeUpdated || std::ranges::any_of(payloads, [](const ChannelResult& result) {
                        return result.payload.has_value();
                    })) {
                    if (const auto* currentUser = context.state().try_get<AuthenticatedUser>(); currentUser && !currentUser->sessionId.empty()) {
                        std::string authFailure;
                        try {
                            const auto& port = authPort(context);
                            if (port.verifySession != nullptr) {
                                AccessTokenCheck check{
                                    AccessTokenState::valid,
                                    currentUser->userId,
                                    currentUser->expiresAt,
                                    currentUser->sessionId,
                                    currentUser->tokenVersion,
                                    currentUser->authEpoch,
                                };
                                co_await port.verifySession(context, check);
                            }
                        } catch (const service::common::HttpError& authError) {
                            authFailure = live_detail::failurePayload(authError);
                        } catch (const ruvia::db_error& error) {
                            if (subscription.stop_token().stop_requested() && error.code() == ruvia::backend_error_code::cancelled) {
                                co_return;
                            }
                            LOG_WARN << "SSE session verification failed: " << error.what();
                            authFailure = live_detail::kInterrupted;
                        } catch (const std::system_error& error) {
                            if (subscription.stop_token().stop_requested() && error.code() == std::errc::operation_canceled) {
                                co_return;
                            }
                            LOG_WARN << "SSE session verification failed: " << error.what();
                            authFailure = live_detail::kInterrupted;
                        }
                        if (!authFailure.empty()) {
                            co_await stream.write({ .data_ = authFailure, .event_ = "error" });
                            co_return;
                        }
                    }
                }
                bool closeStream = false;
                for (std::size_t index = 0; index < channels.size(); ++index) {
                    if (!subscription.ready() || generation != subscription.generation()) {
                        refresh = true;
                        break;
                    }
                    const auto& channel = channels[index];
                    const auto& result = payloads[index];
                    const auto& payload = result.payload;
                    if (!payload) {
                        continue;
                    }
                    // Recovery is observable even when the persisted state is
                    // identical; ordinary/auth duplicates remain suppressed unless
                    // the channel was newly added or its scopeKey changed.
                    const auto prev = sent.find(channel.event);
                    if (!result.terminal && !initial && !recoveryPending && !channelScopeChanged[index] &&
                        prev != sent.end() && prev->second.second == *payload) {
                        continue;
                    }
                    sent.insert_or_assign(channel.event, std::pair<std::string, std::string>{ channel.scopeKey, *payload });
                    co_await stream.write({ .data_ = *payload, .event_ = channel.event });
                    nextKeepalive = Clock::now() + kKeepaliveInterval;
                    if (result.terminal) {
                        closeStream = true;
                    }
                }
                if (closeStream) {
                    co_return;
                }
                if (refresh) {
                    continue;
                }
                recoveryPending = false;
                initial = false;
                const auto woke = co_await subscription.wait(ruvia::operation_timeout(nextKeepalive));
                if (woke == LiveWait::Stopped) {
                    co_return;
                }
                std::string error;
                try {
                    checkToken();
                } catch (const service::common::HttpError& authError) {
                    error = live_detail::failurePayload(authError);
                }
                if (!error.empty()) {
                    co_await stream.write({ .data_ = error, .event_ = "error" });
                    co_return;
                }
                if ((woke == LiveWait::TimedOut || Clock::now() >= nextKeepalive) && subscription.ready()) {
                    if (sessions) {
                        (void)co_await sessions->renew(context, *sessionId, subscription.stop_token());
                    }
                    if constexpr (std::is_invocable_r_v<ruvia::task<void>, OnKeepalive>) {
                        co_await onKeepalive();
                    } else {
                        onKeepalive();
                    }
                    co_await context.stream().write(": keepalive\n\n");
                    nextKeepalive = Clock::now() + kKeepaliveInterval;
                }
            }
        },
                                      std::move(sessionChannel));
    } catch (...) {
        failure = std::current_exception();
    }
    if (sessions) {
        try {
            co_await sessions->close(context, *sessionId);
        } catch (const std::exception& error) {
            LOG_WARN << "Live session cleanup failed: " << error.what();
        }
    }
    if (failure) {
        std::rethrow_exception(failure);
    }
}

template <typename CheckToken, typename OnKeepalive>
ruvia::task<void> serveLive(EventStreamRequest live, std::string userId, std::vector<LiveChannel> channels, CheckToken checkToken, OnKeepalive onKeepalive) {
    co_await serveLiveImpl(
        live,
        std::move(userId),
        std::move(channels),
        std::nullopt,
        std::string_view{},
        {},
        [](ruvia::context&, std::string_view) -> ruvia::task<std::vector<LiveChannel>> {
            co_return std::vector<LiveChannel>{};
        },
        std::move(checkToken),
        std::move(onKeepalive)
    );
}

template <typename CheckToken, typename ResolveChannels, typename OnKeepalive>
ruvia::task<void> serveLiveDynamic(
    EventStreamRequest live,
    std::string userId,
    std::string sessionId,
    std::string_view endpointName,
    std::vector<std::string> extraTopics,
    std::vector<LiveChannel> initialChannels,
    ResolveChannels resolveChannels,
    CheckToken checkToken,
    OnKeepalive onKeepalive
) {
    co_await serveLiveImpl(
        live,
        std::move(userId),
        std::move(initialChannels),
        std::move(sessionId),
        endpointName,
        std::move(extraTopics),
        std::move(resolveChannels),
        std::move(checkToken),
        std::move(onKeepalive)
    );
}

template <typename CheckToken, typename ResolveChannels>
ruvia::task<void> serveLiveDynamic(
    EventStreamRequest live,
    std::string userId,
    std::string sessionId,
    std::string_view endpointName,
    std::vector<std::string> extraTopics,
    std::vector<LiveChannel> initialChannels,
    ResolveChannels resolveChannels,
    CheckToken checkToken
) {
    co_await serveLiveDynamic(
        live,
        std::move(userId),
        std::move(sessionId),
        endpointName,
        std::move(extraTopics),
        std::move(initialChannels),
        std::move(resolveChannels),
        std::move(checkToken),
        [] {
        }
    );
}

template <typename CheckToken>
ruvia::task<void> serveLive(EventStreamRequest live, std::string userId, std::vector<LiveChannel> channels, CheckToken checkToken) {
    co_await serveLive(live, std::move(userId), std::move(channels), std::move(checkToken), [] {
    });
}

} // namespace service::middleware
