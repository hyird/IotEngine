#pragma once

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <exception>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include <ruvia/channel.h>
#include <ruvia/controller.h>
#include <ruvia/db_executor.h>
#include <ruvia/model_json.h>
#include <ruvia/one_shot.h>
#include <ruvia/redis_executor.h>
#include <ruvia/streaming.h>
#include <ruvia/task_scope.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/http.h"
#include "service/common/message_live.h"
#include "service/common/worker.h"
#include "service/middleware/request_context.h"
#include "service/utils/json.h"
#include "service/utils/log.h"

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

// Request-owned SSE transport, not a business reader or Worker state. Its only
// I/O is the dedicated subscription; modules retain all query/scope decisions.
class LiveSubscription final {
  public:
    LiveSubscription(ruvia::context& context, std::vector<std::string> topics, ruvia::stop_token cancellation, std::optional<std::string> sessionChannel = std::nullopt)
        : context_(context), stop_(std::move(cancellation)), topics_(std::move(topics)), sessionChannel_(std::move(sessionChannel)), wake_(ruvia::make_channel<int>(context.worker(), { .capacity_ = 1 })) {
        std::sort(topics_.begin(), topics_.end());
        topics_.erase(std::unique(topics_.begin(), topics_.end()), topics_.end());
        const auto& scope = context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels;
        for (const auto& topic : topics_) {
            channels_.push_back(service::message::live::channel(scope, topic));
        }
        if (sessionChannel_) {
            channels_.push_back(*sessionChannel_);
        }
    }

    [[nodiscard]] bool ready() const { return ready_; }

    [[nodiscard]] const ruvia::stop_token& stop_token() const { return stop_; }

    [[nodiscard]] auto generation() const { return authorization.generation(); }

    ruvia::task<LiveWait> wait(std::chrono::milliseconds timeout) {
        if (ready_ && (!pending_.empty() || scopeChanged_)) {
            co_return LiveWait::Changed;
        }
        const auto result = co_await wake_.second.receive({ .timeout_ = timeout, .stop_token_ = stop_ });
        if (failure_) {
            std::rethrow_exception(failure_);
        }
        if (result.has_value()) {
            co_return LiveWait::Changed;
        }
        co_return result.status() == ruvia::wait_status::timed_out ? LiveWait::TimedOut : LiveWait::Stopped;
    }

    [[nodiscard]] service::message::live::ChangeSet take() { return std::exchange(pending_, {}); }

    [[nodiscard]] bool takeScopeChanged() noexcept { return std::exchange(scopeChanged_, false); }

    ruvia::task<void> read(ruvia::stop_token stop) {
        bool connected = false;
        try {
            std::vector<std::string_view> names;
            for (const auto& channel : channels_) {
                names.push_back(channel);
            }
            while (!stop.stop_requested()) {
                try {
                    auto subscription = ruvia::redis(context_).with_options({ .stop_token_ = stop }).subscription();
                    co_await subscription.subscribe(names);
                    std::set<std::string_view> confirmed;
                    while (confirmed.size() != names.size()) {
                        const auto event = co_await subscription.read();
                        if (!event) {
                            if (stop.stop_requested()) {
                                co_return;
                            }
                            throw std::runtime_error("SSE subscription closed before confirmation");
                        }
                        if (const auto* confirmation = event->confirmation()) {
                            if (confirmation->kind() == ruvia::redis_pubsub_confirmation_kind::subscribed) {
                                const auto name = std::find(names.begin(), names.end(), confirmation->name());
                                if (name != names.end()) {
                                    confirmed.insert(*name);
                                }
                            }
                        } else if (const auto* message = event->message()) {
                            accept(*message);
                        }
                    }
                    // Queries already in flight may have repopulated the cache
                    // after loss was observed. Auth messages published in that
                    // unpositioned interval were not delivered to this socket.
                    // Re-establish the authorization generation before exposing
                    // readiness or allowing a recovery snapshot to use the cache.
                    authorization.invalidate();
                    ready_ = true;
                    pending_.recovered = connected;
                    connected = true;
                    notify();
                    while (const auto event = co_await subscription.read()) {
                        if (const auto* message = event->message()) {
                            accept(*message);
                        } else if (const auto* confirmation = event->confirmation(); confirmation && confirmation->kind() == ruvia::redis_pubsub_confirmation_kind::unsubscribed) {
                            throw std::runtime_error("SSE subscription was removed");
                        }
                    }
                    if (!stop.stop_requested()) {
                        throw std::runtime_error("SSE subscription closed");
                    }
                } catch (const std::exception& failure) {
                    if (stop.stop_requested()) {
                        co_return;
                    }
                    LOG_WARN << "SSE Redis subscription interrupted: " << failure.what();
                    const bool lost = std::exchange(ready_, false);
                    pending_ = {};
                    authorization.invalidate();
                    if (lost) {
                        notify();
                    }
                }
                if (!stop.stop_requested()) {
                    (void)co_await ruvia::sleep_for(context_.worker(), std::chrono::seconds(1), stop);
                }
            }
        } catch (...) {
            ready_ = false;
            authorization.invalidate();
            failure_ = std::current_exception();
            notify();
        }
    }

    AuthorizationCache authorization;

  private:
    void notify() { (void)wake_.first.send(1); }

    void accept(const ruvia::redis_pubsub_message& message) {
        if (sessionChannel_ && message.channel() == *sessionChannel_) {
            scopeChanged_ = true;
            notify();
            return;
        }
        const auto found = std::find(channels_.begin(), channels_.end(), message.channel());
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
        pending_.add(topic, message.payload());
        notify();
    }

    ruvia::context& context_;
    ruvia::stop_token stop_;
    std::vector<std::string> topics_;
    std::optional<std::string> sessionChannel_;
    std::vector<std::string> channels_;
    std::pair<ruvia::channel_sender<int>, ruvia::channel_receiver<int>> wake_;
    service::message::live::ChangeSet pending_;
    bool scopeChanged_ = false;
    std::exception_ptr failure_;
    bool ready_ = false;
};

// Always stop and join the reader before its subscription, pending values and
// request context are destroyed, including when a query or socket write fails.
template <typename Serve>
ruvia::task<void> withLiveSubscription(ruvia::context& context, std::vector<std::string> topics, ruvia::stop_token cancellation, Serve serve, std::optional<std::string> sessionChannel = std::nullopt) {
    LiveSubscription subscription(context, std::move(topics), std::move(cancellation), std::move(sessionChannel));
    const auto stop = subscription.stop_token();
    ruvia::task_scope reader(context.worker());
    const ruvia::stop_group readerStop({ reader.token(), stop });
    reader.spawn(subscription.read(readerStop.token()));
    std::exception_ptr failure;
    try {
        while (!subscription.ready() && !stop.stop_requested()) {
            if (co_await subscription.wait(std::chrono::seconds(15)) == LiveWait::Stopped) {
                break;
            }
        }
        if (subscription.ready() && !stop.stop_requested()) {
            co_await serve(subscription);
        }
    } catch (...) {
        failure = std::current_exception();
    }
    reader.request_stop();
    co_await reader.join();
    if (failure) {
        std::rethrow_exception(failure);
    }
}

namespace live_detail {

inline std::string failurePayload(const ruvia::http_error& failure) {
    const auto info = failure.info();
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

inline ruvia::task<void> deleteSessionOnWorker(ruvia::context& context, std::string sessionKey) {
    // Request-bound executors retain the cancelled HTTP stop token even after
    // with_options(). Clean up the session key on an independent job on the same Worker.
    auto [complete, done] = ruvia::make_one_shot<int>(context.worker());
    const auto posted = context.template worker_state<ruvia::web_worker_ref>().post(
        [complete = std::move(complete), key = std::move(sessionKey)](ruvia::web_worker_context& worker) mutable -> ruvia::task<void> {
            try {
                (void)co_await ruvia::redis(worker).with_options({ .timeout_ = std::chrono::seconds(1) }).del(key);
            } catch (const std::exception&) {
            }
            (void)complete.complete(1);
        }
    );
    if (!posted.accepted()) {
        co_return;
    }
    (void)co_await done.wait({ .timeout_ = std::chrono::seconds(2) });
}

} // namespace live_detail

template <typename Redis>
ruvia::task<bool> publishLiveScope(
    const Redis& redis,
    const service::message::RedisChannelScope& scope,
    std::string_view sessionId,
    std::string_view userId,
    std::string_view endpointName,
    std::string_view scopeJson,
    std::chrono::seconds ttl = std::chrono::hours(24)
) {
    static constexpr std::string_view kPublishScopeScript = R"lua(
local owner = redis.call('HGET', KEYS[1], 'owner')
local endpoint = redis.call('HGET', KEYS[1], 'endpoint')
if owner ~= ARGV[1] or endpoint ~= ARGV[2] then
    return 0
end
redis.call('HSET', KEYS[1], 'scope', ARGV[3])
redis.call('EXPIRE', KEYS[1], ARGV[4])
return redis.call('PUBLISH', KEYS[2], '')
)lua";
    const auto key = service::message::live::sessionKey(sessionId);
    const auto channel = service::message::live::sessionChannel(scope, sessionId);
    const auto ttlText = std::to_string((std::max)(std::int64_t{ 1 }, static_cast<std::int64_t>(ttl.count())));
    const std::string_view keys[]{ key, channel };
    const std::string_view args[]{ userId, endpointName, scopeJson, ttlText };
    const auto reply = co_await redis.eval(kPublishScopeScript, keys, args);
    co_return reply.kind() == ruvia::redis_value::kind_type::integer&& reply.integer() >= 1;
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
    const auto userSnapshot = context.request_state<AuthenticatedUserSnapshot>();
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
    bool sessionInitialized = false;
    std::exception_ptr failure;
    try {
        co_await withLiveSubscription(context, std::move(topics), context.stop_token(), [&](LiveSubscription& subscription) -> ruvia::task<void> {
            struct ChannelResult final {
                std::optional<std::string> payload;
                bool terminal = false;
            };
            auto isTerminal = [](const LiveChannel& channel, const ruvia::http_error& error) {
                const auto code = error.status().value();
                return code == 401 || (channel.closeOnDenied && code == 403) || (channel.closeOnNotFound && code == 404);
            };
            auto snapshot = [&](const LiveChannel& channel) -> ruvia::task<ChannelResult> {
                try {
                    RequestContext request(context, userId, subscription.stop_token());
                    request.shareAuthorization(subscription.authorization);
                    co_return ChannelResult{ co_await channel.snapshot(request), false };
                } catch (const ruvia::http_error& error) {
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
                } catch (const ruvia::http_error& error) {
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
                static constexpr std::string_view kInitSessionScript = R"lua(
redis.call('HSET', KEYS[1], 'owner', ARGV[1], 'endpoint', ARGV[2], 'scope', '{}')
return redis.call('EXPIRE', KEYS[1], ARGV[3])
)lua";
                const auto key = service::message::live::sessionKey(*sessionId);
                const auto ttlText = std::to_string(std::chrono::duration_cast<std::chrono::seconds>(std::chrono::hours(24)).count());
                const std::string_view keys[]{ key };
                const std::string_view args[]{ userId, endpointName, ttlText };
                (void)co_await ruvia::redis(context).with_options({ .stop_token_ = subscription.stop_token() }).eval(kInitSessionScript, keys, args);
                sessionInitialized = true;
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
            while (!stream.aborted() && !subscription.stop_token().stop_requested()) {
                auto changes = subscription.take();
                const bool scopeUpdated = subscription.takeScopeChanged();
                if (!subscription.ready()) {
                    refresh = true;
                    const auto woke = co_await subscription.wait(std::chrono::seconds(15));
                    if (woke == LiveWait::Stopped) {
                        co_return;
                    }
                    if (woke == LiveWait::TimedOut) {
                        std::string error;
                        try {
                            checkToken();
                        } catch (const ruvia::http_error& authError) {
                            error = live_detail::failurePayload(authError);
                        }
                        if (!error.empty()) {
                            co_await stream.write({ .data_ = error, .event_ = "error" });
                            co_return;
                        }
                        co_await context.stream().write(": keepalive\n\n");
                    }
                    continue;
                }
                if (sessionId && scopeUpdated) {
                    const auto reply = co_await ruvia::redis(context).with_options({ .stop_token_ = subscription.stop_token() }).command("HGET", service::message::live::sessionKey(*sessionId), "scope");
                    if (reply.kind() == ruvia::redis_value::kind_type::string) {
                        channels = co_await resolveChannels(context, reply.string());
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
                const auto woke = co_await subscription.wait(std::chrono::seconds(15));
                if (woke == LiveWait::Stopped) {
                    co_return;
                }
                std::string error;
                try {
                    checkToken();
                } catch (const ruvia::http_error& authError) {
                    error = live_detail::failurePayload(authError);
                }
                if (!error.empty()) {
                    co_await stream.write({ .data_ = error, .event_ = "error" });
                    co_return;
                }
                if (woke == LiveWait::TimedOut && subscription.ready()) {
                    if (sessionId) {
                        const auto ttlText = std::to_string(std::chrono::duration_cast<std::chrono::seconds>(std::chrono::hours(24)).count());
                        (void)co_await ruvia::redis(context).with_options({ .stop_token_ = subscription.stop_token() }).command("EXPIRE", service::message::live::sessionKey(*sessionId), ttlText);
                    }
                    if constexpr (std::is_invocable_r_v<ruvia::task<void>, OnKeepalive>) {
                        co_await onKeepalive();
                    } else {
                        onKeepalive();
                    }
                    co_await context.stream().write(": keepalive\n\n");
                }
            }
        },
                                      std::move(sessionChannel));
    } catch (...) {
        failure = std::current_exception();
    }
    if (sessionId && sessionInitialized) {
        try {
            co_await live_detail::deleteSessionOnWorker(context, service::message::live::sessionKey(*sessionId));
        } catch (const std::exception&) {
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
