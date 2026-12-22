#include "service/middleware/live/live.stream.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <exception>
#include <iterator>
#include <map>
#include <system_error>

#include <ruvia/entity_storage.h>
#include <ruvia/http_header.h>
#include <ruvia/operation_options.h>

#include "service/common/http/http.h"
#include "service/common/worker/identity.h"
#include "service/middleware/auth.h"
#include "service/utils/log.h"

namespace service::middleware {

EventStreamRequest::EventStreamRequest(ruvia::context& source) : context(source) {
    if (!source.request().negotiate(ruvia::context_request::negotiable_field::media_type, { "text/event-stream" })) {
        service::common::fail(service::common::kNotAcceptableErrorCode, "此接口需要 text/event-stream", 406);
    }
}

namespace {

using service::message::live::ChangeSet;
using Clock = std::chrono::steady_clock;
inline constexpr ruvia::http_header_view kSseHeaders[]{ { "X-Accel-Buffering", "no" }, { "Cache-Control", "no-store" }, { "Vary", "Accept" } };
constexpr auto kKeepaliveInterval = std::chrono::seconds(15);

const service::common::LiveSessionPort& sessionPort(ruvia::context& context) {
    const auto& port = context.worker_state<service::common::LiveSessionPort>();
    if (!port.initialize || !port.loadScope || !port.renew || !port.close || !port.publishScope) {
        service::common::fail(service::common::kServiceUnavailableErrorCode, "实时订阅会话服务未装配", 503);
    }
    return port;
}

std::string failurePayload(const service::common::HttpError& failure) {
    const auto info = failure.view();
    return modelJson(service::common::error(service::common::errorCode(info.code(), info.status().value()), info.message()));
}

std::string interrupted(std::string_view operation, const std::exception& error) {
    LOG_WARN << "SSE " << operation << " failed: " << error.what();
    return R"({"code":10004,"message":"实时订阅已中断"})";
}

// Both Ruvia database and Redis failures derive from std::system_error.
bool cancelled(const LiveSubscription& subscription, const std::system_error& error) {
    return subscription.stop_token().stop_requested() &&
        (error.code() == ruvia::backend_error_code::cancelled || error.code() == std::errc::operation_canceled);
}

void appendUserChannel(std::vector<LiveChannel>& channels, const AuthenticatedUserSnapshot& user) {
    if (user.query) {
        channels.push_back({ "user", {}, user.query, {} });
    }
}

ruvia::sse_writer openStream(ruvia::context& context, const std::optional<std::string>& sessionId) {
    if (!sessionId) {
        return context.stream_sse({ .headers_ = kSseHeaders });
    }
    std::array<ruvia::http_header_view, std::size(kSseHeaders) + 1> headers;
    std::ranges::copy(kSseHeaders, headers.begin());
    headers.back() = { "X-SSE-Session", *sessionId };
    return context.stream_sse({ .headers_ = headers });
}

struct SentEvent final {
    std::string scopeKey;
    std::string payload;
};

struct ChannelResult final {
    std::optional<std::string> payload;
    bool terminal = false;
};

struct PendingEvent final {
    const LiveChannel& channel;
    std::string payload;
    bool terminal;
    bool scopeChanged;
};

// One committed response on its accepting Worker. A batch borrows channels
// until all its writes finish; only the next batch can replace the scope.
struct StreamLoop final {
    ruvia::context& context;
    live_detail::StreamOptions& options;
    const AuthenticatedUserSnapshot& userSnapshot;
    const service::common::LiveSessionPort* sessions;
    LiveSubscription& subscription;
    std::optional<ruvia::sse_writer> stream{};
    Clock::time_point expires = options.numbered ? Clock::now() + options.numbered->lifetime : Clock::time_point::max();
    std::uint64_t revision = 0;

    std::map<std::string, SentEvent, std::less<>> sent{};
    std::vector<PendingEvent> batch{};
    Clock::time_point nextKeepalive = Clock::now() + kKeepaliveInterval;
    bool initial = true;
    bool recoveryPending = false;

    ruvia::task<void> run();
    ruvia::task<bool> commit();
    ruvia::task<void> writeNumbered(const PendingEvent& event);
    ChannelResult queryFailure(std::string_view operation, const std::exception& error) const;
    ruvia::task<void> reloadScope();
    ruvia::task<ChannelResult> execute(const LiveChannel& channel, const ChangeSet* update);
    ruvia::task<void> collect(const ChangeSet& changes, bool resend);
    ruvia::task<bool> verifySession();
    ruvia::task<bool> waitForChange(bool connected);
};

ruvia::task<bool> StreamLoop::commit() {
    stream.emplace(openStream(context, options.sessionId));
    co_return co_await stream->commit() == ruvia::stream_commit_result::body;
}

ruvia::task<void> StreamLoop::writeNumbered(const PendingEvent& event) {
    if (event.terminal) {
        co_await stream->write({ .data_ = event.payload, .event_ = "error" });
        co_return;
    }
    const auto id = std::to_string(++revision);
    co_await stream->write({ .data_ = event.payload, .event_ = event.channel.event, .id_ = id, .retry_ = revision == 1 ? std::optional<std::chrono::milliseconds>(std::chrono::seconds(1)) : std::nullopt });
}

ChannelResult StreamLoop::queryFailure(std::string_view operation, const std::exception& error) const {
    if (options.numbered) {
        LOG_WARN << "Public SSE query failed: " << error.what();
        return { R"({"code":10004,"message":"Subscription interrupted"})", true };
    }
    return { interrupted(operation, error) };
}

ruvia::task<void> StreamLoop::reloadScope() {
    const auto scope = co_await sessions->loadScope(context, *options.sessionId, subscription.stop_token());
    if (!scope) {
        co_return;
    }
    options.channels = co_await options.resolveChannels(context, *scope);
    appendUserChannel(options.channels, userSnapshot);
    std::erase_if(sent, [this](const auto& entry) {
        return std::ranges::find(options.channels, entry.first, &LiveChannel::event) == options.channels.end();
    });
}

ruvia::task<ChannelResult> StreamLoop::execute(const LiveChannel& channel, const ChangeSet* update) {
    const auto operation = update ? "update" : "snapshot";
    try {
        RequestContext request(context, options.userId, subscription.stop_token());
        request.shareAuthorization(subscription.authorization);
        if (update) {
            co_return ChannelResult{ co_await channel.update(request, *update) };
        }
        co_return ChannelResult{ co_await channel.snapshot(request) };
    } catch (const service::common::HttpError& error) {
        if (subscription.stop_token().stop_requested()) {
            co_return ChannelResult{};
        }
        if (!stream) {
            throw;
        }
        const auto status = error.status().value();
        const bool terminal = options.numbered || status == 401 || (channel.closeOnDenied && status == 403) || (channel.closeOnNotFound && status == 404);
        co_return ChannelResult{ failurePayload(error), terminal };
    } catch (const std::system_error& error) {
        if (cancelled(subscription, error)) {
            co_return ChannelResult{};
        }
        if (!stream) {
            throw;
        }
        co_return queryFailure(operation, error);
    } catch (const std::exception& error) {
        if (!stream) {
            throw;
        }
        co_return queryFailure(operation, error);
    }
}

ruvia::task<void> StreamLoop::collect(const ChangeSet& changes, bool resend) {
    for (const auto& channel : options.channels) {
        if (subscription.stop_token().stop_requested()) {
            co_return;
        }
        const auto prev = sent.find(channel.event);
        const bool scopeChanged = options.numbered ? revision == 0 : prev == sent.end() || prev->second.scopeKey != channel.scopeKey;
        ChangeSet relevant;
        if (!resend && !scopeChanged) {
            if (!channel.update) {
                if (std::ranges::none_of(channel.topics, [&changes](const auto& topic) {
                        return changes.find(topic) != nullptr;
                    })) {
                    continue;
                }
            } else {
                for (const auto& topic : channel.topics) {
                    if (const auto* ids = changes.find(topic)) {
                        relevant.topics.emplace(topic, *ids);
                    }
                }
                if (relevant.empty()) {
                    continue;
                }
            }
        }
        auto result = co_await execute(channel, relevant.empty() ? nullptr : &relevant);
        if (result.payload) {
            batch.push_back({ channel, std::move(*result.payload), result.terminal, scopeChanged });
        }
    }
}

// Recheck once per business batch after all awaited queries, before delivery.
// A delayed outbox notification cannot authorize delivery. Comment heartbeats
// never consult the authentication store.
ruvia::task<bool> StreamLoop::verifySession() {
    const auto* user = context.state().try_get<AuthenticatedUser>();
    if (!user || user->sessionId.empty()) {
        co_return true;
    }
    std::string failure;
    try {
        const auto& port = authPort(context);
        if (port.verifySession) {
            AccessTokenCheck check{ AccessTokenState::valid, user->userId, user->expiresAt, user->sessionId, user->tokenVersion, user->authEpoch };
            co_await port.verifySession(context, check);
        }
        co_return true;
    } catch (const service::common::HttpError& error) {
        failure = failurePayload(error);
    } catch (const std::system_error& error) {
        if (cancelled(subscription, error)) {
            co_return false;
        }
        failure = interrupted("session verification", error);
    }
    co_await stream->write({ .data_ = failure, .event_ = "error" });
    co_return false;
}

ruvia::task<bool> StreamLoop::waitForChange(bool connected) {
    auto deadline = (std::min)(expires, nextKeepalive);
    std::string failure;
    try {
        if (options.numbered) {
            deadline = (std::min)(deadline, options.numbered->credentialDeadline());
        }
        const auto woke = co_await subscription.wait(ruvia::operation_timeout(deadline));
        if (woke == LiveWait::Stopped || (options.numbered && Clock::now() >= expires)) {
            co_return false;
        }
        const bool due = Clock::now() >= nextKeepalive;
        if (options.numbered) {
            (void)options.numbered->credentialDeadline();
        } else if (connected || due) {
            options.checkToken();
        }
        if (!due) {
            co_return true;
        }
    } catch (const common::HttpError& error) {
        if (!stream) {
            throw;
        }
        failure = failurePayload(error);
    }
    if (!failure.empty()) {
        co_await stream->write({ .data_ = failure, .event_ = "error" });
        co_return false;
    }
    if (!stream) {
        nextKeepalive = Clock::now() + kKeepaliveInterval;
        co_return true;
    }
    if (connected) {
        if (!subscription.ready()) {
            co_return true;
        }
        if (sessions) {
            (void)co_await sessions->renew(context, *options.sessionId, subscription.stop_token());
        }
        if (options.asyncKeepalive) {
            co_await options.asyncKeepalive();
        } else if (options.keepalive) {
            options.keepalive();
        }
    }
    co_await context.stream().write(": keepalive\n\n");
    nextKeepalive = Clock::now() + kKeepaliveInterval;
    co_return true;
}

ruvia::task<void> StreamLoop::run() {
    if (!options.numbered && !co_await commit()) {
        co_return;
    }
    bool refresh = true;
    while ((!stream || !stream->aborted()) && !subscription.stop_token().stop_requested() && (!options.numbered || Clock::now() < expires)) {
        if (!subscription.ready()) {
            refresh = true;
            if (!co_await waitForChange(false)) {
                co_return;
            }
            continue;
        }
        batch.clear();
        auto changes = subscription.take();
        const bool scopeUpdated = subscription.takeScopeChanged();
        if (sessions && scopeUpdated) {
            co_await reloadScope();
        }
        recoveryPending = recoveryPending || changes.recovered;
        const bool resend = refresh || recoveryPending || changes.find(service::message::live::topic::kAuth);
        refresh = false;
        const auto generation = subscription.generation();
        co_await collect(changes, resend);
        if (subscription.stop_token().stop_requested()) {
            co_return;
        }
        // Loss or invalidation during any awaited query or write also makes
        // the rest of this batch stale, not just the cached permission facts.
        const auto current = [this, generation] {
            return subscription.ready() && generation == subscription.generation();
        };
        if (!current()) {
            refresh = true;
            continue;
        }
        if (!stream && !batch.empty() && !co_await commit()) {
            co_return;
        }
        if (!options.numbered && (resend || scopeUpdated || !batch.empty()) && !co_await verifySession()) {
            co_return;
        }
        bool closeStream = false;
        for (auto& event : batch) {
            if (!current()) {
                refresh = true;
                break;
            }
            if (options.numbered) {
                co_await writeNumbered(event);
                if (event.terminal) {
                    co_return;
                }
                nextKeepalive = Clock::now() + kKeepaliveInterval;
                continue;
            }
            const auto& channel = event.channel;
            auto& previous = sent[channel.event];
            // Recovery and scope changes are observable even for equal data.
            if (!event.terminal && !initial && !recoveryPending && !event.scopeChanged && previous.payload == event.payload) {
                continue;
            }
            previous.scopeKey = channel.scopeKey;
            previous.payload = std::move(event.payload);
            co_await stream->write({ .data_ = previous.payload, .event_ = channel.event });
            nextKeepalive = Clock::now() + kKeepaliveInterval;
            closeStream = closeStream || event.terminal;
        }
        if (closeStream) {
            co_return;
        }
        if (refresh) {
            continue;
        }
        recoveryPending = false;
        initial = false;
        if (!co_await waitForChange(true)) {
            co_return;
        }
    }
}

} // namespace

ruvia::task<void> live_detail::publishScope(ruvia::context& context, service::common::LiveSessionRef session, std::string scope) {
    if (!co_await sessionPort(context).publishScope(context, session, std::move(scope))) {
        service::common::fail(service::common::kNotFoundErrorCode, "实时订阅会话不存在或已关闭", 404);
    }
}

ruvia::task<void> serveNumberedSnapshots(ruvia::context& context, LiveChannel channel, SnapshotStream policy) {
    live_detail::StreamOptions options{};
    options.channels.push_back(std::move(channel));
    options.numbered.emplace(std::move(policy));
    return live_detail::serve(context, std::move(options), {});
}

ruvia::task<void> live_detail::serve(ruvia::context& context, StreamOptions options, std::vector<std::string> extraTopics) {
    const auto userSnapshot = options.numbered ? AuthenticatedUserSnapshot{} : context.state().get<AuthenticatedUserSnapshot>();
    appendUserChannel(options.channels, userSnapshot);
    // LiveSubscription deduplicates the combined static and dynamic topics.
    extraTopics.emplace_back(service::message::live::topic::kAuth);
    for (const auto& channel : options.channels) {
        extraTopics.insert(extraTopics.end(), channel.topics.begin(), channel.topics.end());
    }
    std::optional<std::string> sessionChannel;
    if (options.sessionId) {
        const auto& scope = context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels;
        sessionChannel = service::message::live::sessionChannel(scope, *options.sessionId);
    }
    const service::common::LiveSessionPort* sessions = nullptr;
    auto run = [&context, &options, &userSnapshot, &sessions](LiveSubscription& subscription) -> ruvia::task<void> {
        if (!options.numbered) {
            options.checkToken();
        }
        if (options.sessionId) {
            const auto& port = sessionPort(context);
            co_await port.initialize(context, { *options.sessionId, options.userId, options.endpointName }, subscription.stop_token());
            sessions = &port;
        }
        StreamLoop loop{ context, options, userSnapshot, sessions, subscription };
        co_await loop.run();
    };
    std::exception_ptr failure;
    try {
        co_await withLiveSubscription(context, std::move(extraTopics), context.stop_token(), std::move(run), std::move(sessionChannel));
    } catch (...) {
        failure = std::current_exception();
    }
    if (sessions) {
        try {
            co_await sessions->close(context, *options.sessionId);
        } catch (const std::exception& error) {
            LOG_WARN << "Live session cleanup failed: " << error.what();
        }
    }
    if (failure) {
        std::rethrow_exception(failure);
    }
}

} // namespace service::middleware
