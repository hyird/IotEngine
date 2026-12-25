#include "service/middleware/live/live.stream.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <exception>
#include <iterator>
#include <map>
#include <memory>
#include <system_error>

#include <ruvia/entity_storage.h>
#include <ruvia/http_header.h>
#include <ruvia/operation_options.h>

#include "service/common/http/http.h"
#include "service/infra/logging/log.h"
#include "service/middleware/auth.h"

namespace service::middleware {

service::common::Result<EventStreamRequest> EventStreamRequest::negotiate(ruvia::stream_context& source) {
    if (!source.request().negotiate(ruvia::context_request::negotiable_field::media_type, { "text/event-stream" })) {
        return service::common::err(service::common::kNotAcceptableErrorCode, "此接口需要 text/event-stream", 406);
    }
    return EventStreamRequest(source);
}

namespace {

using service::message::live::ChangeSet;
namespace topic = service::message::live::topic;
using Clock = std::chrono::steady_clock;
inline constexpr ruvia::http_header_view kSseHeaders[]{ { "X-Accel-Buffering", "no" }, { "Cache-Control", "no-store, no-transform" }, { "Vary", "Accept" } };
constexpr auto kKeepaliveInterval = std::chrono::seconds(15);
constexpr auto kLeaseRenewalInterval = std::chrono::seconds(15);

service::common::Result<const service::common::LiveSessionPort*> sessionPort(ruvia::context& context) {
    const auto& port = context.worker_state<service::common::LiveSessionPort>();
    if (!port) {
        return service::common::err(service::common::kServiceUnavailableErrorCode, "实时订阅会话服务未装配", 503);
    }
    return &port;
}

service::common::Result<void> checkAuth(ruvia::context& context) {
    const auto user = tryRequireAuth(context);
    if (!user) {
        return service::common::err(user.error());
    }
    return {};
}

std::string failurePayload(const service::common::DomainError& failure) {
    const std::string_view text = failure.message.empty() ? std::string_view("请求失败") : std::string_view(failure.message);
    return ruvia::to_json(service::common::errorView(failure.code, text));
}

std::string interrupted(std::string_view operation, const std::exception& error) {
    LOG_WARN << "SSE " << operation << " failed: " << error.what();
    return ruvia::to_json(service::common::errorView(service::common::kServerErrorCode, "实时订阅已中断"));
}

// Both Ruvia database and Redis failures derive from std::system_error.
bool cancelled(const LiveSubscription& subscription, const std::system_error& error) {
    return subscription.stop_token().stop_requested() &&
        (error.code() == ruvia::backend_error_code::cancelled || error.code() == std::errc::operation_canceled);
}

void appendUserChannel(std::vector<LiveChannel>& channels, const AuthenticatedUserSnapshot& user, const std::string& userId) {
    if (user.query) {
        channels.push_back({ "user", { std::string(topic::kUserProfile) }, user.query, {} });
        channels.back().acceptsId = [&userId](std::string_view, std::string_view id) {
            return id == userId;
        };
    }
}

ruvia::sse_head openStream(ruvia::stream_context& context, const std::optional<std::string>& sessionId) {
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
    ruvia::stream_context& context;
    live_detail::StreamOptions& options;
    const AuthenticatedUserSnapshot& userSnapshot;
    LiveSubscription& subscription;
    // No PUT yet: the GET's initial channels remain authoritative. A PUT of
    // "{}" is a real replacement and must not be mistaken for the initial view.
    std::optional<std::string> scope{};
    std::optional<ruvia::sse_writer> stream{};
    Clock::time_point expires = options.numbered ? Clock::now() + options.numbered->lifetime : Clock::time_point::max();
    std::uint64_t revision = 0;

    std::map<std::string, SentEvent, std::less<>> sent{};
    std::vector<PendingEvent> batch{};
    std::optional<service::common::DomainError> preCommitFailure{};
    Clock::time_point nextKeepalive = Clock::now() + kKeepaliveInterval;
    bool initial = true;
    bool recoveryPending = false;

    ruvia::task<void> run();
    ruvia::task<bool> commit();
    ruvia::task<bool> failStream(const service::common::DomainError& error);
    ruvia::task<void> writeNumbered(const PendingEvent& event);
    ChannelResult queryFailure(std::string_view operation, const std::exception& error) const;
    ruvia::task<void> reloadScope();
    ruvia::task<ChannelResult> execute(LiveChannel& channel, const ChangeSet* update);
    ruvia::task<void> collect(const ChangeSet& changes, bool resend);
    ruvia::task<bool> verifySession();
    ruvia::task<bool> waitForChange(bool connected);
};

ruvia::task<bool> StreamLoop::commit() {
    auto writer = co_await openStream(context, options.sessionId).commit();
    if (!writer) {
        co_return false;
    }
    stream.emplace(std::move(*writer));
    co_return true;
}

ruvia::task<bool> StreamLoop::failStream(const service::common::DomainError& error) {
    if (!stream) {
        context.respond(service::common::errorResponse(context, error));
        co_return false;
    }
    const auto payload = failurePayload(error);
    co_await stream->write({ .data_ = std::string_view(payload), .event_ = "error" });
    co_return false;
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
        return { ruvia::to_json(service::common::errorView(service::common::kServerErrorCode, "Subscription interrupted")), true };
    }
    return { interrupted(operation, error) };
}

ruvia::task<void> StreamLoop::reloadScope() {
    auto next = co_await options.resolveChannels(context, *scope);
    appendUserChannel(next, userSnapshot, options.userId);
    for (auto& channel : next) {
        const auto previous = std::ranges::find(options.channels, channel.event, &LiveChannel::event);
        if (previous != options.channels.end() && previous->scopeKey == channel.scopeKey) {
            channel.paused = previous->paused;
            channel.nextRenewal = previous->nextRenewal;
        }
    }
    options.channels = std::move(next);
    std::erase_if(sent, [this](const auto& entry) {
        return std::ranges::find(options.channels, entry.first, &LiveChannel::event) == options.channels.end();
    });
}

ruvia::task<ChannelResult> StreamLoop::execute(LiveChannel& channel, const ChangeSet* update) {
    const auto operation = update ? "update" : "snapshot";
    channel.paused = false;
    const auto renewal = channel.nextRenewal;
    channel.nextRenewal = Clock::time_point::max();
    try {
        RequestContext request(context, options.userId, subscription.stop_token());
        request.shareAuthorization(subscription.authorization);
        std::optional<service::common::DomainError> failure;
        if (update) {
            auto result = co_await channel.update(request, *update);
            if (result) {
                co_return ChannelResult{ std::move(*result) };
            }
            failure.emplace(std::move(result.error()));
        } else {
            auto result = co_await channel.snapshot(request);
            if (result) {
                if (channel.renewLease) {
                    // A read alone is not authorization to renew. The loop must
                    // still validate the session, scope and generation.
                    channel.nextRenewal = renewal == Clock::time_point::max() ? Clock::time_point::min() : renewal;
                }
                co_return ChannelResult{ std::move(*result) };
            }
            failure.emplace(std::move(result.error()));
        }
        if (subscription.stop_token().stop_requested()) {
            co_return ChannelResult{};
        }
        if (!stream) {
            preCommitFailure = std::move(*failure);
            co_return ChannelResult{};
        }
        const auto status = failure->status;
        if (status == 403 || (status == 404 && channel.acceptsId)) {
            channel.paused = true;
            if (channel.onDenied) {
                channel.onDenied();
            }
        }
        const bool terminal = options.numbered || status == 401 || (channel.closeOnDenied && status == 403) || (channel.closeOnNotFound && status == 404);
        co_return ChannelResult{ failurePayload(*failure), terminal };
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
    for (auto& channel : options.channels) {
        if (subscription.stop_token().stop_requested() || subscription.scopePending()) {
            co_return;
        }
        const auto prev = sent.find(channel.event);
        const bool scopeChanged = options.numbered ? revision == 0 : prev == sent.end() || prev->second.scopeKey != channel.scopeKey;
        ChangeSet relevant;
        const bool expired = !channel.paused && channel.refreshAt && channel.refreshAt() <= Clock::now();
        if (!resend && !scopeChanged && !expired) {
            bool matched = false;
            for (const auto& name : channel.topics) {
                if (channel.paused && name != channel.accessTopic) {
                    continue;
                }
                const auto* ids = changes.find(name);
                if (!ids || (*ids && channel.acceptsId && std::ranges::none_of(**ids, [&](const auto& id) {
                        return channel.acceptsId(name, id);
                    }))) {
                    continue;
                }
                matched = true;
                if (!channel.update || channel.paused) {
                    break;
                }
                relevant.topics.emplace(name, *ids);
            }
            if (!matched) {
                continue;
            }
        }
        auto result = co_await execute(channel, relevant.empty() ? nullptr : &relevant);
        if (preCommitFailure) {
            co_return;
        }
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
        const auto port = authPort(context);
        if (!port) {
            failure = failurePayload(port.error());
        } else if ((*port)->verifySession) {
            AccessTokenCheck check{ AccessTokenState::valid, user->userId, user->expiresAt, user->sessionId, user->tokenVersion, user->authEpoch };
            if (auto verified = co_await (*port)->verifySession(context, check); !verified) {
                failure = failurePayload(verified.error());
            } else {
                co_return true;
            }
        } else {
            co_return true;
        }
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
    if (connected) {
        for (const auto& channel : options.channels) {
            deadline = (std::min)(deadline, channel.nextRenewal);
            if (!channel.paused && channel.refreshAt) {
                deadline = (std::min)(deadline, channel.refreshAt());
            }
        }
    }
    if (options.numbered) {
        const auto credential = options.numbered->credentialDeadline();
        if (!credential) {
            co_return co_await failStream(credential.error());
        }
        deadline = (std::min)(deadline, *credential);
    }
    const auto woke = co_await subscription.wait(ruvia::operation_timeout(deadline));
    if (woke == LiveWait::Stopped || (options.numbered && Clock::now() >= expires)) {
        co_return false;
    }
    const auto now = Clock::now();
    if (options.numbered) {
        if (const auto credential = options.numbered->credentialDeadline(); !credential) {
            co_return co_await failStream(credential.error());
        }
    } else if (connected || now >= nextKeepalive) {
        const auto checked = options.checkToken ? options.checkToken() : checkAuth(context);
        if (!checked) {
            co_return co_await failStream(checked.error());
        }
    }
    if (Clock::now() < nextKeepalive) {
        co_return true;
    }
    if (stream) {
        co_await stream->write_comment("keepalive");
    }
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
        const auto generation = subscription.generation();
        const auto current = [this, generation] {
            return subscription.ready() && generation == subscription.generation() && !subscription.scopePending();
        };
        const bool scopeUpdated = subscription.scopePending();
        if (scopeUpdated) {
            scope = subscription.takeScope();
        }
        recoveryPending = recoveryPending || changes.recovered;
        if (scope && (scopeUpdated || changes.recovered)) {
            co_await reloadScope();
            if (!current()) {
                refresh = true;
                continue;
            }
        }
        const bool resend = refresh || recoveryPending || changes.find(service::message::live::topic::kAuth);
        refresh = false;
        co_await collect(changes, resend);
        if (subscription.stop_token().stop_requested()) {
            co_return;
        }
        if (preCommitFailure) {
            context.respond(service::common::errorResponse(context, *preCommitFailure));
            co_return;
        }
        // Loss or invalidation during any awaited query or write also makes
        // the rest of this batch stale, not just the cached permission facts.
        if (!current()) {
            refresh = true;
            continue;
        }
        if (!stream && !batch.empty() && !co_await commit()) {
            co_return;
        }
        const auto now = Clock::now();
        const bool renew = std::ranges::any_of(options.channels, [now](const auto& channel) {
            return channel.nextRenewal <= now;
        });
        if (!options.numbered && (resend || scopeUpdated || renew || !batch.empty()) && !co_await verifySession()) {
            co_return;
        }
        if (renew) {
            for (auto& channel : options.channels) {
                if (channel.nextRenewal <= now && current()) {
                    co_await channel.renewLease(context);
                    channel.nextRenewal = Clock::now() + kLeaseRenewalInterval;
                }
            }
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
        if (refresh || !current()) {
            refresh = true;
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

ruvia::task<service::common::Result<void>> live_detail::publishScope(ruvia::context& context, service::common::LiveSessionRef session, std::string scope) {
    const auto port = sessionPort(context);
    if (!port) {
        co_return service::common::err(port.error());
    }
    try {
        if (!co_await (*port)->publishScope(context, session, std::move(scope))) {
            co_return service::common::err(common::kNotFoundErrorCode, "实时订阅会话不存在或已关闭", 404);
        }
        co_return service::common::Result<void>{};
    } catch (const std::system_error& error) {
        if (error.code() == std::errc::timed_out) {
            co_return service::common::err(common::kGatewayTimeoutErrorCode, "实时订阅范围更新超时", 504);
        }
        if (error.code() == std::errc::resource_unavailable_try_again || error.code() == std::errc::operation_canceled) {
            co_return service::common::err(common::kServiceUnavailableErrorCode, "实时订阅服务暂不可用", 503);
        }
        throw;
    }
}

ruvia::task<void> serveNumberedSnapshots(ruvia::stream_context& context, LiveChannel channel, SnapshotStream policy) {
    live_detail::StreamOptions options{};
    options.channels.push_back(std::move(channel));
    options.numbered.emplace(std::move(policy));
    return live_detail::serve(context, std::move(options), {});
}

ruvia::task<void> live_detail::serve(ruvia::stream_context& context, StreamOptions options, std::vector<std::string> extraTopics) {
    auto hub = context.worker_state<std::shared_ptr<service::common::LivePort>>();
    if (!hub) {
        context.respond(service::common::errorResponse(context, service::common::DomainError::of(service::common::kServiceUnavailableErrorCode, "实时订阅服务未装配", 503)));
        co_return;
    }
    const auto userSnapshot = options.numbered ? AuthenticatedUserSnapshot{} : context.state().get<AuthenticatedUserSnapshot>();
    appendUserChannel(options.channels, userSnapshot, options.userId);
    // Access keys have their own authorization projection and invalidations.
    if (!options.numbered) {
        extraTopics.emplace_back(topic::kAuth);
    }
    for (const auto& channel : options.channels) {
        extraTopics.insert(extraTopics.end(), channel.topics.begin(), channel.topics.end());
    }
    LiveSubscription subscription(context, std::move(hub), std::move(extraTopics), options.channels, context.stop_token());
    while (!subscription.ready()) {
        if (co_await subscription.wait() == LiveWait::Stopped) {
            co_return;
        }
    }
    if (subscription.stop_token().stop_requested()) {
        co_return;
    }
    if (!options.numbered) {
        const auto checked = options.checkToken ? options.checkToken() : checkAuth(context);
        if (!checked) {
            context.respond(service::common::errorResponse(context, checked.error()));
            co_return;
        }
    }
    std::shared_ptr<common::LiveSessionPort::Registration> registration;
    if (options.sessionId) {
        const auto port = sessionPort(context);
        if (!port) {
            context.respond(service::common::errorResponse(context, port.error()));
            co_return;
        }
        registration = (*port)->open(
            context,
            { *options.sessionId, options.userId, options.endpointName },
            [&subscription](std::string scope) {
                return subscription.replaceScope(std::move(scope));
            }
        );
    }
    StreamLoop loop{ context, options, userSnapshot, subscription };
    co_await loop.run();
}

} // namespace service::middleware
