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
#include "service/common/worker/port.h"
#include "service/infra/logging/log.h"
#include "service/middleware/auth.h"

namespace service::middleware {

EventStreamRequest::EventStreamRequest(ruvia::stream_context& source) : context(source) {
    if (!source.request().negotiate(ruvia::context_request::negotiable_field::media_type, { "text/event-stream" })) {
        service::common::fail(service::common::kNotAcceptableErrorCode, "此接口需要 text/event-stream", 406);
    }
}

namespace {

using service::message::live::ChangeSet;
namespace topic = service::message::live::topic;
using Clock = std::chrono::steady_clock;
inline constexpr ruvia::http_header_view kSseHeaders[]{ { "X-Accel-Buffering", "no" }, { "Cache-Control", "no-store" }, { "Vary", "Accept" } };
constexpr auto kKeepaliveInterval = std::chrono::seconds(15);
constexpr auto kLeaseRenewalInterval = std::chrono::seconds(15);

const service::common::LiveSessionPort& sessionPort(ruvia::context& context) {
    return service::common::requirePort<service::common::LiveSessionPort>(context, "实时订阅会话服务未装配");
}

std::string failurePayload(const service::common::HttpError& failure) {
    const auto info = failure.view();
    return ruvia::to_json(service::common::error(service::common::errorCode(info.code(), info.status().value()), info.message()));
}

std::string interrupted(std::string_view operation, const std::exception& error) {
    LOG_WARN << "SSE " << operation << " failed: " << error.what();
    return ruvia::to_json(service::common::error(service::common::kServerErrorCode, "实时订阅已中断"));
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
    Clock::time_point nextKeepalive = Clock::now() + kKeepaliveInterval;
    bool initial = true;
    bool recoveryPending = false;

    ruvia::task<void> run();
    ruvia::task<bool> commit();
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
        return { ruvia::to_json(service::common::error(service::common::kServerErrorCode, "Subscription interrupted")), true };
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
        if (update) {
            co_return ChannelResult{ co_await channel.update(request, *update) };
        }
        auto payload = co_await channel.snapshot(request);
        if (channel.renewLease) {
            // A read alone is not authorization to renew. The loop must
            // still validate the session, scope and generation.
            channel.nextRenewal = renewal == Clock::time_point::max() ? Clock::time_point::min() : renewal;
        }
        co_return ChannelResult{ std::move(payload) };
    } catch (const service::common::HttpError& error) {
        if (subscription.stop_token().stop_requested()) {
            co_return ChannelResult{};
        }
        if (!stream) {
            throw;
        }
        const auto status = error.status().value();
        if (status == 403 || (status == 404 && channel.acceptsId)) {
            channel.paused = true;
            if (channel.onDenied) {
                channel.onDenied();
            }
        }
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
    if (connected) {
        for (const auto& channel : options.channels) {
            deadline = (std::min)(deadline, channel.nextRenewal);
            if (!channel.paused && channel.refreshAt) {
                deadline = (std::min)(deadline, channel.refreshAt());
            }
        }
    }
    std::string failure;
    try {
        if (options.numbered) {
            deadline = (std::min)(deadline, options.numbered->credentialDeadline());
        }
        const auto woke = co_await subscription.wait(ruvia::operation_timeout(deadline));
        if (woke == LiveWait::Stopped || (options.numbered && Clock::now() >= expires)) {
            co_return false;
        }
        const auto now = Clock::now();
        if (options.numbered) {
            (void)options.numbered->credentialDeadline();
        } else if (connected || now >= nextKeepalive) {
            options.checkToken();
        }
        if (Clock::now() < nextKeepalive) {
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

ruvia::task<void> live_detail::publishScope(ruvia::context& context, service::common::LiveSessionRef session, std::string scope) {
    try {
        if (!co_await sessionPort(context).publishScope(context, session, std::move(scope))) {
            common::fail(common::kNotFoundErrorCode, "实时订阅会话不存在或已关闭", 404);
        }
    } catch (const std::system_error& error) {
        if (error.code() == std::errc::timed_out) {
            common::fail(common::kGatewayTimeoutErrorCode, "实时订阅范围更新超时", 504);
        }
        if (error.code() == std::errc::resource_unavailable_try_again || error.code() == std::errc::operation_canceled) {
            common::fail(common::kServiceUnavailableErrorCode, "实时订阅服务暂不可用", 503);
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
    const auto userSnapshot = options.numbered ? AuthenticatedUserSnapshot{} : context.state().get<AuthenticatedUserSnapshot>();
    appendUserChannel(options.channels, userSnapshot, options.userId);
    // Access keys have their own authorization projection and invalidations.
    if (!options.numbered) {
        extraTopics.emplace_back(topic::kAuth);
    }
    for (const auto& channel : options.channels) {
        extraTopics.insert(extraTopics.end(), channel.topics.begin(), channel.topics.end());
    }
    LiveSubscription subscription(context, std::move(extraTopics), options.channels, context.stop_token());
    while (!subscription.ready()) {
        if (co_await subscription.wait() == LiveWait::Stopped) {
            co_return;
        }
    }
    if (subscription.stop_token().stop_requested()) {
        co_return;
    }
    if (!options.numbered) {
        options.checkToken();
    }
    std::shared_ptr<common::LiveSessionPort::Registration> registration;
    if (options.sessionId) {
        registration = sessionPort(context).open(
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
