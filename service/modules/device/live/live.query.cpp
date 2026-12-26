#include "service/modules/device/live/live.query.h"

#include <algorithm>
#include <cctype>
#include <cstddef>
#include <functional>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/model_json.h>
#include <ruvia/model_schema.h>
#include <ruvia/redis_executor.h>

#include "service/common/http/http.h"
#include "service/common/live/live.message.h"
#include "service/common/types/uuid.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/middleware/auth.h"
#include "service/middleware/live/live.stream.h"
#include "service/middleware/permission.h"
#include "service/modules/command/command.service.h"
#include "service/modules/device/debug/debug.service.h"
#include "service/modules/device/group/group.service.h"
#include "service/modules/device/query/query.service.h"
#include "service/modules/system/role/role.service.h"

namespace service::device {

namespace {

namespace topic = service::message::live::topic;
using service::message::live::ChangeSet;
using service::middleware::LiveChannel;
using service::middleware::LiveCollection;
using service::middleware::RequestContext;

// Devices whose rows the changes may alter; nullopt when a topic changed as
// a whole. Link, protocol, edge and group ids map to the devices showing them.
ruvia::task<std::optional<ChangeSet::Ids>> changedDevices(RequestContext& request, const ChangeSet& changes, const LiveCollection& visible) {
    ChangeSet::Ids devices;
    std::vector<std::string> links;
    std::vector<std::string> protocols;
    std::vector<std::string> nodes;
    std::vector<std::string> groups;
    for (const auto& [name, ids] : changes.topics) {
        // Runtime updates cannot grant visibility. Configuration in the
        // same batch must still discover newly visible devices.
        if (name == topic::kDeviceRealtime || name == topic::kDeviceState) {
            if (!ids) {
                visible.appendIds(devices);
            } else {
                for (const auto& id : *ids) {
                    if (visible.contains(id)) {
                        devices.insert(id);
                    }
                }
            }
            continue;
        }
        if (!ids) {
            co_return std::nullopt;
        }
        auto* related = name == topic::kLink ? &links
            : name == topic::kProtocol       ? &protocols
            : name == topic::kEdge           ? &nodes
            : name == topic::kDeviceGroup    ? &groups
                                             : nullptr;
        if (related != nullptr) {
            related->insert(related->end(), ids->begin(), ids->end());
        } else {
            devices.insert(ids->begin(), ids->end());
        }
    }
    if (links.empty() && protocols.empty() && nodes.empty() && groups.empty()) {
        co_return devices;
    }
    for (auto& id : co_await DeviceQueryService::devicesReferencing(request, links, protocols, nodes, groups)) {
        devices.insert(std::move(id));
    }
    co_return devices;
}

template <typename Page>
std::string assignPage(LiveCollection& visible, const Page& page) {
    return visible.assignPage(LiveCollection::modelRows(page.template get<"list">().value()), page.template get<"total">().value());
}

// Only after devices has been encoded can its telemetry be moved into the
// narrower wire model. Realtime has its own canonical UUID order.
std::string assignRealtime(LiveCollection& visible, DevicePageDataDto& page) {
    auto& items = page.ensure<"list">();
    std::vector<LiveCollection::Row> rows;
    rows.reserve(items.size());
    for (auto& device : items) {
        DeviceRealtimeDto realtime;
        ruvia::visit_model_fields(realtime, [&](auto descriptor, auto& slot) {
            constexpr auto field = decltype(descriptor)::source_name;
            if (auto value = std::move(device).take<field>()) {
                slot.assign(std::move(*value));
            }
        });
        auto value = ruvia::json_value::from(realtime);
        rows.push_back({ std::move(realtime).take<"id">().value().take_string(), std::move(value) });
    }
    std::ranges::sort(rows, {}, &LiveCollection::Row::id);
    return visible.assignPage(std::move(rows), page.get<"total">().value());
}

// The collection and optional Modbus scope outlive every callback. Scope changes
// rebuild the channel descriptors without discarding already delivered rows.
template <typename Read>
LiveChannel deviceRows(std::string event, std::vector<std::string> topics, LiveCollection& visible, Read read, const std::vector<std::string>* scope = nullptr) {
    auto snapshot = [&visible, read, scope](RequestContext& request) -> ruvia::task<service::common::Result<std::string>> {
        if (auto allowed = co_await service::middleware::requirePermission(request, "iot:device:query"); !allowed) {
            co_return service::common::err(std::move(allowed.error()));
        }
        const auto page = co_await read(request, scope);
        if (!page) {
            co_return service::common::err(page.error());
        }
        co_return assignPage(visible, *page);
    };
    auto update = [&visible, read, snapshot, scope](RequestContext& request, const ChangeSet& changes) -> ruvia::task<service::common::Result<std::optional<std::string>>> {
        if (auto allowed = co_await service::middleware::requirePermission(request, "iot:device:query"); !allowed) {
            co_return service::common::err(std::move(allowed.error()));
        }
        auto requested = co_await changedDevices(request, changes, visible);
        if (!requested) {
            auto full = co_await snapshot(request);
            if (!full) {
                co_return service::common::err(std::move(full.error()));
            }
            co_return std::optional<std::string>(std::move(*full));
        }
        if (scope) {
            std::erase_if(*requested, [scope](const std::string& id) {
                return !std::ranges::binary_search(*scope, id);
            });
        }
        if (requested->empty()) {
            co_return std::optional<std::string>{};
        }
        const std::vector<std::string> ids(requested->begin(), requested->end());
        const auto page = co_await read(request, &ids);
        if (!page) {
            co_return service::common::err(page.error());
        }
        auto answer = visible.answer(*requested, LiveCollection::modelRows(page->template get<"list">().value()));
        if (answer.outcome == LiveCollection::Outcome::Snapshot) {
            auto full = co_await snapshot(request);
            if (!full) {
                co_return service::common::err(std::move(full.error()));
            }
            co_return std::optional<std::string>(std::move(*full));
        }
        if (answer.outcome == LiveCollection::Outcome::Unchanged) {
            co_return std::optional<std::string>{};
        }
        co_return std::optional<std::string>(std::move(answer.payload));
    };
    return { std::move(event), std::move(topics), std::move(snapshot), std::move(update) };
}

LiveChannel realtimeChannel(LiveCollection& visible, common::LiveSubscription& subscription, const std::vector<std::string>* scope = nullptr) {
    // Group reparenting can change inherited visibility throughout the subtree.
    const auto view = scope ? DeviceQueryService::RealtimeView::ModbusGateway : DeviceQueryService::RealtimeView::Devices;
    auto channel = deviceRows("realtime", { std::string(topic::kDeviceRealtime), std::string(topic::kDeviceState), std::string(topic::kDevice), std::string(topic::kDeviceAccess), std::string(topic::kDeviceGroup), std::string(topic::kLink), std::string(topic::kProtocol), std::string(topic::kEdge) }, visible, [view, &subscription](RequestContext& request, const std::vector<std::string>* ids) {
        return DeviceQueryService::realtime(request, ids, view, subscription);
    },
                              scope);
    channel.onDenied = [&subscription] {
        subscription.updateVisible({});
    };
    return channel;
}

// The dedicated Modbus stream also requires query permission and closes on
// denial or disappearance. On the devices page commands fail independently.
LiveChannel commandChannel(const std::string& ids, ChangeSet::Ids& devices, bool dedicated) {
    auto snapshot = [&ids, &devices, dedicated](RequestContext& request) -> ruvia::task<service::common::Result<std::string>> {
        if (dedicated) {
            if (auto allowed = co_await service::middleware::requirePermission(request, "iot:device:query"); !allowed) {
                co_return service::common::err(std::move(allowed.error()));
            }
        }
        auto result = co_await service::command::CommandService::statuses(request, ids);
        if (!result) {
            co_return service::common::err(std::move(result.error()));
        }
        // An operation's device never changes. Keep its identity across a
        // denial so only relevant moves can restore this subscription.
        if (devices.empty()) {
            for (const auto& status : result->get<"statuses">().value()) {
                const auto id = status.get<"deviceId">()->view();
                if (!devices.contains(id)) {
                    devices.emplace(id);
                }
            }
        }
        co_return ruvia::to_json(service::common::ok<service::command::DeviceCommandStatusesResponse>(std::move(*result)));
    };
    auto subscribed = service::message::live::splitIds(ids);
    std::ranges::sort(subscribed);
    return {
        .event = "commands",
        .topics = { std::string(topic::kCommand), std::string(topic::kDeviceAccess) },
        .snapshot = std::move(snapshot),
        .update = {},
        .closeOnDenied = dedicated,
        .closeOnNotFound = dedicated,
        .scopeKey = dedicated ? std::string{} : "commands:" + ids,
        .acceptsId = [&devices, subscribed = std::move(subscribed)](std::string_view name, std::string_view id) {
            return name == topic::kDeviceAccess ? devices.empty() || devices.contains(id) : std::ranges::binary_search(subscribed, id);
        },
        .accessTopic = topic::kDeviceAccess,
    };
}

service::common::Result<std::vector<std::string>> validatedIds(std::string_view input, std::size_t maximum) {
    std::set<std::string, std::less<>> ids;
    for (const auto id : service::message::live::splitIds(input)) {
        if (!ruvia::uuid::try_parse(id)) {
            return service::common::err(10002, "订阅 ID 列表无效", 400);
        }
        std::string canonical(id);
        std::ranges::transform(canonical, canonical.begin(), [](unsigned char ch) {
            return static_cast<char>(std::tolower(ch));
        });
        if (!ids.insert(std::move(canonical)).second || ids.size() > maximum) {
            return service::common::err(10002, "订阅 ID 列表无效", 400);
        }
    }
    if (ids.empty() || input.size() != ids.size() * 37 - 1) {
        return service::common::err(10002, "订阅 ID 列表无效", 400);
    }
    return std::vector<std::string>{ ids.begin(), ids.end() };
}

std::string_view fieldValue(const std::optional<ruvia::model_string>& field) {
    return field ? field->view() : std::string_view{};
}

} // namespace

ruvia::task<service::common::Result<void>> DeviceLiveQuery::updateScope(service::middleware::RequestContext& request, std::string_view sessionId, const DeviceEventsScopeBody& body) {
    const auto authority = co_await service::role::RoleService::authority(db(request), request.userId);
    if (!authority) {
        co_return service::common::err(authority.error());
    }
    if (!authority->allows("iot:device:query") && !authority->allows("iot:device-group:query")) {
        co_return service::common::err(service::common::kPermissionDeniedErrorCode, "无权限", 403);
    }
    if (const auto& debugId = body.get<"debugDeviceId">(); debugId && !debugId->view().empty() && !authority->allows("iot:device:edit")) {
        co_return service::common::err(service::common::kPermissionDeniedErrorCode, "无权限", 403);
    }
    if (const auto& commandIds = body.get<"commandIds">(); commandIds && !commandIds->view().empty() && !authority->allows("iot:device:command")) {
        co_return service::common::err(service::common::kPermissionDeniedErrorCode, "无权限", 403);
    }
    co_return co_await service::middleware::updateLiveScope(request.connection(), { sessionId, request.userId, "device" }, body);
}

std::vector<LiveChannel> DeviceLiveQuery::channels(std::string_view debugDeviceId, std::string_view commandIds, std::optional<DevicePageDataDto>* firstPage) {
    std::vector<LiveChannel> channels;
    channels.reserve(6); // Three base channels, packets, commands, and the middleware's user channel.
    channels.push_back(deviceRows("devices", { std::string(topic::kDevice), std::string(topic::kDeviceAccess), std::string(topic::kDeviceState), std::string(topic::kDeviceGroup), std::string(topic::kLink), std::string(topic::kProtocol), std::string(topic::kEdge) }, devices_, [this](RequestContext& request, const std::vector<std::string>* ids) {
        return DeviceQueryService::list(request, ids, subscription_.get());
    }));
    channels.back().scopeKey = "devices";
    channels.back().onDenied = [this] {
        subscription_->updateVisible({});
    };
    // The first batch visits devices then realtime before delivery, or stops
    // the stream. Disarm before awaiting, even on denial or a failed query.
    if (firstPage) {
        channels.back().snapshot = [this, firstPage](RequestContext& request) mutable -> ruvia::task<service::common::Result<std::string>> {
            auto* output = std::exchange(firstPage, nullptr);
            if (auto allowed = co_await service::middleware::requirePermission(request, "iot:device:query"); !allowed) {
                co_return service::common::err(std::move(allowed.error()));
            }
            auto page = co_await DeviceQueryService::list(request, nullptr, subscription_.get());
            if (!page) {
                co_return service::common::err(std::move(page.error()));
            }
            auto payload = assignPage(devices_, *page);
            if (output) {
                output->emplace(std::move(*page));
            }
            co_return payload;
        };
    }
    // 分组树的设备计数随设备增删、换组变化；设备主题只来自配置写入，不含遥测。
    channels.push_back({ "groups", { std::string(topic::kDeviceGroup), std::string(topic::kDevice) }, [](RequestContext& request) -> ruvia::task<service::common::Result<std::string>> {
                            if (auto allowed = co_await service::middleware::requirePermission(request, "iot:device-group:query"); !allowed) {
                                co_return service::common::err(std::move(allowed.error()));
                            }
                            auto groups = co_await DeviceGroupService::list(request);
                            if (!groups) {
                                co_return service::common::err(std::move(groups.error()));
                            }
                            co_return ruvia::to_json(service::common::ok<DeviceGroupListResponse>(std::move(*groups)));
                        },
                         {},
                         false,
                         false,
                         "groups" });
    channels.push_back(realtimeChannel(realtime_, *subscription_));
    channels.back().scopeKey = "realtime";
    if (firstPage) {
        auto& snapshot = channels.back().snapshot;
        snapshot = [this, firstPage, independent = std::move(snapshot)](RequestContext& request) -> ruvia::task<service::common::Result<std::string>> {
            if (!*firstPage) {
                co_return co_await independent(request);
            }
            // Consume even if authorization fails. Scope changes and updates
            // use the independent readers; no data survives a rejected batch.
            auto page = std::exchange(*firstPage, std::nullopt);
            if (auto allowed = co_await service::middleware::requirePermission(request, "iot:device:query"); !allowed) {
                co_return service::common::err(std::move(allowed.error()));
            }
            co_return assignRealtime(realtime_, *page);
        };
    }

    // A commands-only scope change does not trigger another packets snapshot.
    debugDeviceId_ = debugDeviceId;
    if (!debugDeviceId_.empty()) {
        channels.push_back({
            .event = "packets",
            .topics = { std::string(topic::kPacketDebug), std::string(topic::kDeviceAccess) },
            .snapshot = [this](RequestContext& request) -> ruvia::task<service::common::Result<std::string>> {
                if (auto allowed = co_await service::middleware::requirePermission(request, "iot:device:edit"); !allowed) {
                    co_return service::common::err(std::move(allowed.error()));
                }
                auto packets = co_await DeviceDebugService::packets(request, debugDeviceId_);
                if (!packets) {
                    co_return service::common::err(std::move(packets.error()));
                }
                co_return ruvia::to_json(service::common::ok<DeviceDebugPacketsResponse>(std::move(*packets)));
            },
            .update = {},
            .scopeKey = "packets:" + debugDeviceId_,
            .acceptsId = [this](std::string_view, std::string_view id) {
                return id == debugDeviceId_;
            },
            .accessTopic = topic::kDeviceAccess,
            .renewLease = [this](ruvia::context& c) {
                return DeviceDebugService::renewLease(ruvia::redis(c), debugDeviceId_);
            },
        });
    }
    if (commandIds_ != commandIds) {
        commandDevices_.clear();
        commandIds_ = commandIds;
    }
    if (!commandIds_.empty()) {
        channels.push_back(commandChannel(commandIds_, commandDevices_, false));
    }
    return channels;
}

ruvia::task<void> DeviceLiveQuery::serve(ruvia::stream_context& c, const DeviceEventsQuery& events) & {
    auto live = service::middleware::EventStreamRequest::negotiate(c);
    if (!live) {
        c.respond(service::common::errorResponse(c, live.error()));
        co_return;
    }
    const auto& telemetry = c.worker_state<common::TelemetryPort>();
    if (!telemetry) {
        c.respond(service::common::errorResponse(c, service::common::DomainError::of(service::common::kServiceUnavailableErrorCode, "Telemetry port is not registered", 503)));
        co_return;
    }
    auto userId = service::middleware::requireAuth(c).userId;
    subscription_ = telemetry.subscribe(c);
    std::optional<DevicePageDataDto> firstPage;
    auto initial = channels(fieldValue(events.get<"debugDeviceId">()), fieldValue(events.get<"commandIds">()), &firstPage);
    auto sessionId = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    std::vector<std::string> extraTopics{ std::string(topic::kPacketDebug), std::string(topic::kCommand) };
    co_await service::middleware::serveLiveDynamic(
        std::move(*live),
        std::move(userId),
        std::move(sessionId),
        "device",
        std::move(extraTopics),
        std::move(initial),
        [this](ruvia::context&, std::string_view scopeJson) -> ruvia::task<std::vector<LiveChannel>> {
            const auto parsed = ruvia::parse_json<DeviceEventsScopeBody>(scopeJson);
            if (!parsed.has_value()) {
                co_return channels({}, {});
            }
            const auto& body = parsed.value();
            co_return channels(fieldValue(body.get<"debugDeviceId">()), fieldValue(body.get<"commandIds">()));
        }
    );
}

ruvia::task<void> ModbusDeviceLiveQuery::serve(ruvia::stream_context& c, const ModbusDevicesQuery& query) {
    const auto ids = validatedIds(query.get<"deviceIds">().view(), 128);
    if (!ids) {
        c.respond(service::common::errorResponse(c, ids.error()));
        co_return;
    }
    auto live = service::middleware::EventStreamRequest::negotiate(c);
    if (!live) {
        c.respond(service::common::errorResponse(c, live.error()));
        co_return;
    }
    const auto& telemetry = c.worker_state<common::TelemetryPort>();
    if (!telemetry) {
        c.respond(service::common::errorResponse(c, service::common::DomainError::of(service::common::kServiceUnavailableErrorCode, "Telemetry port is not registered", 503)));
        co_return;
    }
    LiveCollection visible;
    std::vector<LiveChannel> channels;
    auto subscription = telemetry.subscribe(c);
    channels.push_back(realtimeChannel(visible, *subscription, &*ids));
    co_await service::middleware::serveLive(std::move(*live), service::middleware::requireAuth(c).userId, std::move(channels));
}

ruvia::task<void> ModbusDeviceLiveQuery::serveCommands(ruvia::stream_context& c, const service::command::ModbusCommandEventsQuery& query) {
    const auto ids = validatedIds(query.get<"commandIds">().view(), 256);
    if (!ids) {
        c.respond(service::common::errorResponse(c, ids.error()));
        co_return;
    }
    auto live = service::middleware::EventStreamRequest::negotiate(c);
    if (!live) {
        c.respond(service::common::errorResponse(c, live.error()));
        co_return;
    }
    const auto scope = service::message::live::joinIds(*ids);
    RequestContext preflight(c, service::middleware::requireAuth(c).userId);
    if (auto checked = co_await service::command::CommandService::statuses(preflight, scope); !checked) {
        c.respond(service::common::errorResponse(c, checked.error()));
        co_return;
    }
    std::vector<LiveChannel> channels;
    ChangeSet::Ids devices;
    channels.push_back(commandChannel(scope, devices, true));
    co_await service::middleware::serveLive(std::move(*live), service::middleware::requireAuth(c).userId, std::move(channels));
}

} // namespace service::device
