#include "service/features/telemetry/latest/latest.processor.h"

#include <algorithm>
#include <iterator>
#include <mutex>
#include <stdexcept>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/decimal_text.h>
#include <ruvia/model_json.h>

#include "service/common/messaging/envelope.h"
#include "service/common/worker/identity.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/protocol/protocol.tables.entity.h"

namespace service::telemetry::latest {
namespace {
using message::telemetry::LatestPoint;
using message::telemetry::LiveBatch;
using message::telemetry::LiveDevice;
using Device = service::device::entities::DeviceEntity;
using Source = service::device::entities::ExternalIoSourceEntity;
using Type = ruvia::db_data_type;

RUVIA_MODEL(Definition, RUVIA_OPTIONAL_FIELD(id, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(unit, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(unitMode, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(dataType, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(valueType, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(group, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(encode, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(visible, bool, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(writable, ruvia::json_value, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(decimals, ruvia::json_value, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(digits, ruvia::json_value, RUVIA_NULLABLE));
using Definitions = ruvia::model_array<Definition>;
RUVIA_MODEL(Function, RUVIA_OPTIONAL_FIELD(id, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(dir, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(elements, Definitions, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(responseElements, Definitions, RUVIA_NULLABLE));
RUVIA_MODEL(Directory, RUVIA_OPTIONAL_FIELD(pointVisibility, ruvia::model_map<bool>, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(pointOrder, ruvia::model_array<ruvia::model_string>, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(derivedPoints, Definitions, RUVIA_NULLABLE));

std::string_view text(const std::optional<ruvia::model_string>& field) {
    return field ? field->view() : std::string_view{};
}

std::int64_t precision(const Definition& entry) {
    const auto& value = entry.get<"decimals">() ? entry.get<"decimals">() : entry.get<"digits">();
    if (!value) {
        return -1;
    }
    const auto token = value->get<ruvia::model_string>();
    return ruvia::parse_integer<std::int64_t>(token ? token->view() : value->view()).value_or(-1);
}

bool writable(const Definition& entry) {
    const auto& value = entry.get<"writable">();
    if (!value) {
        return false;
    }
    const auto token = value->get<ruvia::model_string>();
    const auto field = token ? token->view() : value->view();
    return field == "1" || field == "t" || field == "T" ||
        (field.size() == 4 && (field[0] == 't' || field[0] == 'T') && (field[1] == 'r' || field[1] == 'R') &&
         (field[2] == 'u' || field[2] == 'U') && (field[3] == 'e' || field[3] == 'E'));
}

using Bindings = ruvia::model_map<ruvia::model_string>;

// 保持协议数组原顺序决定同 ID 的最后定义，再按展示顺序排列；SL651 的次序键是功能 ID。
void appendDirectory(LiveDevice& device, std::string_view protocol, std::string_view raw, const Bindings* bindings = nullptr) {
    const auto config = ruvia::json_value::parse(raw).value();
    const auto metadata = config.get<Directory>().value();
    std::map<std::string_view, std::size_t, std::less<>> order;
    if (const auto& ids = metadata.get<"pointOrder">()) {
        for (const auto& id : *ids) {
            order.try_emplace(id.view(), order.size());
        }
    }

    struct Item {
        std::size_t order;
        LatestPoint point;
    };

    std::vector<Item> items;
    std::map<std::string, std::size_t, std::less<>> positions;
    const auto append = [&](const Definition& entry, bool derived, const Function* function = nullptr, bool response = false) {
        const auto id = text(entry.get<"id">());
        if (id.empty()) {
            return;
        }
        const auto* binding = bindings && !derived ? bindings->find(id) : nullptr;
        if (bindings && !derived && !binding) {
            return;
        }
        LatestPoint point;
        point.id = id;
        point.configuredName = text(entry.get<"name">());
        point.configuredType = text(entry.get<"dataType">());
        point.configuredUnit = text(entry.get<"unit">());
        point.group = text(entry.get<"group">());
        point.encode = text(entry.get<"encode">());
        point.decimals = precision(entry);
        point.derived = derived;
        point.configuredVisible = entry.get<"visible">().value_or(true);
        if (const auto& visibility = metadata.get<"pointVisibility">()) {
            if (const auto* visible = visibility->find(id)) {
                point.configuredVisible = *visible;
            }
        }
        if (derived) {
            point.conditionalUnit = text(entry.get<"unitMode">()) == "conditional";
            if (point.configuredType.empty()) {
                point.configuredType = text(entry.get<"valueType">()) == "boolean" ? "BOOL" : "FLOAT64";
            }
        } else if (binding) {
            point.writable = binding->view() == "DO";
            if (binding->view() == "AI") {
                if (point.configuredUnit.empty()) {
                    point.configuredUnit = "uA";
                }
                point.configuredType = point.configuredUnit == "mA" ? "DOUBLE" : "INT64";
            } else {
                point.configuredUnit.clear();
                point.configuredType = "BOOL";
            }
        } else if (function) {
            point.writable = !response && text(function->get<"dir">()) == "DOWN" && point.encode != "JPEG";
        } else {
            point.writable = writable(entry);
        }
        const auto rank = order.find(function ? text(function->get<"id">()) : id);
        const auto [it, inserted] = positions.emplace(point.id, items.size());
        if (!inserted) {
            items[it->second].point.id.clear();
            it->second = items.size();
        }
        items.push_back({ rank == order.end() ? order.size() : rank->second, std::move(point) });
    };
    // 仅读取当前协议的数组。字段损坏不能被误认成一次成功的空目录投影。
    const auto entriesOf = [&]<typename Entries>(std::string_view key) {
        auto lookup = config.get<Entries>(key);
        if (lookup.status() != ruvia::unique_lookup_status::absent && !lookup.value()) {
            throw std::runtime_error("invalid telemetry point directory");
        }
        return std::move(lookup).take_value();
    };
    if (protocol == "SL651") {
        if (auto functions = entriesOf.operator()<ruvia::model_array<Function>>("funcs")) {
            for (const auto& function : *functions) {
                if (const auto& elements = function.get<"elements">()) {
                    for (const auto& element : *elements) {
                        append(element, false, &function);
                    }
                }
                if (const auto& responses = function.get<"responseElements">()) {
                    for (const auto& element : *responses) {
                        append(element, false, &function, true);
                    }
                }
            }
        }
    } else if (!protocol.empty()) {
        const auto key = protocol == "Modbus" ? "registers" : protocol == "S7" ? "areas"
                                                                               : "points";
        if (auto entries = entriesOf.operator()<Definitions>(key)) {
            for (const auto& entry : *entries) {
                append(entry, false);
            }
        }
    }
    if (const auto& derived = metadata.get<"derivedPoints">()) {
        for (const auto& entry : *derived) {
            append(entry, true);
        }
    }
    if (!order.empty()) {
        std::stable_sort(items.begin(), items.end(), [](const Item& a, const Item& b) {
            return a.order < b.order;
        });
    }
    device.points.reserve(device.points.size() + positions.size());
    for (auto& item : items) {
        if (item.point.id.empty()) {
            continue;
        }
        auto [it, inserted] = device.positions.emplace(item.point.id, device.points.size());
        if (inserted) {
            device.points.push_back(std::move(item.point));
        } else {
            device.points[it->second] = std::move(item.point);
        }
    }
}

std::shared_ptr<LiveDevice> decode(const persistence::LiveDirectory& row, const DeviceState* state) {
    auto device = std::make_shared<LiveDevice>();
    if (row.get<"protocol">() != "ExternalIO") {
        appendDirectory(*device, row.get<"protocol">(), row.get<"config">());
    }
    if (row.has_value<"io_config">()) {
        const auto bindings = row.has_value<"bindings">() ? ruvia::parse_json<Bindings>(row.get<"bindings">()).value() : Bindings{};
        appendDirectory(*device, "ExternalIO", row.get<"io_config">(), &bindings);
    }
    if (row.has_value<"derived_config">()) {
        appendDirectory(*device, {}, row.get<"derived_config">());
    }
    if (!state) {
        return device;
    }
    device->lastReportAtMs = state->reported;
    device->onlineUntilMs = state->until;
    for (auto& point : device->points) {
        if (const auto found = state->points.find(point.id); found != state->points.end()) {
            point.reading = found->second;
        }
    }
    return device;
}

void advance(Reading& current, const Reading& incoming) {
    if (!current || newer(*incoming.frame, *current.frame)) {
        current = incoming;
    }
}

void selectDirectories(ruvia::db_query_builder<Device>& query, const std::vector<ruvia::uuid>& ids) {
    using Model = service::protocol::entities::ProtocolConfigEntity;
    using Binding = service::device::entities::ExternalIoBindingEntity;
    ruvia::db_query bindings;
    bindings.select(ruvia::db_expr::call("jsonb_object_agg", { Binding::column<"point_id">("b").to_expr(), Binding::column<"kind">("b").to_expr() }))
        .from(Binding::table_name(), "b")
        .where(Binding::column<"device_id">("b") == Source::column<"device_id">("s"));
    query.select({ { "id", Device::column<"id">("d").to_expr().cast(Type::text) }, Model::column<"protocol">("p").select(), { "config", Model::column<"config">("p").to_expr().cast(Type::text) }, { "io_config", Model::column<"config">("io").to_expr().cast(Type::text) }, { "derived_config", Source::column<"derived_config">("s").to_expr().cast(Type::text) }, { "bindings", ruvia::db_expr::subquery(bindings).cast(Type::text) } }).join<Model>(ruvia::db_join_type::inner, "p", Model::column<"id">("p") == Device::column<"protocol_config_id">("d")).join<Source>(ruvia::db_join_type::left, "s", Source::column<"device_id">("s") == Device::column<"id">("d")).join<Model>(ruvia::db_join_type::left, "io", Model::column<"id">("io") == Source::column<"protocol_config_id">("s")).where(Device::column<"deleted_at">("d").is_null() && Device::column<"id">("d").in(ids));
}
} // namespace

std::optional<std::vector<LiveDelta>> DeviceInterests::filterDeltas(std::span<const LiveDelta> deltas) const {
    std::shared_lock lock(mutex_);
    const auto matches = [this](const LiveDelta& delta) {
        return devices_.contains(delta.frame->deviceId);
    };
    const auto firstMiss = std::ranges::find_if_not(deltas, matches);
    if (firstMiss == deltas.end()) {
        return std::nullopt;
    }
    std::vector<LiveDelta> selected(deltas.begin(), firstMiss);
    std::copy_if(firstMiss + 1, deltas.end(), std::back_inserter(selected), matches);
    return selected;
}

class LiveView::Subscription final : public common::LiveSubscription {
  public:
    explicit Subscription(LiveView& view) : view_(view) {}

    ~Subscription() override {
        for (const auto& id : ids_) {
            view_.release(id);
        }
    }

    void updateVisible(std::span<const std::string_view> visible, const std::vector<std::string>* checked) override {
        // 最常见的遥测增量不改变授权集合，不重建整个连接的设备索引。
        if (!ids_.empty() && (!checked || visible.size() != checked->size())) {
            const std::set<std::string_view> keep(visible.begin(), visible.end());
            if (checked) {
                for (const auto& id : *checked) {
                    if (!keep.contains(id) && ids_.erase(id)) {
                        view_.release(id);
                    }
                }
            } else {
                for (auto it = ids_.begin(); it != ids_.end();) {
                    const auto id = *it;
                    if (keep.contains(id)) {
                        ++it;
                    } else {
                        it = ids_.erase(it);
                        view_.release(id);
                    }
                }
            }
        }
        for (const auto id : visible) {
            if (!ids_.contains(id)) {
                ids_.insert(view_.retain(id));
            }
        }
    }

  private:
    LiveView& view_;
    // 借用本 Worker 的稳定槽位键，每个订阅持有的引用在 release 前始终有效。
    std::set<std::string_view> ids_;
};

std::unique_ptr<common::LiveSubscription> LiveView::subscribe() {
    return std::make_unique<Subscription>(*this);
}

std::string_view LiveView::retain(std::string_view id) {
    auto it = slots_.lower_bound(id);
    if (it != slots_.end() && it->first == id) {
        ++it->second.subscribers;
        return it->first;
    }
    it = slots_.try_emplace(it, std::string(id));
    it->second.subscribers = 1;
    it->second.invalidated = ++generation_;
    if (interests_) {
        {
            std::unique_lock lock(interests_->mutex_);
            interests_->devices_.insert(it->first);
            interests_->generation_.store(generation_);
        }
        if (slots_.size() == 1 && wake_) {
            wake_();
        }
    }
    return it->first;
}

void LiveView::release(std::string_view id) {
    const auto it = slots_.find(id);
    if (--it->second.subscribers == 0) {
        if (interests_) {
            std::unique_lock lock(interests_->mutex_);
            interests_->devices_.erase(it->first);
            if (interests_->devices_.empty()) {
                interests_->generation_.store(0);
            }
        }
        schedule(it, 0);
        slots_.erase(it);
    }
}

std::optional<std::int64_t> LiveView::nextDeadline() const {
    if (deadlines_.empty()) {
        return std::nullopt;
    }
    return deadlines_.begin()->first;
}

void LiveView::schedule(Slots::iterator it, std::int64_t deadline) {
    auto& previous = it->second.deadline;
    if (previous == deadline) {
        return;
    }
    const auto earliest = nextDeadline();
    if (previous) {
        deadlines_.erase({ previous, it->first });
    }
    if (deadline) {
        deadlines_.emplace(deadline, it->first);
    }
    previous = deadline;
    if (wake_ && deadline && (!earliest || deadline < *earliest)) {
        wake_();
    }
}

std::vector<std::string> LiveView::expire(std::int64_t nowMs) {
    std::vector<std::string> result;
    while (!deadlines_.empty() && deadlines_.begin()->first <= nowMs) {
        const auto it = deadlines_.begin();
        result.emplace_back(it->second);
        slots_.find(it->second)->second.deadline = 0;
        deadlines_.erase(it);
    }
    return result;
}

void LiveView::invalidate(std::span<const std::string> ids) {
    const auto generation = ++generation_;
    if (interests_ && !slots_.empty()) {
        interests_->generation_.store(generation);
    }
    const auto discard = [&](Slots::iterator it) {
        schedule(it, 0);
        it->second.current.reset();
        it->second.pending.reset();
        it->second.invalidated = generation;
    };
    if (ids.empty()) {
        for (auto it = slots_.begin(); it != slots_.end(); ++it) {
            discard(it);
        }
    } else {
        for (const auto& id : ids) {
            if (const auto it = slots_.find(id); it != slots_.end()) {
                discard(it);
            }
        }
    }
}

void LiveView::update(std::span<const LiveDelta> deltas, std::uint64_t generation) {
    if (slots_.empty()) {
        return;
    }
    for (const auto& delta : deltas) {
        const auto it = slots_.find(delta.frame->deviceId);
        if (it == slots_.end() || generation < it->second.invalidated) {
            continue;
        }
        const auto& layout = delta.frame->layout->points;
        auto& current = it->second.current;
        if (!current) {
            // 先注册再查库，查询期间不能丢掉增量。每个点只保留一个获胜版本，
            // 在快照返回时按当前授权目录合并；不因连续上报反复废弃首个快照。
            auto& pending = it->second.pending;
            if (!pending) {
                pending = std::make_unique<Pending>();
            }
            if (delta.lastReportAtMs > 0 && delta.lastReportAtMs >= pending->lastReportAtMs) {
                pending->lastReportAtMs = delta.lastReportAtMs;
                pending->onlineUntilMs = delta.onlineUntilMs;
            }
            for (std::uint32_t ordinal = 0; ordinal < layout.size(); ++ordinal) {
                advance(pending->points[std::string(layout[ordinal].get<"id">().view())], { delta.frame, ordinal });
            }
            continue;
        }
        const auto write = [&]() -> LiveDevice& {
            if (current.use_count() > 1) {
                current = std::make_shared<LiveDevice>(*current);
            }
            return *current;
        };
        if (delta.lastReportAtMs > 0 && delta.lastReportAtMs >= current->lastReportAtMs &&
            (current->lastReportAtMs != delta.lastReportAtMs || current->onlineUntilMs != delta.onlineUntilMs)) {
            auto& device = write();
            device.lastReportAtMs = delta.lastReportAtMs;
            device.onlineUntilMs = delta.onlineUntilMs;
            schedule(it, delta.onlineUntilMs);
        }
        for (std::uint32_t ordinal = 0; ordinal < layout.size(); ++ordinal) {
            const auto found = current->positions.find(layout[ordinal].get<"id">().view());
            if (found == current->positions.end()) {
                continue;
            }
            const auto index = found->second;
            const auto& prior = current->points[index].reading;
            if (!prior || newer(*delta.frame, *prior.frame)) {
                write().points[index].reading = Reading{ delta.frame, ordinal };
            }
        }
    }
}

LiveView::Snapshot LiveView::cached(std::string_view id) const {
    const auto it = slots_.find(id);
    return it == slots_.end() ? nullptr : it->second.current;
}

LiveView::Snapshot LiveView::restore(const persistence::LiveDirectory& row, const DeviceState* state, std::uint64_t started, std::int64_t nowMs) {
    const auto it = slots_.find(row.get<"id">());
    if (it == slots_.end()) {
        return decode(row, state);
    }
    auto& current = it->second.current;
    if (current) {
        return current;
    }
    if (started < it->second.invalidated) {
        return decode(row, state);
    }
    current = decode(row, state);
    if (auto pending = std::move(it->second.pending)) {
        if (pending->lastReportAtMs > 0 && pending->lastReportAtMs >= current->lastReportAtMs) {
            current->lastReportAtMs = pending->lastReportAtMs;
            current->onlineUntilMs = pending->onlineUntilMs;
        }
        for (const auto& [id, reading] : pending->points) {
            if (const auto found = current->positions.find(id); found != current->positions.end()) {
                advance(current->points[found->second].reading, reading);
            }
        }
    }
    if (current->online(nowMs)) {
        schedule(it, current->onlineUntilMs);
    }
    return current;
}

ruvia::task<LiveBatch> LiveView::read(ruvia::db_executor database, LayoutCache& layouts, std::span<const std::string_view> ids) {
    LiveBatch result;
    result.reserve(ids.size());
    // PG 返回规范小写 UUID；调用方传入的同一 ID 可能有不同大小写。
    std::map<ruvia::uuid, Snapshot> missing;
    for (const auto id : ids) {
        if (!result.emplace_back(cached(id))) {
            missing.try_emplace(ruvia::uuid{ id });
        }
    }
    if (missing.empty()) {
        co_return result;
    }
    // 限制单条查询的参数和宽 JSON 行数；同一批次中的重复设备只装载一次。
    constexpr std::size_t batchSize = 128;
    std::vector<ruvia::uuid> batch;
    batch.reserve((std::min)(batchSize, missing.size()));
    auto cursor = missing.begin();
    while (cursor != missing.end()) {
        batch.clear();
        do {
            batch.push_back(cursor++->first);
        } while (cursor != missing.end() && batch.size() < batchSize);
        auto query = database.repository<Device>().query_builder("d");
        selectDirectories(query, batch);
        const auto started = generation_;
        const auto rows = co_await query.get_many<persistence::LiveDirectory>();
        std::vector<std::string_view> found;
        found.reserve(rows.size());
        for (const auto& row : rows) {
            found.push_back(row.get<"id">());
        }
        if (found.empty()) {
            continue;
        }
        // 库中状态随每次提交可完整恢复；查询期间的新提交已作为增量记入 pending。
        const auto states = co_await loadStates(database, layouts, found, Restore::View);
        const auto now = message::utcNowMilliseconds();
        for (const auto& row : rows) {
            const auto state = states.find(row.get<"id">());
            missing.at(ruvia::uuid{ row.get<"id">() }) = restore(row, state == states.end() ? nullptr : &state->second, started, now);
        }
    }
    for (std::size_t i = 0; i < ids.size(); ++i) {
        if (!result[i]) {
            result[i] = missing.at(ruvia::uuid{ ids[i] });
        }
    }
    co_return result;
}

namespace {

template <typename Context>
ruvia::task<LiveBatch> readView(Context& context, std::span<const std::string_view> ids) {
    return context.template worker_state<LiveView>().read(ruvia::db(context), context.template worker_state<LayoutCache>(), ids);
}

ruvia::task<LiveBatch> readRequest(ruvia::context& context, std::span<const std::string_view> ids) {
    return readView(context, ids);
}

std::unique_ptr<common::LiveSubscription> subscribe(ruvia::context& context) {
    return context.worker_state<LiveView>().subscribe();
}

ruvia::task<void> projectDevice(ruvia::context& context, std::string_view id) {
    const std::string ids[]{ std::string(id) };
    context.worker_state<LiveView>().invalidate(ids);
    co_await publishRealtimeChange(ruvia::redis(context), context.worker_state<std::optional<common::WorkerIdentity>>().value().channels, ids);
}

ruvia::task<void> projectProtocol(ruvia::context& context, std::string_view id) {
    const auto protocol = ruvia::db_expr::value(id).cast(Type::uuid);
    auto query = ruvia::db(context).repository<Device>().query_builder("d");
    query.select({ { "id", Device::column<"id">("d").to_expr().cast(Type::text) } })
        .join<Source>(ruvia::db_join_type::left, "s", Source::column<"device_id">("s") == Device::column<"id">("d"))
        .where(Device::column<"deleted_at">("d").is_null())
        .and_where(Device::column<"protocol_config_id">("d").to_expr() == protocol || Source::column<"protocol_config_id">("s").to_expr() == protocol);
    const auto ids = co_await query.get_scalars<std::string>();
    if (!ids.empty()) {
        context.worker_state<LiveView>().invalidate(ids);
        co_await publishRealtimeChange(ruvia::redis(context), context.worker_state<std::optional<common::WorkerIdentity>>().value().channels, ids);
    }
}

ruvia::task<void> eraseLive(ruvia::context& context, std::string_view id) {
    const std::string ids[]{ std::string(id) };
    context.worker_state<LiveView>().invalidate(ids);
    co_await eraseDevice(ruvia::redis(context), context.worker_state<std::optional<common::WorkerIdentity>>().value().channels, id);
}

} // namespace

ruvia::task<LiveBatch> readLive(ruvia::web_worker_context& context, std::span<const std::string_view> ids) {
    return readView(context, ids);
}

common::TelemetryPort projectionPort() {
    return common::TelemetryPort{ .projectDevice = &projectDevice, .projectProtocol = &projectProtocol, .eraseDevice = &eraseLive, .readLive = &readRequest, .subscribe = &subscribe };
}

std::optional<std::chrono::milliseconds> deadlineWait(std::int64_t now, std::optional<std::int64_t> deadline) {
    if (!deadline) {
        return std::nullopt;
    }
    return *deadline <= now ? std::chrono::milliseconds::zero() : std::chrono::milliseconds(*deadline - now);
}
} // namespace service::telemetry::latest
