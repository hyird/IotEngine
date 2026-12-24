#include "service/features/telemetry_flow/owner.processor.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <exception>
#include <iterator>
#include <optional>
#include <span>
#include <unordered_map>
#include <utility>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_result.h>
#include <ruvia/worker_timer.h>

#include "service/common/live/live.message.h"
#include "service/common/messaging/envelope.h"
#include "service/common/worker/identity.h"
#include "service/features/messaging/outbox/outbox.processor.h"
#include "service/features/open_access/delivery_catalog.h"
#include "service/infra/database/commit.h"
#include "service/infra/logging/log.h"
#include "service/modules/device/device.tables.entity.h"

namespace service::telemetry {
namespace {

namespace topic = message::live::topic;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using Sample = message::ParsedDeviceMessage;
using messaging::outbox::Reports;

RUVIA_MODEL(HistoryKey, RUVIA_REQUIRED_FIELD(slot, std::int64_t), RUVIA_REQUIRED_FIELD(device_id, ruvia::uuid), RUVIA_REQUIRED_FIELD(observed, std::int64_t), RUVIA_REQUIRED_FIELD(id, ruvia::uuid));

// 积压达到 kFlushSize 立即提交；磁盘较慢时单个事务最多带走 kBatchLimit 条。
constexpr std::size_t kFlushSize = 256;
constexpr std::size_t kBatchLimit = 1024;
constexpr std::size_t kBatchBytes = 8U * 1024 * 1024;
// 推送有在途窗口，等待回执不阻塞接收，与轮询一起攒批。
constexpr auto kLinger = 20ms;
constexpr auto kRetryDelay = 100ms;
constexpr auto kRetryDelayLimit = 5000ms;
// 长时间停机后逐个窗口补算，单个事务只推进有限步。
constexpr int kExpiriesPerCommit = 32;

// 数据本身无法入库，重试结果不变；其余错误都按数据库暂不可用处理。
bool invalidData(const ruvia::db_error& error) {
    const auto state = error.sqlstate().value_or(std::string_view{});
    return state.starts_with("22") || state.starts_with("23") || state.starts_with("54");
}

Retention retention(const Sample& sample) {
    return { .everyReport = sample.storagePolicy != "change", .intervalSeconds = sample.storageIntervalSeconds, .onlineWindowMs = sample.onlineWindowMs };
}

} // namespace

// 一个事务要写入的内容，以及提交成功后才生效的动作。
struct Owner::Effects final {
    explicit Effects(ruvia::web_worker_context& context)
        : layouts(context.worker_state<LayoutCache>()),
          history(layouts),
          alerts(context.worker_state<common::UuidV7State>()) {}

    LayoutCache& layouts;
    HistoryBatch history;
    std::set<const Sample*> persisted;
    SnapshotBatch snapshots;
    alert::AlertBatch alerts;
    std::optional<std::string> alertIds;
    std::vector<std::string_view> saved;
    std::vector<latest::LiveDelta> deltas;
    std::vector<std::string> realtime;
    std::vector<std::string> historic;
    access::event::ReportBatch events;
    std::vector<const Frame*> updated;
    std::vector<sync::SynchronizationProcessor::Update> sources;

    ruvia::task<void> persist(ruvia::db_executor database, bool replay) {
        // 共享原文、帧、快照、告警和外部待办在同一个隐式事务中提交。
        auto pipeline = database.pipeline();
        if (snapshots.size()) {
            snapshots.append(database, pipeline);
        }
        const bool reports = !alerts.empty() || !events.empty();
        if (reports) {
            pipeline.query(infra::database::kLocalReports);
        }
        const auto firstAlert = pipeline.size();
        alerts.append(database, pipeline, true);
        const auto afterAlerts = pipeline.size();
        if (!events.empty()) {
            events.append(database, pipeline);
        }
        history.append(database, pipeline, replay);
        if (pipeline.empty()) {
            co_return;
        }
        // 长期复用的新布局、告警及可靠外部动作保留数据库默认提交保障。
        if (!history.hasNewLayouts() && !reports) {
            pipeline.query(infra::database::kDeferFlush);
        }
        const auto results = co_await pipeline.flush();
        for (auto i = firstAlert; i < afterAlerts; ++i) {
            for (const auto row : results[i].rows()) {
                if (!alertIds) {
                    alertIds.emplace();
                } else {
                    alertIds->push_back(',');
                }
                alertIds->append(row[0].raw_text().value());
            }
        }
    }

    // 普通批次不查历史。窗口外重投撞主键时，整批已回滚，按原键一次查齐已存样本。
    // 这些样本已经提交，不能再推进最新值和同步规则。
    ruvia::task<void> findPersisted(ruvia::db_executor database, const Batch& batch) {
        using History = device::entities::TelemetryFrameEntity;
        using Expr = ruvia::db_expr;
        using Type = ruvia::db_data_type;
        ruvia::model_array<HistoryKey> keys;
        std::vector<const Sample*> samples;
        for (const auto& work : batch) {
            for (const auto& delivery : work.samples) {
                const auto& sample = delivery.sample;
                keys.emplace_back().set<"slot">(static_cast<std::int64_t>(samples.size())).set<"device_id">(ruvia::uuid{ work.deviceId }).set<"observed">(sample.observedAtMs).set<"id">(ruvia::uuid{ sample.acquisitionId });
                samples.push_back(&sample);
            }
        }
        if (samples.empty()) {
            co_return;
        }
        const ruvia::pg_source_column columns[]{ { "slot", { Type::big_int } }, { "device_id", { Type::uuid } }, { "observed", { Type::big_int } }, { "id", { Type::uuid } } };
        auto query = database.repository<History>().query_builder("h");
        const auto match = (History::column<"device_id">("h").to_expr() == Expr::table_column("k", "device_id")) &&
            (History::column<"report_time">("h").to_expr() == persistence::timestamp(Expr::table_column("k", "observed"))) &&
            (History::column<"id">("h").to_expr() == Expr::table_column("k", "id"));
        query.select(Expr::table_column("k", "slot"), "slot");
        ruvia::pg_query_builder(query).join_function(ruvia::pg_join_type::inner, persistence::records(keys), "k", match, { .columns_ = columns });
        for (const auto slot : co_await query.get_scalars<std::int64_t>()) {
            persisted.insert(samples.at(static_cast<std::size_t>(slot)));
        }
    }
};

ruvia::task<void> Owner::consume(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop) {
    const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    const auto channel = [&identity](std::string_view name) {
        return message::live::channel(identity.channels, name);
    };
    infra::WakeLatch wake(context.worker());
    buffer_ = &context.worker_state<Buffer>();
    buffer_->open(wake, context.worker_state<std::shared_ptr<WriteDirectory>>());
    buffer_->demand(kFlushSize, kBatchBytes);

    struct Closing final {
        Buffer& buffer;

        ~Closing() { buffer.close(); }
    } closing{ *buffer_ };

    const auto rules = channel(topic::kAlertRule);
    const auto sync = channel(topic::kSync);
    const auto device = channel(topic::kDevice);
    const auto targets = channel(topic::kDeliveryTarget);
    const auto watcher = context.worker_state<std::shared_ptr<common::LivePort>>()->watch(
        { rules, sync, device, targets },
        [&](std::string_view name, std::string_view ids) {
            if (name == targets) {
                subscriptionsStale_ = true;
                return;
            }
            if (name != sync) {
                alerts_.invalidate();
            }
            if (name != rules) {
                sync_.invalidate();
            }
            if (name == device) {
                evictAll_ |= ids.empty();
                if (!evictAll_) {
                    for (const auto id : message::live::splitIds(ids)) {
                        evictions_.emplace(id);
                    }
                }
            }
        },
        [&](bool) {
            alerts_.invalidate();
            sync_.invalidate();
            subscriptionsStale_ = true;
            evictAll_ = true;
        }
    );

    // 未重连的设备也可能有到期窗口和已提交的同步源。启动时只读一次，首报时随连接接手。
    if (identity.index == 0) {
        const auto restore = [this](std::string_view id) {
            return buffer_->claim(std::string(id));
        };
        co_await deadlines_.recover(ruvia::db(context), restore);
        co_await sync_.recover(ruvia::db(context), {}, restore);
        if (reaction_ && sync_.pending()) {
            reaction_->notify();
        }
    }

    ready.markReady();
    while (true) {
        auto batch = co_await collect(wake, stop);
        if (batch.empty()) {
            if (stop.stop_requested()) {
                break;
            }
            continue;
        }
        const bool available = co_await process(context, std::move(batch), stop);
        buffer_->release();
        reportBacklog();
        if (!available) {
            break;
        }
    }
}

ruvia::task<Owner::Batch> Owner::collect(infra::WakeLatch& wake, ruvia::stop_token stop) {
    while (!stop.stop_requested()) {
        buffer_->retireReady([this](const std::string& id) {
            deadlines_.schedule(id, std::nullopt);
            states_.erase(id);
            alerts_.forget(id);
            sync_.forget(id);
        });
        const auto backlog = buffer_->backlog();
        const auto now = Clock::now();
        std::optional<Clock::time_point> deadline;
        if (backlog.samples) {
            // 上一批等待提交期间已在攒批，不从取到执行权时重新计时。
            deadline = backlog.since + kLinger;
            if (backlog.samples >= kFlushSize || backlog.bytes >= kBatchBytes || now >= *deadline) {
                break;
            }
        }
        if (const auto due = deadlines_.next()) {
            const auto delay = std::chrono::milliseconds(*due - message::utcNowMilliseconds());
            if (delay <= 0ms) {
                break;
            }
            deadline = deadline ? (std::min)(*deadline, now + delay) : now + delay;
        }
        const auto timeout = deadline ? std::optional(std::chrono::ceil<std::chrono::milliseconds>(*deadline - now)) : std::nullopt;
        (void)co_await wake.wait({ .timeout_ = timeout, .stop_token_ = stop });
    }
    auto deliveries = buffer_->take(kBatchLimit, kBatchBytes);
    auto expired = deadlines_.take(message::utcNowMilliseconds(), kFlushSize);
    Batch batch;
    batch.reserve(deliveries.size() + expired.size());
    std::unordered_map<std::string_view, std::size_t> positions;
    positions.reserve(deliveries.size());
    for (auto& delivery : deliveries) {
        // 键指向批内已移动到位的设备 ID，batch 已预留容量，不会失效。
        if (const auto found = positions.find(delivery.sample.deviceId); found != positions.end()) {
            batch[found->second].samples.push_back(std::move(delivery));
            continue;
        }
        auto& work = batch.emplace_back(Work{ delivery.sample.deviceId, {} });
        positions.emplace(work.deviceId, batch.size() - 1);
        work.samples.push_back(std::move(delivery));
    }
    for (auto& id : expired) {
        // 同批有样本的设备会在计算样本时一并推进。
        if (!positions.contains(id)) {
            batch.push_back(Work{ std::move(id), {} });
        }
    }
    co_return batch;
}

ruvia::task<bool> Owner::process(ruvia::web_worker_context& context, Batch batch, ruvia::stop_token stop) {
    std::vector<Batch> pending;
    pending.push_back(std::move(batch));
    bool checkHistory = false;
    std::chrono::milliseconds delay = kRetryDelay;
    while (!pending.empty()) {
        auto& current = pending.back();
        std::optional<std::string> failure;
        bool unavailable = false;
        const auto started = Clock::now();
        Effects effects(context);
        try {
            const auto database = ruvia::db(context);
            co_await commit(database, current, effects, checkHistory);
        } catch (const ruvia::db_error& error) {
            if (!checkHistory && error.sqlstate() == "23505") {
                discard(current);
                checkHistory = true;
                continue;
            }
            failure = error.what();
            unavailable = !invalidData(error);
        } catch (const std::exception& error) {
            failure = error.what();
        }
        // 通知或调度错误不能触发对已提交业务的重放。
        if (!failure) {
            if (!current.empty()) {
                committed(context, current, effects);
                diagnostics_.incrementCounter("iot_engine_telemetry_commit_microseconds_total", static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - started).count()));
            }
            pending.pop_back();
            delay = kRetryDelay;
            continue;
        }
        // 内存状态可能已推进到未提交的样本，重试时从库恢复。
        discard(current);
        if (unavailable) {
            // COMMIT 回包丢失时也要检查已持久化的待办；不能因此确认样本。
            if (!effects.alerts.empty() || !effects.events.empty()) {
                context.worker_state<std::shared_ptr<Reports>>()->notify({ .alerts = effects.alerts.empty() ? std::nullopt : std::optional<std::string>{ "" } });
            }
            if (stop.stop_requested()) {
                co_return false;
            }
            LOG_ERROR << "telemetry commit failed: " << *failure;
            diagnostics_.incrementCounter("iot_engine_telemetry_commit_retries_total");
            reportBacklog();
            (void)co_await ruvia::sleep_for(context.worker(), delay, stop);
            delay = (std::min)(delay * 2, kRetryDelayLimit);
            continue;
        }
        // 二分找出无法入库的样本，其余照常提交。先处理靠前的一半，保持设备内顺序。
        Batch rest;
        if (current.size() > 1) {
            const auto middle = current.begin() + static_cast<std::ptrdiff_t>(current.size() / 2);
            rest.assign(std::make_move_iterator(middle), std::make_move_iterator(current.end()));
            current.erase(middle, current.end());
        } else if (auto& samples = current.front().samples; samples.size() > 1) {
            const auto middle = samples.begin() + static_cast<std::ptrdiff_t>(samples.size() / 2);
            rest.push_back(Work{ current.front().deviceId, { std::make_move_iterator(middle), std::make_move_iterator(samples.end()) } });
            samples.erase(middle, samples.end());
        } else {
            drop(current.front(), *failure);
            pending.pop_back();
            continue;
        }
        pending.insert(pending.end() - 1, std::move(rest));
    }
    co_return true;
}

ruvia::task<void> Owner::commit(ruvia::db_executor database, Batch& batch, Effects& effects, bool checkHistory) {
    const auto now = message::utcNowMilliseconds();
    co_await reload(database);
    co_await prepare(database, effects.layouts, batch, now);
    if (batch.empty()) {
        co_return;
    }
    const auto configured = co_await expiring(database, batch, now);
    if (checkHistory) {
        co_await effects.findPersisted(database, batch);
    }
    for (auto& work : batch) {
        apply(work, states_.at(work.deviceId), configured.contains(work.deviceId), now, effects);
    }
    co_await effects.persist(database, checkHistory);
}

void Owner::committed(ruvia::web_worker_context& context, Batch& batch, Effects& effects) {
    const auto now = message::utcNowMilliseconds();
    effects.history.committed();
    for (const auto id : effects.saved) {
        states_.find(id)->second.snapshotSaved(id, now);
    }

    sync_.committed(effects.sources);
    std::size_t samples = 0;
    for (auto& work : batch) {
        const auto& state = states_.at(work.deviceId);
        deadlines_.schedule(work.deviceId, state.calculation.deadline());
        samples += work.samples.size();
        for (auto& delivery : work.samples) {
            delivery.settle(delivery.sample.historyOnly || delivery.sample.linkId == state.link);
        }
    }
    announce(context, effects);

    diagnostics_.incrementCounter("iot_engine_telemetry_samples_total", samples);
    diagnostics_.incrementCounter("iot_engine_telemetry_frames_total", effects.history.size());
    diagnostics_.incrementCounter("iot_engine_telemetry_snapshots_total", effects.snapshots.size());
    diagnostics_.incrementCounter("iot_engine_telemetry_commits_total");
    diagnostics_.setGauge("iot_engine_telemetry_devices", static_cast<std::int64_t>(states_.size()));
}

void Owner::reportBacklog() const {
    diagnostics_.setGauge("iot_engine_telemetry_buffer_bytes", static_cast<std::int64_t>(buffer_->bytes()));
    diagnostics_.setGauge("iot_engine_telemetry_deferred_polls", static_cast<std::int64_t>(buffer_->deferred()));
    diagnostics_.setGauge("iot_engine_telemetry_rejected_samples", static_cast<std::int64_t>(buffer_->rejected()));
}

ruvia::task<void> Owner::reload(ruvia::db_executor database) {
    co_await alerts_.load(database);
    co_await sync_.load(database);
    if (std::exchange(subscriptionsStale_, false)) {
        try {
            subscribed_ = co_await access::delivery::loadBoundDevices(database);
        } catch (...) {
            subscriptionsStale_ = true;
            throw;
        }
    }
}

ruvia::task<void> Owner::prepare(ruvia::db_executor database, LayoutCache& layouts, Batch& batch, std::int64_t now) {
    // 只在首次接入、接管、配置失效或提交失败后恢复，不在会话之间复制可变状态。
    if (std::exchange(evictAll_, false)) {
        states_.clear();
    } else {
        for (const auto& id : evictions_) {
            states_.erase(id);
        }
    }
    evictions_.clear();
    std::vector<std::string_view> ids;
    for (const auto& work : batch) {
        if (!states_.contains(work.deviceId)) {
            ids.push_back(work.deviceId);
            alerts_.forget(work.deviceId);
        }
    }
    if (!ids.empty()) {
        co_await sync_.recover(database, ids);
        states_.merge(co_await loadStates(database, layouts, ids, Restore::Owner));
        std::erase_if(batch, [this](Work& work) {
            if (states_.contains(work.deviceId)) {
                return false;
            }
            if (!work.samples.empty()) {
                drop(work, "device removed");
            }
            return true;
        });
    }
    std::vector<std::string_view> evaluated;
    for (const auto& work : batch) {
        if (const auto* rules = alerts_.find(work.deviceId)) {
            const auto& state = states_.at(work.deviceId);
            // 静默超过离线时长，离线复核可能已经改变了告警记录。
            if (rules->offline && now - state.reported >= rules->shortestOfflineMs) {
                alerts_.forget(work.deviceId);
            }
            evaluated.push_back(work.deviceId);
        }
    }
    co_await alerts_.prepare(database, evaluated);
}

ruvia::task<Owner::DeviceIds> Owner::expiring(ruvia::db_executor database, const Batch& batch, std::int64_t now) {
    std::vector<const derived::persistence::Trigger*> triggers;
    for (const auto& work : batch) {
        if (!work.samples.empty()) {
            continue;
        }
        const auto found = states_.find(work.deviceId);
        if (found != states_.end() && found->second.calculation.deadline().value_or(now + 1) <= now) {
            triggers.push_back(&found->second.calculation.trigger());
        }
    }
    return derived::stillConfigured(database, std::move(triggers));
}

void Owner::apply(Work& work, DeviceState& state, bool configured, std::int64_t now, Effects& effects) {
    const auto stored = effects.history.size();
    const auto reported = effects.deltas.size();
    effects.updated.clear();
    bool save = false;
    if (work.samples.empty()) {
        // 停报期间配置已变化时关闭窗口，否则按截止时间依次推进。
        for (int step = 0; step < kExpiriesPerCommit && state.calculation.deadline().value_or(now + 1) <= now; ++step) {
            save = true;
            if (!configured) {
                state.calculation = {};
            } else if (auto output = state.calculation.expire()) {
                (void)observe(work.deviceId, state, *output, effects);
            }
        }
    }
    for (auto& delivery : work.samples) {
        auto& sample = delivery.sample;
        if (effects.persisted.contains(&sample)) {
            continue;
        }
        sample.observedAtMs = message::effectiveObservedAt(sample.observedAtMs, sample.occurredAtMs);
        if (sample.historyOnly) {
            const auto calculated = state.backfill.advance(sample);
            for (const auto* input : { &std::as_const(sample), calculated ? &*calculated : nullptr }) {
                if (const auto frame = input ? decodeFrame(*input, effects.layouts, state.layouts) : nullptr; frame && frame->size()) {
                    effects.history.require(frame->layout);
                    effects.history.add(*frame, *input, HistoryBatch::Kind::Backfill);
                }
            }
            continue;
        }
        if (sample.linkId != state.link) {
            continue;
        }
        const auto id = sample.deduplicate ? std::optional{ ruvia::uuid{ sample.acquisitionId } } : std::nullopt;
        if (id && state.processed(*id)) {
            continue;
        }
        const bool checkpoint = observe(work.deviceId, state, sample, effects);
        save = save || checkpoint;
        if (id) {
            // 首条可重投的上报建立恢复游标，此前设备可能只轮询过。
            save = save || state.recent.empty();
            state.remember({ *id, checkpoint ? 0 : sample.observedAtMs, sample.occurredAtMs });
        }
    }
    if (effects.history.size() != stored) {
        effects.historic.push_back(work.deviceId);
    }
    if (effects.deltas.size() != reported) {
        effects.realtime.push_back(work.deviceId);
        save = save || state.calculation.active() || state.snapshotDue(now);
    }
    auto sources = effects.updated.empty() ? std::nullopt : sync_.capture(work.deviceId, state.points, effects.updated, effects.sources);
    if (save || sources) {
        effects.snapshots.add(work.deviceId, state, std::move(sources));
        effects.saved.push_back(work.deviceId);
    }
}

// 合并一条样本及其派生值。返回是否必须同时保存快照：只有已入历史且不早于当前活动时间的
// 样本，才能在恢复时由历史重放。
bool Owner::observe(const std::string& deviceId, DeviceState& state, Sample& sample, Effects& effects) {
    state.sequence(sample);
    const bool late = sample.observedAtMs < state.reported;
    const auto* rules = late ? nullptr : alerts_.find(deviceId);
    const auto previous = rules && rules->previous ? alert::pointValues(*rules, state.points) : alert::PointValues{};
    const auto calculated = state.calculation.advance(sample);
    std::array<FramePtr, 2> frames;
    std::size_t count = 0;
    bool stored = true;
    for (const auto* input : { &std::as_const(sample), calculated ? &*calculated : nullptr }) {
        if (!input) {
            continue;
        }
        auto frame = decodeFrame(*input, effects.layouts, state.layouts);
        const bool retained = state.observe(frame, retention(*input));
        stored = stored && retained;
        effects.deltas.push_back({ frame, input->source == "derived" ? 0 : state.reported, state.until });
        if (!frame->size()) {
            continue;
        }
        effects.history.require(frame->layout);
        if (retained) {
            const bool replayable = input->deduplicate && !late && input->source != "derived";
            effects.history.add(*frame, *input, replayable ? HistoryBatch::Kind::Replayable : HistoryBatch::Kind::Ordinary);
        }
        if (!late) {
            effects.updated.push_back(frame.get());
        }
        frames[count++] = std::move(frame);
    }
    if (rules) {
        alerts_.evaluate(*rules, deviceId, previous, alert::pointValues(*rules, state.points), state.reported, sample.observedAtMs, std::span(frames).first(count), effects.alerts);
    }
    if (count && subscribed_.contains(deviceId)) {
        // 最后一帧（含派生值）应用完毕后，投递端才能复用该事件的实时视图。
        effects.deltas.back().reportId = effects.events.add(*frames.front(), sample.deviceCode);
    }
    return late || !stored || sample.source == "derived";
}

void Owner::announce(ruvia::web_worker_context& context, Effects& effects) {
    if ((!effects.deltas.empty() || !effects.historic.empty()) && fanout_.wanted()) {
        const auto encode = [](const auto& ids) {
            return ids.size() > message::live::kMaximumIds ? std::string(Changes::kEverything) : message::live::joinIds(ids);
        };
        auto changes = std::make_shared<Changes>();
        changes->deltas = std::move(effects.deltas);
        changes->realtime = encode(effects.realtime);
        changes->history = encode(effects.historic);
        fanout_.publish(context, changes);
    }
    if (effects.alertIds || !effects.events.empty()) {
        context.worker_state<std::shared_ptr<Reports>>()->notify({ .alerts = std::move(effects.alertIds) });
    }
    if (reaction_ && sync_.pending()) {
        reaction_->notify();
    }
}

void Owner::discard(const Batch& batch) {
    for (const auto& work : batch) {
        states_.erase(work.deviceId);
        alerts_.forget(work.deviceId);
    }
}

void Owner::drop(Work& work, std::string_view reason) {
    for (auto& delivery : work.samples) {
        LOG_ERROR << "telemetry sample discarded: device=" << work.deviceId << " acquisition=" << delivery.sample.acquisitionId << " reason=" << reason;
        delivery.settle(false);
    }
    if (work.samples.empty()) {
        LOG_ERROR << "derived point expiry failed: device=" << work.deviceId << " reason=" << reason;
    }
    diagnostics_.incrementCounter("iot_engine_telemetry_discarded_total", work.samples.size());
}

ruvia::task<void> Owner::react(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop) {
    infra::WakeLatch wake(context.worker());

    struct Binding final {
        Owner& owner;

        ~Binding() { owner.reaction_ = nullptr; }
    } binding{ *this };

    reaction_ = &wake;
    ready.markReady();
    std::chrono::milliseconds delay = kRetryDelay;
    while (!stop.stop_requested()) {
        if (!sync_.pending()) {
            (void)co_await wake.wait({ .stop_token_ = stop });
            continue;
        }
        bool failed = false;
        try {
            co_await sync_.submit(context, stop);
            delay = kRetryDelay;
        } catch (const std::exception& error) {
            if (stop.stop_requested()) {
                break;
            }
            LOG_WARN << "telemetry follow-up failed: " << error.what();
            failed = true;
        }
        if (failed) {
            (void)co_await ruvia::sleep_for(context.worker(), delay, stop);
            delay = (std::min)(delay * 2, kRetryDelayLimit);
        }
    }
}

} // namespace service::telemetry
