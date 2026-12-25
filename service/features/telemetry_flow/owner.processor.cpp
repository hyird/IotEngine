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

#include "service/common/live/change.port.h"
#include "service/common/messaging/envelope.h"
#include "service/common/types/uuid.h"
#include "service/entities/device.entity.h"
#include "service/entities/telemetry.entity.h"
#include "service/features/open_access/delivery_catalog.h"
#include "service/infra/database/commit.h"
#include "service/infra/logging/log.h"

namespace service::telemetry {
namespace {

namespace topic = message::live::topic;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using Sample = message::ParsedDeviceMessage;

RUVIA_MODEL(HistoryKey, RUVIA_REQUIRED_FIELD(slot, std::int64_t), RUVIA_REQUIRED_FIELD(device_id, ruvia::uuid), RUVIA_REQUIRED_FIELD(observed, std::int64_t), RUVIA_REQUIRED_FIELD(id, ruvia::uuid));

// 积压达到 kFlushSize 立即提交；磁盘较慢时单个事务最多带走 kBatchLimit 条。
constexpr std::size_t kFlushSize = 256;
constexpr std::size_t kBatchLimit = 1024;
constexpr std::size_t kBatchBytes = 8U * 1024 * 1024;
// 推送有在途窗口，等待回执不阻塞接收，与轮询一起攒批。
constexpr auto kLinger = 20ms;
constexpr auto kRetryDelay = 100ms;
constexpr auto kRetryDelayLimit = 5000ms;
constexpr int kUncertainAttempts = 3;
// 长时间停机后逐个窗口补算，单个事务只推进有限步。
constexpr int kExpiriesPerCommit = 32;

// 数据本身无法入库，重试结果不变；其余错误都按数据库暂不可用处理。
bool invalidData(const ruvia::db_error& error) {
    const auto state = error.sqlstate().value_or(std::string_view{});
    return state.starts_with("22") || state.starts_with("23") || state.starts_with("54");
}

void earlier(std::optional<std::int64_t>& next, std::optional<std::int64_t> due) {
    if (due && (!next || *due < *next)) {
        next = due;
    }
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
    bool flushing{};

    [[nodiscard]] std::shared_ptr<const Changes> changes(bool confirmed) {
        const auto encode = [](const auto& ids) {
            return ids.size() > message::live::kMaximumIds ? std::string(Changes::kEverything) : message::live::joinIds(ids);
        };
        auto result = std::make_shared<Changes>();
        if (confirmed) {
            result->deltas = std::move(deltas);
        }
        result->realtime = encode(realtime);
        result->history = encode(historic);
        return result;
    }

    ruvia::task<void> persist(ruvia::db_executor database, bool replay) {
        // 共享原文、帧、快照、告警和外部待办在同一个隐式事务中提交。
        auto pipeline = database.pipeline();
        if (snapshots.size()) {
            snapshots.append(database, pipeline);
        }
        const bool reports = !alerts.empty() || !events.empty();
        const auto firstAlert = pipeline.size();
        alerts.append(database, pipeline);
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
        flushing = true;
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

    // 仅在流水线回包丢失时检查。任一实际写入的告警事件或严格前进的设备游标
    // 都能确认整个隐式事务；没有证据时仍须丢弃内存状态，按采集键恢复。
    ruvia::task<bool> cursorVisible(ruvia::db_executor database) const {
        using Device = service::entities::DeviceEntity;
        using State = service::entities::TelemetryStateEntity;
        // 事务只有一个结果，选一个真正写快照的设备即可。sequence 保证同一
        // 观测时间下接收时间严格递增；迟到和派生帧不推进游标，不能用来确认。
        std::unordered_map<std::string_view, const Frame*> cursors;
        for (const auto& delta : deltas) {
            if (delta.lastReportAtMs > 0 && delta.frame->at == delta.lastReportAtMs) {
                cursors.insert_or_assign(delta.frame->deviceId, delta.frame.get());
            }
        }
        auto id = saved.front();
        const Frame* cursor = nullptr;
        for (const auto device : saved) {
            if (const auto found = cursors.find(device); found != cursors.end()) {
                id = device;
                cursor = found->second;
                break;
            }
        }
        auto query = database.repository<State>().query_builder();
        const auto received = ruvia::pg_expr::json_get_text(State::column<"recent">().to_expr(), "received");
        query.select({ State::column<"last_report_at_ms">().select(), { "received", received } })
            .where(State::column<"device_id">() == id)
            .lock({ .mode_ = ruvia::db_row_lock::share });
        auto rows = co_await query.get_raw_many();
        if (rows.empty()) {
            // 初次插入的快照不可见，等原事务释放设备外键的键共享锁，再取新快照。
            auto wait = database.repository<Device>().query_builder();
            wait.select({ Device::column<"id">().select() }).where(Device::column<"id">() == id).lock({ .mode_ = ruvia::db_row_lock::update });
            (void)co_await wait.get_raw_many();
            rows = co_await query.get_raw_many();
        }
        co_return cursor && !rows.empty() && rows.front().at(0).raw_text() == std::to_string(cursor->at) && rows.front().at(1).raw_text() == std::to_string(cursor->receivedAt);
    }

    enum class Verification { Confirmed,
                              Unconfirmed,
                              Failed };

    ruvia::task<Verification> verify(ruvia::web_worker_context& context, ruvia::stop_token stop) {
        auto delay = kRetryDelay;
        for (int attempt = 0; attempt < kUncertainAttempts && !stop.stop_requested(); ++attempt) {
            try {
                const auto database = ruvia::db(context);
                const bool savedCursor = !saved.empty() && co_await cursorVisible(database);
                if (!alerts.empty()) {
                    alertIds = co_await alerts.committedIds(database);
                }
                co_return savedCursor || alertIds ? Verification::Confirmed : Verification::Unconfirmed;
            } catch (const ruvia::db_error& error) {
                LOG_ERROR << "telemetry commit verification failed: " << error.what();
                if (invalidData(error) || attempt + 1 == kUncertainAttempts) {
                    break;
                }
            }
            (void)co_await ruvia::sleep_for(context.worker(), delay, stop);
            delay *= 2;
        }
        co_return Verification::Failed;
    }

    // 普通批次不查历史。回包丢失或窗口外重投撞主键时，按原键一次查齐已存样本。
    // 这些样本已经提交，不能再推进最新值和同步规则。
    ruvia::task<void> findPersisted(ruvia::db_executor database, const Batch& batch) {
        using History = service::entities::TelemetryFrameEntity;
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

ruvia::task<Recovery> loadRecovery(ruvia::db_executor database, Policies& policies) {
    Recovery result;
    co_await policies.refresh(database);
    const auto snapshot = policies.current();
    auto sources = co_await sync::loadSources(database, *snapshot->routes);
    for (const auto& [device, rules] : *snapshot->alerts) {
        if (rules.offline) {
            sources.try_emplace(device);
        }
    }
    // 同一设备的告警、同步源与派生窗口在首次接入时一起交接。
    for (auto& row : co_await derived::loadDeadlines(database)) {
        auto id = std::move(row).take<"device_id">();
        auto source = sources.extract(id);
        result.push_back({ std::move(id), row.get<"due">(), source ? std::move(source.mapped()) : std::string{} });
    }
    for (auto& [id, source] : sources) {
        result.push_back({ id, std::nullopt, std::move(source) });
    }
    co_return result;
}

void Policies::changed(std::string_view name, std::string_view devices) {
    const std::array<bool, kSources> affected{
        name == topic::kDevice || name == topic::kAlertRule,
        name == topic::kDevice || name == topic::kSync,
        name == topic::kDeliveryTarget
    };
    const auto ids = message::live::splitIds(devices);
    {
        const std::lock_guard lock(mutex_);
        for (std::size_t i = 0; i < kSources; ++i) {
            if (!affected[i]) {
                continue;
            }
            auto& scope = sources_[i].queued;
            scope.all |= ids.empty();
            if (!scope.all) {
                for (const auto id : ids) {
                    scope.devices.emplace(id);
                }
            }
            changing_.store(true);
        }
    }
    for (std::size_t i = 0; i < kSources; ++i) {
        if (affected[i]) {
            sources_[i].changes.request();
        }
    }
}

// 只有配置切换期间检查设备范围。先登记唤醒再暂留样本，避免与发布交错时漏掉首报。
bool Policies::pending(std::string_view device, const std::weak_ptr<infra::WakeLatch>& wake) {
    const std::lock_guard lock(mutex_);
    for (auto& source : sources_) {
        if (!source.reading.contains(device) && !source.queued.contains(device)) {
            continue;
        }
        if (std::ranges::none_of(source.readers, [](const Reader& reader) {
                return reader.worker.is_current();
            })) {
            source.readers.push_back({ ruvia::worker_ref::current(), wake });
        }
        return true;
    }
    return false;
}

ruvia::task<std::shared_ptr<Policies::Snapshot>> Policies::read(ruvia::db_executor database, std::size_t source) {
    auto next = std::make_shared<Snapshot>();
    co_await database.in_transaction(
        [&next, source](ruvia::db_transaction& tx) -> ruvia::task<void> {
            if (source == kSources || source == Alerts) {
                next->alerts = co_await alert::loadRules(tx);
            }
            if (source == kSources || source == Routes) {
                next->routes = co_await sync::loadRoutes(tx);
            }
            if (source == kSources || source == Subscriptions) {
                next->subscribed = std::make_shared<const access::delivery::BoundDevices>(co_await access::delivery::loadBoundDevices(tx));
            }
        },
        ruvia::db_transaction_options{ .isolation_ = ruvia::db_transaction_isolation::repeatable_read, .access_mode_ = ruvia::db_transaction_access_mode::read_only }
    );
    co_return next;
}

ruvia::task<void> Policies::refresh(ruvia::db_executor database) {
    current_.store(co_await read(database, kSources));
}

void Policies::publish(Source& source, std::shared_ptr<Snapshot> next) {
    std::vector<Reader> readers;
    {
        const std::lock_guard lock(mutex_);
        // 不同来源可并行读取。只替换这次读到的索引，不能覆盖期间其他来源的新版本。
        const auto previous = current();
        if (!next->alerts) {
            next->alerts = previous->alerts;
        }
        if (!next->routes) {
            next->routes = previous->routes;
        }
        if (!next->subscribed) {
            next->subscribed = previous->subscribed;
        }
        current_.store(std::move(next));
        source.reading = {};
        readers.swap(source.readers);
        changing_.store(std::ranges::any_of(sources_, [](const Source& entry) {
            return !entry.reading.empty() || !entry.queued.empty();
        }));
    }
    for (auto& reader : readers) {
        (void)reader.worker.defer_completion([wake = std::move(reader.wake)] {
            if (const auto latch = wake.lock()) {
                latch->notify();
            }
        });
    }
}

ruvia::task<void> Policies::maintain(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t index) {
    auto& source = sources_[index];
    infra::WorkSignal::Waiter changes(source.changes, context.worker());
    ready.markReady();
    std::optional<Clock::time_point> retry;
    while (co_await changes.next(stop, retry)) {
        try {
            {
                const std::lock_guard lock(mutex_);
                // 失败不清 reading；下一批把期间新变更一起带走。
                source.reading.all |= source.queued.all;
                source.reading.devices.merge(source.queued.devices);
                source.queued = {};
                if (source.reading.empty()) {
                    retry.reset();
                    continue;
                }
            }
            const auto before = current()->alerts;
            auto next = co_await read(ruvia::db(context), index);
            const auto after = next->alerts;
            publish(source, std::move(next));
            if (after && !stop.stop_requested()) {
                auto& buffer = context.worker_state<Buffer>();
                for (const auto& [device, rules] : *after) {
                    if (!rules.offline) {
                        continue;
                    }
                    const auto old = before->find(device);
                    if (old == before->end() || std::ranges::any_of(rules.entries, [&](const auto& rule) {
                            return rule.conditions.usesOffline() && !rules.retains(old->second, rule);
                        })) {
                        buffer.review(device);
                    }
                }
            }
            retry.reset();
        } catch (const std::exception& error) {
            if (stop.stop_requested()) {
                break;
            }
            LOG_ERROR << "telemetry policy reload failed: " << error.what();
            retry = Clock::now() + 1s;
        }
    }
}

void Owner::restore(Recovery recovery) {
    reload();
    offline_ = std::move(recovery);
}

ruvia::task<void> Owner::consume(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop) {
    const auto ownerWake = std::make_shared<infra::WakeLatch>(context.worker());
    auto& wake = *ownerWake;
    policyWake_ = ownerWake;
    buffer_ = &context.worker_state<Buffer>();
    const auto recover = [this, &wake](const std::string& id) {
        // 换连接后不能依赖首报推进状态：可能只收到重投、补历史，甚至直接断开。
        if (reviews_.insert(id).second) {
            wake.notify();
        }
    };
    const auto review = [this, recover](const std::string& id) {
        const auto snapshot = policies_.current();
        const auto rules = snapshot->alerts->find(id);
        if (rules != snapshot->alerts->end() && rules->second.offline) {
            recover(id);
        }
    };
    buffer_->open(wake, context.worker_state<std::shared_ptr<WriteDirectory>>(), review, { .takeover = recover, .invalidate = [this](const std::string& id) {
                                                                                              evictAll_ |= id.empty();
                                                                                              if (!evictAll_) {
                                                                                                  evictions_.insert(id);
                                                                                              }
                                                                                          },
                                                                                           .forget = [this](const std::string& id) {
                                                                                               evictions_.erase(id);
                                                                                               reviews_.erase(id);
                                                                                               failed_.erase(id);
                                                                                               deadlines_.schedule(id, std::nullopt);
                                                                                               states_.erase(id);
                                                                                               alerts_.forget(id);
                                                                                               sync_.forget(id);
                                                                                           } });
    buffer_->demand(kFlushSize, kBatchBytes);

    struct Closing final {
        Buffer& buffer;

        ~Closing() { buffer.close(); }
    } closing{ *buffer_ };

    // 采集启动前在本地登记离线设备。首报若来自其他 Worker，仍走正常交接。
    for (const auto& entry : std::exchange(offline_, {})) {
        if (buffer_->claim(entry.id)) {
            deadlines_.schedule(entry.id, entry.due);
            sync_.restore(entry.id, entry.sources);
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
        if (pausedAt_ && policies_.current() != pausedAt_) {
            resume();
        }
        // 在途提交可能重排截止；因此在两批之间再处理配置变化和设备接管。
        for (const auto& id : reviews_) {
            failed_.erase(id);
            deadlines_.schedule(id, 0);
        }
        reviews_.clear();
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
        if (const auto it = positions.find(id); it != positions.end()) {
            batch[it->second].expired = true;
        } else {
            buffer_->holdDeadline(id);
            batch.push_back(Work{ std::move(id), {}, true });
        }
    }
    co_return batch;
}

void Owner::deferPending(Batch& batch) {
    const auto version = policies_.current();
    std::erase_if(batch, [&](Work& work) {
        if (!paused_.contains(work.deviceId) && !policies_.pending(work.deviceId, policyWake_)) {
            return false;
        }
        if (!pausedAt_) {
            pausedAt_ = version;
        }
        auto& paused = paused_[work.deviceId];
        if (work.samples.empty()) {
            paused = Paused::Deadline;
        } else if (work.expired && paused != Paused::Deadline) {
            paused = Paused::Both;
        }
        for (auto& delivery : work.samples) {
            buffer_->defer(std::move(delivery));
        }
        return true;
    });
}

void Owner::resume() {
    // 新提交不能越过同一设备已暂留的样本。仍受其他变更影响的设备在下批再次分流。
    buffer_->resume();
    for (const auto& [id, kind] : paused_) {
        if (kind != Paused::Samples) {
            reviews_.insert(id);
        }
        if (kind == Paused::Deadline) {
            buffer_->finished(id, 0);
        }
    }
    paused_.clear();
    pausedAt_.reset();
}

ruvia::task<bool> Owner::process(ruvia::web_worker_context& context, Batch batch, ruvia::stop_token stop) {
    std::vector<Batch> pending;
    pending.push_back(std::move(batch));
    auto check = HistoryCheck::None;
    int uncertainAttempts = 0;
    std::shared_ptr<const Changes> repair;
    bool reports = false;
    const auto recheck = [&] {
        if (repair) {
            fanout_.publish(context, repair);
            repair.reset();
        }
        if (std::exchange(reports, false)) {
            common::reportsReady(context);
        }
    };
    std::chrono::milliseconds delay = kRetryDelay;
    while (!pending.empty()) {
        auto& current = pending.back();
        // 提交重试和单条隔离期间也可能发生授权或策略变更。
        if (pausedAt_ || policies_.changing()) {
            recheck();
            deferPending(current);
            if (current.empty()) {
                pending.pop_back();
                continue;
            }
        }
        std::optional<std::string> failure;
        bool unavailable = false;
        bool uncertain = false;
        const auto started = Clock::now();
        Effects effects(context);
        try {
            const auto database = ruvia::db(context);
            co_await commit(database, current, effects, check);
        } catch (const ruvia::db_error& error) {
            if (effects.history.size() && check != HistoryCheck::Conflict && error.sqlstate() == "23505") {
                discard(current);
                check = HistoryCheck::Conflict;
                continue;
            }
            failure = error.what();
            unavailable = !invalidData(error);
            uncertain = effects.flushing && infra::database::commitUncertain(std::current_exception());
        } catch (const std::exception& error) {
            failure = error.what();
            uncertain = effects.flushing;
        }
        if (uncertain) {
            LOG_ERROR << "telemetry commit reply lost: " << *failure;
            const auto outcome = co_await effects.verify(context, stop);
            if (outcome == Effects::Verification::Confirmed) {
                failure.reset();
            } else {
                // 仅写历史时没有可锁的旧行。重读原键后仍严格插入，在途原事务
                // 后提交时也能通过唯一冲突回滚整个重试，不能把冲突当作写入成功。
                recheck();
                if (!effects.realtime.empty() || !effects.historic.empty()) {
                    repair = effects.changes(false);
                }
                reports = !effects.events.empty();
                if (outcome == Effects::Verification::Failed || ++uncertainAttempts == kUncertainAttempts) {
                    // 连复核都不可用时不能盲目重放，也不确认。恢复截止由原归属方完成。
                    if (outcome == Effects::Verification::Failed && !effects.alerts.empty()) {
                        common::changed(context, topic::kAlert);
                        reports = true;
                    }
                    recheck();
                    discard(current);
                    LOG_ERROR << "telemetry commit remains unconfirmed; rejecting batch: devices=" << current.size();
                    const auto now = message::utcNowMilliseconds();
                    for (auto& work : current) {
                        auto retry = std::optional{ now + kRetryDelayLimit.count() };
                        if (work.next && *work.next > now) {
                            earlier(retry, work.next);
                        }
                        deadlines_.schedule(work.deviceId, retry);
                        work.expired = false;
                        drop(work, "commit unconfirmed");
                    }
                    pending.pop_back();
                    uncertainAttempts = 0;
                    delay = kRetryDelay;
                    continue;
                }
                if (!effects.historic.empty()) {
                    check = HistoryCheck::Uncertain;
                }
                unavailable = true;
            }
        }
        if (!unavailable || !failure) {
            recheck();
        }
        // 通知或调度错误不能触发对已提交业务的重放。
        if (!failure) {
            if (!current.empty()) {
                committed(context, current, effects);
                diagnostics_.incrementCounter("iot_engine_telemetry_commit_microseconds_total", static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - started).count()));
            }
            pending.pop_back();
            uncertainAttempts = 0;
            delay = kRetryDelay;
            continue;
        }
        // 内存状态可能已推进到未提交的样本，重试时从库恢复。
        discard(current);
        if (unavailable) {
            if (stop.stop_requested()) {
                recheck();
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
        uncertainAttempts = 0;
        Batch rest;
        if (current.size() > 1) {
            const auto middle = current.begin() + static_cast<std::ptrdiff_t>(current.size() / 2);
            rest.assign(std::make_move_iterator(middle), std::make_move_iterator(current.end()));
            current.erase(middle, current.end());
        } else if (auto& samples = current.front().samples; samples.size() > 1) {
            const auto middle = samples.begin() + static_cast<std::ptrdiff_t>(samples.size() / 2);
            rest.push_back(Work{ current.front().deviceId, { std::make_move_iterator(middle), std::make_move_iterator(samples.end()) }, current.front().expired });
            samples.erase(middle, samples.end());
        } else {
            if (current.front().samples.empty()) {
                retryDeadline(current.front(), effects, *failure);
            } else {
                drop(current.front(), *failure);
            }
            pending.pop_back();
            continue;
        }
        pending.insert(pending.end() - 1, std::move(rest));
    }
    co_return true;
}

ruvia::task<void> Owner::commit(ruvia::db_executor database, Batch& batch, Effects& effects, HistoryCheck check) {
    const auto now = message::utcNowMilliseconds();
    reload();
    co_await prepare(database, effects.layouts, batch);
    if (batch.empty()) {
        co_return;
    }
    const auto configured = co_await expiring(database, batch, now);
    if (check != HistoryCheck::None) {
        co_await effects.findPersisted(database, batch);
    }
    for (auto& work : batch) {
        apply(work, states_.at(work.deviceId), configured.contains(work.deviceId), now, effects);
    }
    co_await effects.persist(database, check == HistoryCheck::Conflict);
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
        deadlines_.schedule(work.deviceId, work.next);
        samples += work.samples.size();
        for (auto& delivery : work.samples) {
            delivery.settle(delivery.sample.historyOnly || delivery.sample.linkId == state.link);
        }
    }
    announce(context, effects);
    for (const auto& work : batch) {
        buffer_->finished(work.deviceId, work.samples.size());
    }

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

void Owner::reload() {
    auto next = policies_.current();
    if (snapshot_ != next) {
        alerts_.bind(next->alerts);
        sync_.bind(next->routes);
        snapshot_ = std::move(next);
    }
}

ruvia::task<void> Owner::prepare(ruvia::db_executor database, LayoutCache& layouts, Batch& batch) {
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
    for (auto& work : batch) {
        if (!states_.contains(work.deviceId)) {
            // 重建后即使本批没有可推进实时状态的样本，也必须登记恢复出的截止。
            work.expired = true;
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
            deadlines_.schedule(work.deviceId, std::nullopt);
            failed_.erase(work.deviceId);
            sync_.forget(work.deviceId);
            if (work.samples.empty()) {
                buffer_->finished(work.deviceId, 0);
            } else {
                work.expired = false;
                drop(work, "device removed");
            }
            return true;
        });
    }
    std::vector<std::string_view> evaluated;
    for (const auto& work : batch) {
        if (alerts_.find(work.deviceId)) {
            evaluated.push_back(work.deviceId);
        }
    }
    co_await alerts_.prepare(database, evaluated);
}

ruvia::task<Owner::DeviceIds> Owner::expiring(ruvia::db_executor database, const Batch& batch, std::int64_t now) {
    std::vector<const derived::persistence::Trigger*> triggers;
    for (const auto& work : batch) {
        if (!work.expired) {
            continue;
        }
        const auto found = states_.find(work.deviceId);
        if (found != states_.end() && found->second.calculation.deadline().value_or(now + 1) <= now) {
            triggers.push_back(&found->second.calculation.trigger());
        }
    }
    return derived::stillConfigured(database, std::move(triggers));
}

const Owner::FailedDeadlines* Owner::deferredDeadlines(Work& work, std::int64_t now) {
    auto it = failed_.find(work.deviceId);
    if (it == failed_.end()) {
        return nullptr;
    }
    auto& failed = it->second;
    // 同一设备的多个失败规则分开复核，避免一个永久错误压住其他规则。
    if (work.expired) {
        if (failed.window && *failed.window <= now) {
            failed.window.reset();
        } else if (!failed.rules.empty()) {
            auto retry = std::ranges::min_element(failed.rules, {}, &alert::DeferredRules::value_type::second);
            if (retry->second <= now) {
                failed.rules.erase(retry);
            }
        }
    }
    if (!failed.window && failed.rules.empty()) {
        failed_.erase(it);
        return nullptr;
    }
    work.next = failed.window;
    for (const auto& [id, at] : failed.rules) {
        earlier(work.next, at);
    }
    return &failed;
}

void Owner::apply(Work& work, DeviceState& state, bool configured, std::int64_t now, Effects& effects) {
    work.evaluated = false;
    work.next.reset();
    const auto* failed = failed_.empty() ? nullptr : deferredDeadlines(work, now);
    const auto* deferred = failed ? &failed->rules : nullptr;
    const auto stored = effects.history.size();
    const auto reported = effects.deltas.size();
    effects.updated.clear();
    bool save = false;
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
        const bool checkpoint = observe(work, state, sample, now, effects);
        save = save || checkpoint;
        if (id) {
            // 首条可重投的上报建立恢复游标，此前设备可能只轮询过。
            save = save || state.recent.empty();
            state.remember({ *id, checkpoint ? 0 : sample.observedAtMs, sample.occurredAtMs });
        }
    }
    if (work.expired && !(failed && failed->window) && effects.deltas.size() == reported) {
        // 重投、补历史等不能推迟窗口到期。停报期间定义变化则关闭旧窗口。
        // 迟到样本也可能更换派生计划，不能把旧计划的配置核对结果用于新窗口。
        for (int step = 0; step < kExpiriesPerCommit && state.calculation.deadline().value_or(now + 1) <= now; ++step) {
            save = true;
            if (!configured) {
                state.calculation = {};
            } else if (auto output = state.calculation.expire()) {
                (void)observe(work, state, *output, now, effects, deferred);
            }
        }
    }
    if (work.expired && !work.evaluated) {
        const auto* rules = alerts_.find(work.deviceId);
        state.offlineAt = rules && rules->offline ? alerts_.evaluate(*rules, work.deviceId, {}, state, now, now, {}, effects.alerts, deferred) : std::nullopt;
    }
    // SL651 空活动之后的迟到帧仍可改变窗口；离线截止只由实际告警求值改变。
    earlier(work.next, state.offlineAt);
    if (!failed || !failed->window) {
        earlier(work.next, state.calculation.deadline());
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
bool Owner::observe(Work& work, DeviceState& state, Sample& sample, std::int64_t now, Effects& effects, const alert::DeferredRules* deferred) {
    const auto& deviceId = work.deviceId;
    state.sequence(sample);
    const bool late = sample.observedAtMs < state.reported;
    work.evaluated |= !late;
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
    if (!late) {
        state.offlineAt = rules ? alerts_.evaluate(*rules, deviceId, previous, state, sample.observedAtMs, now, std::span(frames).first(count), effects.alerts, deferred) : std::nullopt;
    }
    if (count) {
        // 最后一帧（含派生值）应用完毕后，投递端才能复用该事件的实时视图。
        effects.deltas.back().reportId = effects.events.add(*frames.front(), sample.deviceCode, *snapshot_->subscribed, now);
    }
    return late || !stored || sample.source == "derived";
}

void Owner::announce(ruvia::web_worker_context& context, Effects& effects) {
    if ((!effects.deltas.empty() || !effects.historic.empty()) && fanout_.wanted()) {
        fanout_.publish(context, effects.changes(true));
    }
    if (effects.alertIds) {
        common::changed(context, topic::kAlert, *effects.alertIds);
    }
    if (effects.alertIds || !effects.events.empty()) {
        common::reportsReady(context);
    }
}

void Owner::discard(const Batch& batch) {
    for (const auto& work : batch) {
        states_.erase(work.deviceId);
        alerts_.forget(work.deviceId);
    }
}

void Owner::retryDeadline(Work& work, const Effects& effects, std::string_view reason) {
    LOG_ERROR << "device deadline failed: device=" << work.deviceId << " reason=" << reason;
    const auto now = message::utcNowMilliseconds();
    const auto retry = now + kRetryDelayLimit.count();
    auto next = std::optional{ retry };
    if (effects.flushing) {
        if (effects.snapshots.size()) {
            // 窗口写入与本轮告警一起回滚。暂缓窗口，单独按库内状态复核离线条件。
            failed_[work.deviceId].window = retry;
            if (const auto* rules = alerts_.find(work.deviceId); rules && rules->offline) {
                next = now + kRetryDelay.count();
            }
        } else if (!effects.alerts.empty()) {
            next = effects.alerts.defer(failed_[work.deviceId].rules, retry, now + kRetryDelay.count());
        }
        if (work.next) {
            earlier(next, *work.next > now ? *work.next : now + kRetryDelay.count());
        }
    }
    deadlines_.schedule(work.deviceId, next);
    buffer_->finished(work.deviceId, 0);
}

void Owner::drop(Work& work, std::string_view reason) {
    for (auto& delivery : work.samples) {
        LOG_ERROR << "telemetry sample discarded: device=" << work.deviceId << " acquisition=" << delivery.sample.acquisitionId << " reason=" << reason;
        delivery.settle(false);
    }
    if (work.expired) {
        reviews_.insert(work.deviceId);
    }
    diagnostics_.incrementCounter("iot_engine_telemetry_discarded_total", work.samples.size());
    buffer_->finished(work.deviceId, work.samples.size());
}

ruvia::task<void> Owner::react(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop) {
    infra::WakeLatch wake(context.worker());
    ready.markReady();
    co_await sync_.submit(context, wake, stop);
}

} // namespace service::telemetry
