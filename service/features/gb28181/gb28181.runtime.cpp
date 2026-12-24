#include "service/features/gb28181/gb28181.runtime.h"

#include <algorithm>
#include <chrono>
#include <exception>
#include <stdexcept>
#include <utility>
#include <variant>

#include <ruvia/db_result.h>
#include <ruvia/worker_timer.h>

#include "service/features/gb28181/gb28181.protocol.h"
#include "service/features/gb28181/projection/device_projection.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/completion.h"

namespace service::gb28181 {
namespace {

bool retryable(const ruvia::db_error& error) {
    using Kind = ruvia::db_error_kind;
    return error.kind() == Kind::connection_lost || error.kind() == Kind::serialization_failure ||
        error.kind() == Kind::deadlock_detected || error.kind() == Kind::lock_timeout || error.kind() == Kind::statement_timeout;
}

} // namespace

void GbProjectionRuntime::start(const infra::WorkerLaunch& launch) {
    tasks_.start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t) {
        return consume(context, ready, stop);
    });
}

ruvia::task<bool> GbProjectionRuntime::submit(ProjectionEvent& event, ruvia::stop_token stop) {
    if (!wake_ || pending_) {
        throw std::logic_error("GB28181 projector unavailable or already busy");
    }
    auto [reply, receiver] = infra::makeWorkerCompletion<bool>(ruvia::worker_ref::current());
    pending_.emplace(std::move(event), stop, std::move(reply));
    wake_->notify();
    auto result = co_await receiver.wait({ .stop_token_ = stop });
    co_return result.has_value() && std::move(result).take_value();
}

ruvia::task<void> GbProjectionRuntime::consume(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop) {
    auto& directory = *context.worker_state<std::shared_ptr<Directory>>();
    wake_.emplace(context.worker());

    struct Close {
        GbProjectionRuntime& runtime;

        ~Close() {
            runtime.wake_.reset();
            runtime.pending_.reset();
        }
    } close{ *this };

    ready.markReady();
    while (co_await wake_->wait({ .stop_token_ = stop }) == ruvia::wait_status::value) {
        bool persisted = false;
        while (!stop.stop_requested() && !pending_->cancelled.stop_requested()) {
            try {
                persisted = co_await DeviceProjector::apply(context, directory, pending_->event);
                break;
            } catch (const ruvia::db_error& error) {
                LOG_WARN << "[GB28181] projection failed: " << error.what();
                if (!retryable(error)) {
                    break;
                }
            } catch (const std::exception& error) {
                LOG_WARN << "[GB28181] invalid projection: " << error.what();
                break;
            }
            // Retry the idempotent write in place, never the SIP/SDK action.
            (void)co_await ruvia::sleep_for(context.worker(), std::chrono::milliseconds(250), stop);
        }
        auto reply = std::move(pending_->reply);
        pending_.reset();
        (void)reply.complete(persisted);
    }
}

CollectorRuntime::CollectorRuntime(ruvia::event_loop_ref loop, common::UuidV7State& uuidState, Config config, std::size_t index, std::shared_ptr<Directory> directory, GbProjectionRuntime& projector)
    : uuidState_(uuidState), config_(std::move(config)), loop_(std::move(loop)), worker_(loop_.worker()), index_(index), directory_(std::move(directory)), projector_(projector),
      scope_(worker_), projectionScope_(worker_),
      devices_([this](const device::Device& device, device::DeviceChange change) {
          enqueueDeviceProjection(device, change);
      }),
      streams_([this](const media::StreamStatus& stream) {
          enqueueStreamProjection(stream);
      }) {}

CollectorRuntime::~CollectorRuntime() {
    if (started_ || sdk_ || scope_.size() != 0 || projectionScope_.size() != 0) {
        std::terminate();
    }
}

void CollectorRuntime::requireCurrentLoop() const {
    if (!worker_.is_current()) {
        throw std::logic_error("GB28181 CollectorRuntime operation must run on its owning loop");
    }
}

void CollectorRuntime::registerSdkRoute() {
    media::SdkSupervisor::CollectorCallbacks callbacks;
    callbacks.onStreamChanged = [this](std::string app, std::string stream, std::string schema, bool online, int readerCount) {
        if (!stopping_ && !directory_->streamDevice(stream).empty()) {
            const bool streamOnline = streams_.updateStreamChanged(app, stream, schema, online, readerCount);
            sip_->markStreamOnline(stream, streamOnline);
        }
    };
    callbacks.onRtpDetached = [this](std::string stream) {
        if (!stopping_) {
            (void)sip_->stopPreviewByStream(stream);
        }
    };
    sdk_ = media::sdkSupervisor().registerCollector(index_, loop_, std::move(callbacks));
}

ruvia::task<void> CollectorRuntime::initialize() {
    requireCurrentLoop();
    if (started_) {
        co_return;
    }
    if (stopping_) {
        throw std::logic_error("GB28181 CollectorRuntime cannot restart");
    }
    controls_->open(worker_);
    std::exception_ptr failure;
    try {
        config_.validate();
        registerSdkRoute();
        sip_ = std::make_shared<sip::SipServer>(uuidState_, config_.sip, config_.media, devices_, sdk_, loop_, [this](const std::string& stream, unsigned int viewers) {
            if (!stopping_) {
                streams_.updateViewerCount(stream, static_cast<int>(viewers));
            }
        },
                                                index_,
                                                directory_->replay,
                                                [this] {
                                                    // SIP handling is synchronous up to the acknowledgement.
                                                    // Failures in earlier background cleanup are not its receipt.
                                                    lastSipBarrierSequence_ = projectionQueue_.sequence();
                                                    return !stopping_ && !projectionQueue_.barriersFull() && projectionQueue_.size() < 2 * kProjectionBarrierCapacity;
                                                },
                                                [this](const std::string& id, std::uint64_t generation) {
                                                    return directory_->owns(id, { index_, generation });
                                                });
        sip_->setAcknowledgementHandler([this](ProjectionCompletion completion) {
            enqueueBarrier(std::move(completion), lastSipBarrierSequence_);
            lastSipBarrierSequence_ = projectionQueue_.sequence();
        });
        sip_->setStreamClosedHandler([this](const std::string& id, std::uint64_t generation) {
            streams_.closeStream(id);
            directory_->closeStream({ index_, generation }, id);
        });
        sip_->setPreviewClosedHandler([this](const std::string& id, std::uint64_t generation) {
            directory_->closeSession({ index_, generation }, id);
        });
        directory_->attach(index_, worker_, controls_, sip_, { .started = sdk_->started(), .ports = sdk_->ports(), .capabilities = sdk_->capabilities() });
        sip_->start();
        started_ = true;
        scope_.spawn(controlLoop());
    } catch (...) {
        failure = std::current_exception();
    }
    if (failure) {
        co_await shutdown();
        std::rethrow_exception(failure);
    }
}

ruvia::task<void> CollectorRuntime::shutdown() {
    requireCurrentLoop();
    if (stopping_) {
        co_return;
    }
    stopping_ = true;
    started_ = false;
    scope_.request_stop();
    controls_->close();
    if (sip_) {
        sip_->stop();
    }
    if (sdk_) {
        media::sdkSupervisor().unregisterCollector(index_);
        sdk_.reset();
    }
    try {
        co_await scope_.join();
    } catch (const std::exception& error) {
        LOG_WARN << "[GB28181] control shutdown: " << error.what();
    }
    // SIP stop emits final offline events. A cancelled projection on shutdown
    // never issues a positive acknowledgement.
    if (projectionDrainRunning_) {
        drainWake_.emplace(worker_);
        const auto status = co_await drainWake_->wait({ .timeout_ = std::chrono::seconds(5) });
        if (status != ruvia::wait_status::value) {
            LOG_WARN << "[GB28181] shutdown cancelled pending projections";
        }
        drainWake_.reset();
    }
    projectionScope_.request_stop();
    try {
        co_await projectionScope_.join();
    } catch (const std::exception& error) {
        LOG_WARN << "[GB28181] projection shutdown: " << error.what();
    }
    for (auto& barrier : projectionQueue_.clear()) {
        barrier.complete(false);
    }
    directory_->detach(index_);
    sip_.reset();
}

void CollectorRuntime::startProjectionDrain() {
    if (ruvia::lane_lease lease{ projectionDrainRunning_ }) {
        projectionScope_.spawn(drainProjection(std::move(lease)));
    }
}

void CollectorRuntime::enqueueDeviceProjection(const device::Device& device, device::DeviceChange change) {
    const Owner owner{ index_, device.sessionGeneration };
    if (change == device::DeviceChange::Registration) {
        // The replaced endpoint may already have queued its final offline
        // event. That event is not part of the new REGISTER's receipt.
        lastSipBarrierSequence_ = projectionQueue_.sequence();
        directory_->registerDevice(device.id, owner);
        change = device::DeviceChange::Status;
    } else if (!device.online) {
        directory_->disconnect(device.id, owner);
    }
    projectionQueue_.pushDevice(device, change, owner);
    startProjectionDrain();
}

void CollectorRuntime::enqueueStreamProjection(const media::StreamStatus& stream) {
    if (const auto owner = directory_->streamChange(index_, stream)) {
        projectionQueue_.pushStream(stream, *owner);
        startProjectionDrain();
    }
}

void CollectorRuntime::enqueueBarrier(ProjectionCompletion completion, std::uint64_t after) {
    if (stopping_ || projectionQueue_.barriersFull()) {
        completion(false);
        return;
    }
    projectionQueue_.pushBarrier(std::move(completion), after);
    startProjectionDrain();
}

ruvia::task<bool> CollectorRuntime::waitForProjection(std::uint64_t after) {
    auto [completion, receiver] = infra::makeWorkerCompletion<bool>(worker_);
    auto shared = std::make_shared<infra::WorkerCompletionSender<bool>>(std::move(completion));
    enqueueBarrier([shared](bool success) {
        (void)shared->complete(success);
    },
                   after);
    auto result = co_await receiver.wait({ .stop_token_ = scope_.token() });
    co_return result.has_value() && std::move(result).take_value();
}

ruvia::task<void> CollectorRuntime::drainProjection(ruvia::lane_lease lease) {
    // Later changes may coalesce locally, but cannot pass an uncommitted write.
    for (auto draining = std::move(lease); !projectionQueue_.empty() && !projectionScope_.stop_requested();) {
        auto event = projectionQueue_.pop();
        if (const auto* barrier = std::get_if<ProjectionBarrier>(&event)) {
            barrier->complete(!projectionQueue_.failedBetween(barrier->after, barrier->through));
        } else {
            auto* device = std::get_if<DeviceProjection>(&event);
            auto sequences = std::move(device ? device->sequences : std::get<StreamProjection>(event).sequences);
            bool persisted = false;
            try {
                persisted = co_await projector_.submit(event, projectionScope_.token());
            } catch (const std::exception& error) {
                LOG_WARN << "[GB28181] projection not confirmed: " << error.what();
            }
            if (!persisted) {
                projectionQueue_.recordFailure(std::move(sequences));
            }
        }
        projectionQueue_.pruneFailures(std::min(lastSipBarrierSequence_, activeControlProjection_.value_or(projectionQueue_.sequence())));
    }
    if (drainWake_) {
        drainWake_->notify();
    }
}

ruvia::task<void> CollectorRuntime::controlLoop() {
    while (auto item = co_await controls_->next(scope_.token())) {
        if (item->reply.expired()) {
            continue;
        }
        try {
            const auto before = projectionQueue_.sequence();
            activeControlProjection_ = before;
            auto& command = item->payload;
            sip::SipServer::Control control{ command.owner.generation, command.deadline, command.stop };
            auto result = execute(command, control);
            const bool persisted = projectionQueue_.sequence() == before || co_await waitForProjection(before);
            bool sent = true;
            if (control.written) {
                auto write = co_await control.written->wait({ .timeout_ = ruvia::operation_timeout(control.deadline), .stop_token_ = control.stop });
                sent = write.has_value() && std::move(write).take_value() && directory_->owns(command.request.deviceId, command.owner);
            }
            if (!sent || !persisted) {
                if (const auto* preview = std::get_if<message::gb28181::PreviewStart>(&result)) {
                    (void)sip_->stopPreview(std::string(preview->get<"sessionId">()->view()));
                }
                throw std::runtime_error(sent ? "GB28181 projection was not durably confirmed" : "GB28181 SIP write was not confirmed");
            }
            item->settle(std::move(result));
        } catch (...) {
            item->settle({}, std::current_exception());
        }
        activeControlProjection_.reset();
    }
}

message::gb28181::ControlResult CollectorRuntime::execute(Command& command, sip::SipServer::Control& control) {
    if (stopping_ || projectionQueue_.barriersFull() || command.owner.collector != index_ ||
        !devices_.registered(command.request.deviceId, command.owner.generation) || !directory_->executable(command)) {
        throw std::runtime_error("GB28181 command expired, cancelled or lost its owner");
    }
    auto& request = command.request;
    const auto& id = request.deviceId;
    const auto& channel = request.channelId;
    using Operation = message::gb28181::Operation;
    switch (request.operation) {
        case Operation::Catalog:
            if (sip_->queryCatalog(id, &control)) {
                return {};
            }
            break;
        case Operation::RenameDevice:
            if (devices_.updateDeviceName(id, std::move(request.name))) {
                return {};
            }
            break;
        case Operation::RenameChannel:
            if (devices_.updateChannelName(id, channel, std::move(request.name))) {
                return {};
            }
            break;
        case Operation::PreviewStart: {
            const auto preview = sip_->startPreview(id, channel, &control);
            if (!preview) {
                break;
            }
            if (!directory_->preview(command.owner, id, preview->sessionId, preview->streamId)) {
                (void)sip_->stopPreview(preview->sessionId);
                break;
            }
            return control_protocol::previewStart(*preview);
        }
        case Operation::PreviewStop:
            if (const auto result = sip_->stopPreview(request.sessionId, &control)) {
                return control_protocol::previewStop(*result);
            }
            break;
        case Operation::PreviewHeartbeat:
            if (sip_->renewPreview(request.sessionId)) {
                return {};
            }
            break;
        case Operation::Ptz:
            if (sip_->sendPtzControl(id, channel, request.action, request.speed, &control)) {
                return {};
            }
            break;
        case Operation::PtzPosition:
            if (sip_->sendPtzPreciseControl(id, channel, request.pan, request.tilt, request.zoom, &control)) {
                return {};
            }
            break;
        case Operation::Recording:
        case Operation::RecordingStart:
        case Operation::RecordingStop: {
            media::ZlmSdk::OwnerScope owner(index_);
            if (request.operation == Operation::Recording) {
                return sdk_->isMp4Recording(request.streamId);
            }
            const bool changed = request.operation == Operation::RecordingStart ? sdk_->startMp4Recording(request.streamId) : sdk_->stopMp4Recording(request.streamId);
            if (changed) {
                return {};
            }
            break;
        }
    }
    throw std::runtime_error("GB28181 device, channel or media session unavailable");
}

} // namespace service::gb28181
