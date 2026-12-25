#include "service/features/gb28181/gb28181.runtime.h"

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

CollectorRuntime::CollectorRuntime(ruvia::event_loop_ref loop, common::UuidV7State& uuidState, Config config, std::size_t index, std::shared_ptr<Directory> directory, ruvia::web_worker_context& context)
    : uuidState_(uuidState), config_(std::move(config)), loop_(std::move(loop)), worker_(loop_.worker()), index_(index), directory_(std::move(directory)), context_(context),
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
                                                    return !stopping_ && !projectionQueue_.barriersFull() && !projectionQueue_.full();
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
        projectionScope_.spawn(projectionLoop());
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
    if (!projectionQueue_.empty()) {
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
    projectionQueue_.clear();
    directory_->detach(index_);
    sip_.reset();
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
    if (projectionQueue_.pushDevice(device, change, owner)) {
        projectionWake_.notify();
    } else {
        LOG_WARN << "[GB28181] projection backlog full, device=" << device.id;
    }
}

void CollectorRuntime::enqueueStreamProjection(const media::StreamStatus& stream) {
    if (const auto owner = directory_->streamChange(index_, stream)) {
        if (projectionQueue_.pushStream(stream, *owner)) {
            projectionWake_.notify();
        } else {
            LOG_WARN << "[GB28181] projection backlog full, stream=" << stream.stream;
        }
    }
}

void CollectorRuntime::enqueueBarrier(ProjectionCompletion completion, std::uint64_t after) {
    if (stopping_ || projectionQueue_.barriersFull()) {
        completion(false);
        return;
    }
    projectionQueue_.pushBarrier(std::move(completion), after);
}

ruvia::task<bool> CollectorRuntime::waitForProjection(std::uint64_t after, ruvia::operation_options options) {
    auto [completion, receiver] = infra::makeWorkerCompletion<bool>(worker_);
    auto shared = std::make_shared<infra::WorkerCompletionSender<bool>>(std::move(completion));
    enqueueBarrier([shared](bool success) {
        (void)shared->complete(success);
    },
                   after);
    auto result = co_await receiver.wait(std::move(options));
    co_return result.has_value() && std::move(result).take_value();
}

ruvia::task<void> CollectorRuntime::projectionLoop() {
    const auto stop = projectionScope_.token();
    try {
        while (co_await projectionWake_.wait({ .stop_token_ = stop }) == ruvia::wait_status::value) {
            if (stop.stop_requested()) {
                co_return;
            }
            while (auto write = projectionQueue_.takeReady()) {
                projectionScope_.spawn(project(std::move(*write)));
            }
        }
    } catch (...) {
        if (!stop.stop_requested()) {
            loop_.report_failure(std::current_exception());
        }
    }
}

ruvia::task<void> CollectorRuntime::project(ProjectionQueue::Write write) {
    const auto stop = projectionScope_.token();
    bool persisted = false;
    try {
        while (!stop.stop_requested()) {
            if (const auto* rename = std::get_if<RenameProjection>(&write.event);
                rename && (rename->stop.stop_requested() || std::chrono::steady_clock::now() >= rename->deadline)) {
                break;
            }
            try {
                persisted = co_await DeviceProjector::apply(context_, *directory_, write.event, stop);
                break;
            } catch (const ruvia::db_error& error) {
                LOG_WARN << "[GB28181] projection failed: " << error.what();
                if (!retryable(error)) {
                    break;
                }
            }
            // Retry only this idempotent PG write, never the SIP/SDK action.
            (void)co_await ruvia::sleep_for(worker_, std::chrono::milliseconds(250), stop);
        }
    } catch (const std::exception& error) {
        LOG_WARN << "[GB28181] projection not confirmed: " << error.what();
    }
    projectionQueue_.finish(write, persisted && !stop.stop_requested());
    if (!projectionQueue_.busy(write.generation())) {
        controls_->projectionFinished();
    }
    if (!projectionQueue_.empty()) {
        projectionWake_.notify();
    } else if (drainWake_) {
        drainWake_->notify();
    }
}

ruvia::task<void> CollectorRuntime::controlLoop() {
    try {
        while (auto item = co_await controls_->next(projectionQueue_, scope_.token())) {
            if (item->reply.expired()) {
                controls_->finished(item->payload.owner.generation);
                continue;
            }
            scope_.spawn(runControl(std::move(*item)));
        }
    } catch (...) {
        if (!stopping_) {
            loop_.report_failure(std::current_exception());
        }
    }
}

ruvia::task<void> CollectorRuntime::runControl(Controls::Item item) {
    auto& command = item.payload;
    try {
        const auto before = projectionQueue_.sequence();
        sip::SipServer::Control control{ command.owner.generation, command.deadline, command.stop };
        auto result = execute(command, control);
        // The HTTP caller can detach without cancelling an already-started
        // projection. That registration remains busy until the write retires.
        const ruvia::linked_operation_options wait({ .timeout_ = ruvia::operation_timeout(command.deadline), .stop_token_ = command.stop }, scope_.token());
        const bool persisted = projectionQueue_.sequence() == before || co_await waitForProjection(before, wait.options());
        bool sent = true;
        if (control.written) {
            auto write = co_await control.written->wait(wait.options());
            sent = write.has_value() && std::move(write).take_value();
        }
        if (!sent || !persisted || stopping_ || command.stop.stop_requested() || std::chrono::steady_clock::now() >= command.deadline ||
            !devices_.registered(command.request.deviceId, command.owner.generation) || !directory_->owns(command.request.deviceId, command.owner)) {
            if (const auto* preview = std::get_if<message::gb28181::PreviewStart>(&result)) {
                (void)sip_->stopPreview(std::string(preview->get<"sessionId">()->view()));
            }
            throw std::runtime_error(!sent ? "GB28181 SIP write was not confirmed" : !persisted ? "GB28181 projection was not durably confirmed"
                                                                                                : "GB28181 command expired, cancelled or lost its owner");
        }
        item.settle(std::move(result));
    } catch (...) {
        item.settle({}, std::current_exception());
    }
    controls_->finished(command.owner.generation);
}

message::gb28181::ControlResult CollectorRuntime::execute(Command& command, sip::SipServer::Control& control) {
    if (stopping_ || command.owner.collector != index_ ||
        !devices_.registered(command.request.deviceId, command.owner.generation) || !directory_->executable(command)) {
        throw std::runtime_error("GB28181 command expired, cancelled or lost its owner");
    }
    auto& request = command.request;
    const auto& id = request.deviceId;
    const auto& channel = request.channelId;
    using Operation = message::gb28181::Operation;
    if ((request.operation == Operation::PreviewStart || request.operation == Operation::PreviewStop) &&
        (projectionQueue_.barriersFull() || projectionQueue_.full())) {
        throw std::runtime_error("GB28181 projection backlog full");
    }
    switch (request.operation) {
        case Operation::Catalog:
            if (sip_->queryCatalog(id, &control)) {
                return {};
            }
            break;
        case Operation::RenameDevice:
        case Operation::RenameChannel:
            if (request.operation == Operation::RenameChannel && !devices_.findRouteSnapshot(id, channel)->channelExists) {
                break;
            }
            if (projectionQueue_.barriersFull() || !projectionQueue_.pushRename({ id, std::move(request.channelId), std::move(request.name), command.owner, command.deadline, command.stop })) {
                throw std::runtime_error("GB28181 projection backlog full");
            }
            projectionWake_.notify();
            return {};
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
