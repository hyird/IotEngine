#include <chrono>
#include <cstdlib>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "service/common/gb28181/gb28181.message.h"
#include "service/features/gb28181/device/device.protocol.h"
#include "service/features/gb28181/directory.h"
#include "service/features/gb28181/gb28181.protocol.h"
#include "service/features/gb28181/gb28181.types.h"
#include "service/features/gb28181/media/media.runtime.h"
#include "service/features/gb28181/projection/projection_queue.h"

namespace {

using service::gb28181::DeviceProjection;
using service::gb28181::ProjectionBarrier;
using service::gb28181::ProjectionQueue;
using service::gb28181::StreamProjection;
using service::gb28181::device::Channel;
using service::gb28181::device::Device;
using service::gb28181::device::DeviceChange;
using service::gb28181::device::DeviceRegistry;
using service::gb28181::media::StreamRegistry;
using service::gb28181::media::StreamStatus;

void require(bool condition, std::string_view message) {
    if (!condition) {
        throw std::runtime_error(std::string(message));
    }
}

Device queuedDevice(std::string id, std::string name) {
    Device device;
    device.id = std::move(id);
    device.name = std::move(name);
    return device;
}

StreamStatus queuedStream(std::string stream, bool online, int readers) {
    StreamStatus status;
    status.app = "rtp";
    status.stream = std::move(stream);
    status.schema = "rtsp";
    status.online = online;
    status.readerCount = readers;
    return status;
}

void testProjectionQueueCoalescing() {
    ProjectionQueue queue(8);
    const service::gb28181::Owner first{ 0, 11 }, next{ 0, 12 };
    queue.pushDevice(queuedDevice("camera-1", "first"), DeviceChange::Status, first);
    queue.pushDevice(queuedDevice("camera-1", "second"), DeviceChange::Catalog, first);
    queue.pushDevice(queuedDevice("camera-1", "other owner"), DeviceChange::Status, next);
    queue.pushStream(queuedStream("stream-1", true, 1), first);
    queue.pushStream(queuedStream("stream-1", false, 0), first);
    require(queue.size() == 3 && queue.sequence() == 5, "projection queue did not coalesce per aggregate and generation");

    auto event = queue.pop();
    const auto* device = std::get_if<DeviceProjection>(&event);
    require(device && device->device.name == "second" && device->changes.contains(DeviceChange::Status) && device->changes.contains(DeviceChange::Catalog) && !device->changes.contains(DeviceChange::DeviceName) && device->sequences.first == 1 && device->sequences.last == 2, "coalesced device projection lost its snapshot, changes or range");
    auto second = queue.pop();
    const auto* otherOwner = std::get_if<DeviceProjection>(&second);
    require(otherOwner && otherOwner->owner == next && otherOwner->sequences.first == 3 && otherOwner->sequences.last == 3, "another registration was merged");
    auto third = queue.pop();
    const auto* stream = std::get_if<StreamProjection>(&third);
    require(stream && !stream->stream.online && stream->stream.readerCount == 0 && stream->sequences.first == 4 && stream->sequences.last == 5, "coalesced stream projection did not keep the latest state");
    require(queue.empty(), "projection queue retained popped events");

    queue.pushDevice(queuedDevice("camera-1", "third"), DeviceChange::DeviceName, first);
    queue.pushDevice(queuedDevice("camera-1", "fourth"), DeviceChange::ChannelName, first);
    auto newer = queue.pop();
    const auto& newerDevice = std::get<DeviceProjection>(newer);
    require(newerDevice.device.name == "fourth" && newerDevice.changes.contains(DeviceChange::DeviceName) && newerDevice.changes.contains(DeviceChange::ChannelName) && newerDevice.sequences.first == 6 && newerDevice.sequences.last == 7, "later changes did not merge into the newest queued snapshot");
}

void testProjectionQueueBarriers() {
    ProjectionQueue queue(2);
    queue.pushDevice(queuedDevice("camera-1", "first"), DeviceChange::Status, { 0, 1 });
    bool completed = false;
    queue.pushBarrier([&completed](bool ok) {
        completed = ok;
    },
                      0);
    queue.pushDevice(queuedDevice("camera-1", "second"), DeviceChange::Catalog, { 0, 1 });
    require(queue.size() == 2, "state change after a barrier was not coalesced");
    auto state = queue.pop();
    require(std::get<DeviceProjection>(state).sequences.last == 2, "coalesced projection ahead of the barrier lost its newer sequence");
    auto barrierEvent = queue.pop();
    auto* barrier = std::get_if<ProjectionBarrier>(&barrierEvent);
    require(barrier != nullptr && barrier->after == 0 && barrier->through == 1, "barrier did not capture the sequences queued before it");
    barrier->complete(true);
    require(completed, "barrier completion was not retained");

    require(!queue.barriersFull(), "empty barrier set reported full");
    queue.pushBarrier([](bool) {
    },
                      2);
    queue.pushBarrier([](bool) {
    },
                      2);
    require(queue.barriersFull(), "barrier capacity was not enforced");
    (void)queue.pop();
    require(!queue.barriersFull(), "popped barrier still counted against capacity");
    queue.pushBarrier([](bool) {
    },
                      2);
    require(queue.barriersFull(), "barrier capacity was not restored");

    queue.recordFailure({ 3, 5 });
    require(queue.failedBetween(2, 3) && queue.failedBetween(4, 9) && !queue.failedBetween(5, 9) && !queue.failedBetween(0, 2), "projection failures did not fail exactly the overlapping barrier windows");
    queue.pruneFailures(9);
    require(queue.failedBetween(4, 9), "failure needed by a queued barrier was pruned");
    auto cleared = queue.clear();
    require(cleared.size() == 2 && queue.empty() && !queue.barriersFull(), "clear did not return every queued barrier");
    queue.recordFailure({ 3, 5 });
    queue.pruneFailures(5);
    require(!queue.failedBetween(0, 9), "failure no barrier can observe was retained");
}

void testInterleavedProjectionFailure() {
    ProjectionQueue queue(4);
    const service::gb28181::Owner owner{ 0, 1 };
    queue.pushDevice(queuedDevice("A", "first"), DeviceChange::Status, owner);
    queue.pushStream(queuedStream("B", true, 1), owner);
    bool confirmed = false;
    queue.pushBarrier([&](bool success) {
        confirmed = success;
    },
                      1);
    queue.pushDevice(queuedDevice("A", "latest"), DeviceChange::Catalog, owner);
    require(queue.size() == 3, "interleaved snapshots were not coalesced");
    queue.recordFailure(std::get<DeviceProjection>(queue.pop()).sequences);
    const auto stream = std::get<StreamProjection>(queue.pop());
    require(stream.stream.stream == "B", "coalescing reordered B behind its barrier");
    auto barrier = std::get<ProjectionBarrier>(queue.pop());
    barrier.complete(!queue.failedBetween(barrier.after, barrier.through));
    require(confirmed && queue.failedBetween(0, 1) && queue.failedBetween(2, 3), "A1/A3 failure affected B2 or missed a covered sequence");

    queue.pushStream(queuedStream("B", true, 2), owner);
    queue.pushDevice(queuedDevice("A", "next"), DeviceChange::Status, owner);
    queue.pushDevice(queuedDevice("C", "next"), DeviceChange::Status, owner);
    queue.pushStream(queuedStream("B", false, 0), owner);
    queue.recordFailure(std::get<StreamProjection>(queue.pop()).sequences);
    require(!queue.failedBetween(4, 6) && !queue.failedBetween(5, 5) && queue.failedBetween(3, 5) && queue.failedBetween(5, 7), "stream projection failed an unrelated window or skipped a partial overlap");
}

void testDirectory() {
    using namespace service::gb28181;
    using service::message::gb28181::Operation;
    using Clock = std::chrono::steady_clock;
    Directory directory(true);
    const Owner first{ 0, 1 }, second{ 0, 2 }, third{ 1, 2 };
    auto device = queuedDevice("camera", "camera");
    device.online = true;
    directory.registerDevice(device.id, first);
    Command command{ .owner = first, .request = { .operation = Operation::Catalog, .deviceId = device.id }, .deadline = Clock::time_point::max() };
    require(!directory.executable(command), "control was admitted before registration commit");
    const ProjectionEvent registered = DeviceProjection{ .device = device, .owner = first };
    require(directory.committed(registered), "current REGISTER was not confirmed");
    require(directory.executable(command), "current registration cannot receive control");
    command.deadline = Clock::time_point::min();
    require(!directory.executable(command), "expired control executed");
    command.deadline = Clock::time_point::max();
    ruvia::stop_source cancel;
    command.stop = cancel.token();
    cancel.request_stop();
    require(!directory.executable(command), "cancelled control executed");
    command.stop = {};

    require(directory.preview(first, device.id, "viewer", "stream"), "preview was not bound");
    require(directory.preview(first, device.id, "other", "stream"), "shared preview was rejected");
    directory.closeSession(first, "other");
    require(directory.sessionDevice("other").empty() && directory.sessionDevice("viewer") == device.id && directory.streamDevice("stream") == device.id, "one viewer closed the whole stream");
    command.request.operation = Operation::Recording;
    command.request.streamId = "stream";
    require(!directory.executable(command), "recording routed to an inactive stream");
    auto stream = queuedStream("stream", true, 1);
    require(directory.streamChange(0, stream) == first && directory.executable(command), "online stream not routed to its SIP registration");
    const ProjectionEvent streamUp = StreamProjection{ .stream = stream, .owner = first };

    directory.registerDevice(device.id, second);
    require(!directory.current(registered) && !directory.current(streamUp) && !directory.executable(command), "replacement let a stale registration project or control");
    directory.disconnect(device.id, first);
    require(!directory.committed(registered) && !directory.committed(streamUp), "delayed commits confirmed a displaced registration");
    require(directory.committed(DeviceProjection{ .device = device, .owner = second }), "replacement REGISTER was not confirmed");
    require(directory.sessionDevice("viewer").empty() && directory.streamDevice("stream").empty(), "stale viewer or stream remained authorized");
    stream.online = false;
    require(directory.streamChange(0, stream) == first, "original RTP stream cannot close");
    const ProjectionEvent streamDown = StreamProjection{ .stream = stream, .owner = first };
    directory.closeSession(first, "viewer");
    directory.closeStream(first, "stream");
    require(directory.committed(streamDown), "the original owner could not retire its stream");
    require(directory.preview(second, device.id, "viewer", "stream"), "new session was rejected");
    directory.closeSession(first, "viewer");
    directory.closeStream(first, "stream");
    require(!directory.committed(streamDown), "old generation was allowed to confirm a stream close on its replacement");
    require(directory.sessionDevice("viewer") == device.id && directory.streamDevice("stream") == device.id && !directory.current(streamDown), "old generation could close or project over replacement");

    directory.disconnect(device.id, second);
    directory.registerDevice(device.id, third);
    device.online = false;
    const ProjectionEvent lateOffline = DeviceProjection{ .device = device, .owner = second };
    require(!directory.committed(lateOffline) && !directory.current(lateOffline), "a late disconnect overwrote the new Worker");
    device.online = true;
    require(directory.committed(DeviceProjection{ .device = device, .owner = third }), "cross-Worker REGISTER was not confirmed");
    command.owner = third;
    command.request = { .operation = Operation::Catalog, .deviceId = device.id };
    require(directory.executable(command), "late cleanup removed the new Worker");
    command.owner = second;
    require(!directory.executable(command), "same generation number on another Worker was accepted");
}

} // namespace

int main() {
    try {
        namespace control = service::gb28181::control_protocol;
        const service::gb28181::sip::SipPreviewStartResult started{
            .sessionId = "session-1",
            .deviceId = "camera-1",
            .channelId = "channel-1",
            .streamId = "stream-1",
            .ssrc = "0100000001",
            .rtpPort = 30000,
            .playUrls = { .httpFlv = "f", .wsFlv = "w", .httpTs = "t", .hls = "h", .webRtc = "r", .rtsp = "s", .rtmp = "m" },
            .leaseTimeoutSeconds = 90
        };
        const auto startData = control::previewStart(started);
        require(startData.get<"playUrls">() && startData.get<"playUrls">()->get<"webrtc">()->view() == "r" && startData.get<"sessionId">()->view() == "session-1", "preview start lost a signed URL or viewer identity");
        const auto stopData = control::previewStop({ .sessionId = "session-1", .streamId = "stream-1", .byeSent = true });
        require(*stopData.get<"stopped">() && *stopData.get<"byeSent">() && !*stopData.get<"rtpServerClosed">(), "preview stop lost SDK outcome");
        testProjectionQueueCoalescing();
        testProjectionQueueBarriers();
        testInterleavedProjectionFailure();
        testDirectory();

        const auto device = queuedDevice("camera-1", "Reported camera");
        DeviceRegistry registry;
        registry.upsertRegistration(device.id, "127.0.0.1:5060");
        registry.updateCatalog(device.id, { Channel{ .id = "channel-1", .name = "Reported channel" } });
        registry.updateDeviceName(device.id, "Production camera");
        registry.updateChannelName(device.id, "channel-1", "Gate camera");
        registry.updateCatalog(
            device.id,
            { Channel{ .id = "channel-1", .name = "Changed reported channel" } }
        );
        const auto refreshed = registry.findDevice(device.id);
        require(refreshed.has_value(), "renamed GB28181 device disappeared");
        require(refreshed->displayName() == "Production camera", "device custom name was not preserved");
        require(refreshed->channels.size() == 1 && refreshed->channels[0].displayName() == "Gate camera", "catalog refresh replaced the channel custom name");
        require(registry.updateDeviceName(device.id, "Renamed camera"), "device rename failed");
        require(
            registry.updateChannelName(device.id, "channel-1", "Renamed channel"),
            "channel rename failed"
        );
        const auto renamed = registry.findDevice(device.id);
        require(renamed && renamed->displayName() == "Renamed camera" && renamed->channels[0].displayName() == "Renamed channel", "custom names were not updated in the runtime registry");
        registry.upsertRegistration(device.id, "127.0.0.1:5061");
        const auto replaced = registry.findDevice(device.id);
        require(replaced && replaced->customName.empty() && replaced->channels[0].customName.empty(), "replacement inherited edits from a displaced generation");

        std::vector<StreamStatus> projectedStreams;
        StreamRegistry streams([&projectedStreams](const StreamStatus& stream) {
            projectedStreams.push_back(stream);
        });
        streams.updateViewerCount("preview-stream", 1);
        streams.updateStreamChanged("rtp", "preview-stream", "rtsp", true, 0);
        require(projectedStreams.back().readerCount == 1, "pending preview viewer count was not applied on registration");
        streams.updateViewerCount("preview-stream", 2);
        streams.updateViewerCount("preview-stream", 1);
        require(projectedStreams[projectedStreams.size() - 2].readerCount == 2 && projectedStreams.back().readerCount == 1, "preview viewer count did not track concurrent viewers");
        streams.updateStreamChanged("rtp", "preview-stream", "rtsp", false, 99);
        require(!projectedStreams.back().online && projectedStreams.back().readerCount == 0, "stream deregistration retained an unsafe reader count");
        streams.updateStreamChanged("rtp", "preview-stream", "rtmp", true, 0);
        require(projectedStreams.back().readerCount == 1, "a schema going offline dropped the viewer count for another schema");
        require(streams.updateStreamChanged("rtp", "preview-stream", "rtsp", true, 0), "additional schema did not mark the stream online");
        require(streams.updateStreamChanged("rtp", "preview-stream", "rtsp", false, 0), "one schema retired a stream still online over RTMP");
        require(streams.updateStreamChanged("rtp", "preview-stream", "rtsp", false, 0), "duplicate offline callback retired another schema");
        require(!streams.updateStreamChanged("rtp", "preview-stream", "rtmp", false, 0), "last schema did not take the stream offline");
        streams.updateStreamChanged("rtp", "preview-stream", "rtmp", true, 0);
        streams.closeStream("preview-stream");
        require(!projectedStreams.back().online && projectedStreams.back().schema == "rtmp" && projectedStreams.back().readerCount == 0, "last viewer close left a schema online");
        std::cout << "GB28181 projector tests passed\n";
        return EXIT_SUCCESS;
    } catch (const std::exception& error) {
        std::cerr << "GB28181 projector test failed: " << error.what() << '\n';
        return EXIT_FAILURE;
    }
}
