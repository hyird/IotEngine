#include <chrono>
#include <cstdlib>
#include <iostream>
#include <optional>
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
#include "service/features/gb28181/projection/device_projection.h"
#include "service/features/gb28181/projection/projection_queue.h"

namespace {

using service::gb28181::DeviceProjection;
using service::gb28181::Owner;
using service::gb28181::ProjectionQueue;
using service::gb28181::RenameProjection;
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
    ProjectionQueue queue(8, 2);
    const Owner first{ 0, 11 }, next{ 0, 12 };
    queue.pushDevice(queuedDevice("camera-1", "first"), DeviceChange::Status, first);
    queue.pushDevice(queuedDevice("camera-1", "second"), DeviceChange::Catalog, first);
    queue.pushDevice(queuedDevice("camera-1", "other owner"), DeviceChange::Status, next);
    queue.pushStream(queuedStream("stream-1", true, 1), first);
    queue.pushStream(queuedStream("stream-1", false, 0), first);
    require(queue.size() == 3 && queue.sequence() == 5, "projection queue did not coalesce per aggregate and generation");

    auto state = queue.takeReady();
    auto replacement = queue.takeReady();
    require(state && replacement && !queue.takeReady(), "a stream passed its own device or a new generation got stuck");
    const auto& device = std::get<DeviceProjection>(state->event);
    require(device.device.name == "second" && device.catalog && device.owner == first, "coalesced status lost its catalog");
    require(std::get<DeviceProjection>(replacement->event).owner == next, "another registration was merged");
    queue.finish(*replacement, true);
    require(!queue.takeReady() && queue.busy(first.generation), "concurrent writes started for the same registration");
    queue.finish(*state, true);
    auto stream = queue.takeReady();
    require(stream && std::get<StreamProjection>(stream->event).stream.readerCount == 0 && !std::get<StreamProjection>(stream->event).stream.online, "coalesced stream lost its final close");
    queue.finish(*stream, true);
    require(queue.empty(), "finished projections retained capacity");
}

void testProjectionQueueBarriers() {
    ProjectionQueue queue(2, 1);
    const Owner owner{ 0, 1 };
    std::optional<bool> both, viewers, rejected;
    queue.pushDevice(queuedDevice("camera-1", "first"), DeviceChange::Status, owner);
    queue.pushStream(queuedStream("stream-1", true, 1), owner);
    queue.pushBarrier([&](bool ok) {
        both = ok;
    },
                      0);
    auto device = queue.takeReady();
    require(device && !queue.barriersFull(), "first receipt consumed excess capacity");
    const auto before = queue.sequence();
    queue.pushStream(queuedStream("stream-1", true, 2), owner);
    queue.pushBarrier([&](bool ok) {
        viewers = ok;
    },
                      before);
    require(queue.barriersFull(), "in-flight receipts did not count against capacity");
    queue.pushBarrier([&](bool ok) {
        rejected = ok;
    },
                      before);
    require(rejected == false, "excess receipt was not rejected");
    queue.finish(*device, false);
    require(!both && !viewers, "multi-write receipt settled before all of its projections");
    auto stream = queue.takeReady();
    require(stream && std::get<StreamProjection>(stream->event).stream.readerCount == 2, "pending viewer count was not replaced");
    queue.finish(*stream, true);
    require(both == false && viewers == true && !queue.barriersFull(), "one failed projection poisoned an unrelated receipt");

    const auto mark = queue.sequence();
    queue.pushDevice(queuedDevice("camera-1", "next"), DeviceChange::Catalog, owner);
    queue.pushBarrier([&](bool ok) {
        viewers = ok;
    },
                      mark);
    queue.clear();
    require(viewers == false && queue.empty(), "shutdown did not fail the outstanding receipt");

    ProjectionQueue limited(1, 1);
    limited.pushDevice(queuedDevice("camera-1", "pending"), DeviceChange::Status, owner);
    auto active = limited.takeReady();
    require(active && limited.pushStream(queuedStream("stream-1", true, 1), owner), "no space left for the next stream");
    require(!limited.pushStream(queuedStream("stream-2", true, 1), owner), "in-flight projections were not counted toward capacity");
    viewers.reset();
    limited.pushBarrier([&](bool ok) {
        viewers = ok;
    },
                        1);
    limited.finish(*active, true);
    auto accepted = limited.takeReady();
    require(accepted.has_value(), "overload lost an admitted write");
    limited.finish(*accepted, true);
    require(viewers == false && limited.empty(), "a partial multi-stream write was acknowledged");
}

void testInterleavedProjectionFailure() {
    ProjectionQueue queue(8, 2);
    const Owner a{ 0, 1 }, b{ 0, 2 }, c{ 0, 3 };
    std::optional<bool> first, independent, latest, rename, afterRename;
    queue.pushDevice(queuedDevice("A", "first"), DeviceChange::Status, a);
    queue.pushBarrier([&](bool ok) {
        first = ok;
    },
                      0);
    queue.pushStream(queuedStream("B", true, 1), b);
    queue.pushBarrier([&](bool ok) {
        independent = ok;
    },
                      1);
    queue.pushDevice(queuedDevice("A", "latest"), DeviceChange::Catalog, a);
    queue.pushBarrier([&](bool ok) {
        latest = ok;
    },
                      2);
    queue.pushRename({ "A", "entrance", "Gate", a, std::chrono::steady_clock::time_point::max(), {} });
    queue.pushBarrier([&](bool ok) {
        rename = ok;
    },
                      3);
    queue.pushDevice(queuedDevice("A", "after edit"), DeviceChange::Status, a);
    queue.pushBarrier([&](bool ok) {
        afterRename = ok;
    },
                      4);
    queue.pushDevice(queuedDevice("C", "third"), DeviceChange::Status, c);
    auto one = queue.takeReady();
    auto two = queue.takeReady();
    require(one && two && !queue.takeReady(), "in-flight limit not enforced");
    auto& blocked = one->generation() == a.generation ? *one : *two;
    auto& other = one->generation() == b.generation ? *one : *two;
    require(std::get<DeviceProjection>(blocked.event).device.name == "latest" && other.generation() == b.generation, "unrelated write cannot progress alongside a blocked device");
    queue.finish(other, true);
    auto third = queue.takeReady();
    require(third && third->generation() == c.generation && independent == true && !first && !latest, "idle slot waited for another device's receipt");
    queue.finish(*third, true);
    require(!queue.takeReady(), "same-device edit passed its catalog");
    queue.finish(blocked, false);
    require(first == false && latest == false && independent == true && !rename && !afterRename, "A1/A3 failure missed one receipt or affected B2");
    auto edit = queue.takeReady();
    require(edit && std::get<RenameProjection>(edit->event).channelId == "entrance" && !queue.takeReady(), "later status crossed a channel rename");
    queue.finish(*edit, false);
    auto last = queue.takeReady();
    require(last && rename == false && !afterRename, "failed edit confirmed by an unrelated device write");
    queue.finish(*last, true);
    require(afterRename == true && queue.empty(), "a prior failed edit poisoned the next status");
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
    std::vector<std::string> changed;
    service::common::ChangePort changes;
    changes.publish = [&](std::string_view topic, std::string_view id) {
        require(topic == service::message::live::topic::kGb28181, "GB change leaked to an unrelated topic");
        changed.emplace_back(id);
    };
    const ProjectionEvent registered = DeviceProjection{ .device = device, .owner = first };
    require(DeviceProjector::committed(directory, registered, true, changes), "current REGISTER was not confirmed");
    require(changed == std::vector<std::string>{ device.id }, "REGISTER did not update its device view");
    changed.clear();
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
    require(DeviceProjector::committed(directory, streamUp, true, changes), "online stream commit was not accepted");
    stream.readerCount = 2;
    require(DeviceProjector::committed(directory, StreamProjection{ stream, first }, true, changes), "viewer change was not accepted");
    const ProjectionEvent edit = RenameProjection{ device.id, "channel", "Gate", first, Clock::time_point::max(), {} };
    require(DeviceProjector::committed(directory, edit, false, changes), "idempotent edit was not accepted");
    require(changed.empty(), "media or an unchanged alias invalidated the device list");

    directory.registerDevice(device.id, second);
    require(!directory.current(registered) && !directory.current(streamUp) && !directory.executable(command), "replacement let a stale registration project or control");
    directory.disconnect(device.id, first);
    require(!directory.committed(registered) && !directory.committed(streamUp), "delayed commits confirmed a displaced registration");
    require(!DeviceProjector::committed(directory, edit, true, changes), "delayed rename confirmed a displaced registration");
    require(changed == std::vector<std::string>{ device.id }, "late committed rename did not invalidate its device");
    changed.clear();
    require(directory.committed(DeviceProjection{ .device = device, .owner = second }), "replacement REGISTER was not confirmed");
    require(directory.sessionDevice("viewer").empty() && directory.streamDevice("stream").empty(), "stale viewer or stream remained authorized");
    stream.online = false;
    require(directory.streamChange(0, stream) == first, "original RTP stream cannot close");
    const ProjectionEvent streamDown = StreamProjection{ .stream = stream, .owner = first };
    directory.closeSession(first, "viewer");
    directory.closeStream(first, "stream");
    require(DeviceProjector::committed(directory, streamDown, true, changes), "the original owner could not retire its stream");
    require(changed.empty(), "closing a media stream invalidated the device list");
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
        const auto first = registry.findRouteSnapshot(device.id, "channel-1");
        registry.upsertRegistration(device.id, "127.0.0.1:5060");
        const auto renewed = registry.findRouteSnapshot(device.id, "channel-1");
        require(first && renewed && first->sessionGeneration == renewed->sessionGeneration && renewed->channelExists, "renewal discarded the current catalog");
        registry.markOffline(device.id);
        registry.upsertRegistration(device.id, "127.0.0.1:5060");
        const auto returned = registry.findRouteSnapshot(device.id, "channel-1");
        require(returned && returned->sessionGeneration != first->sessionGeneration && !returned->channelExists && !returned->hasChannels, "a returning registration inherited the displaced catalog");
        registry.updateCatalog(device.id, { Channel{ .id = "channel-2" } });
        registry.upsertRegistration(device.id, "127.0.0.1:5061");
        require(!registry.findRouteSnapshot(device.id, "channel-2")->channelExists, "transport change retained an old channel");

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
