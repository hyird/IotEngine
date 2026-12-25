#include <algorithm>
#include <chrono>
#include <cstdint>
#include <iomanip>
#include <locale>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "service/common/types/uuid.h"
#include "service/features/gb28181/sip/sip.internal.h"
#include "service/features/gb28181/sip/sip.protocol.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/uuid_v7.h"

namespace service::gb28181::sip {

using namespace detail;

bool SipServer::queryCatalog(const std::string& deviceId, Control* control) {
    if (!running() || !ioLoop_.worker().is_current()) {
        return false;
    }
    LOG_DEBUG << "[GB28181][Catalog] Query requested, device=" << deviceId;

    const auto route = deviceRegistry_.findRouteSnapshot(deviceId);
    const auto unavailableReason = routeUnavailableReason(route);
    if (!unavailableReason.empty()) {
        LOG_WARN << "[GB28181][Catalog] Query skipped, device=" << deviceId
                 << ", reason=" << unavailableReason;
        return false;
    }

    const auto remote = registeredPeer(*route);
    if (!remote.has_value()) {
        LOG_WARN << "[GB28181][Catalog] Query skipped, device=" << deviceId
                 << ", reason=peer_unavailable"
                 << ", remote_address=" << route->remoteAddress;
        return false;
    }

    const auto sn = cseq_.fetch_add(1);
    std::ostringstream body;
    body << "<?xml version=\"1.0\" encoding=\"GB2312\"?>\r\n"
         << "<Query>\r\n"
         << "<CmdType>Catalog</CmdType>\r\n"
         << "<SN>" << sn << "</SN>\r\n"
         << "<DeviceID>" << escapeXmlText(deviceId) << "</DeviceID>\r\n"
         << "</Query>\r\n";

    const auto bodyText = body.str();
    const auto publicHost = sipConfig_.publicIp.empty() || sipConfig_.publicIp == "YOUR_PUBLIC_SERVER_IP" ? sipConfig_.host : sipConfig_.publicIp;
    const auto branch = "z9hG4bK-" + makeToken("branch");
    const auto tag = makeToken("tag");
    const auto callId = makeToken("catalog") + "@" + sipConfig_.domain;

    const SipRequestHead request{
        .method = "MESSAGE",
        .targetUser = deviceId,
        .targetHost = remote->address,
        .targetPort = remote->port,
        .transport = transportName(remote->transport),
        .platformId = sipConfig_.id,
        .platformHost = publicHost,
        .platformPort = sipConfig_.port,
        .domain = sipConfig_.domain,
        .branch = branch,
        .fromTag = tag,
        .callId = callId,
        .cseq = sn,
        .contentType = "Application/MANSCDP+xml",
    };

    if (!sendRequest(request.serialize(bodyText), *remote, deviceId, route->sessionGeneration, control)) {
        return false;
    }
    LOG_DEBUG << "[GB28181][Catalog] Query sent, device=" << deviceId
              << ", sn=" << sn
              << ", call_id=" << callId
              << ", branch=" << branch
              << ", remote=" << transportName(remote->transport) << " " << peerToString(*remote)
              << ", body_bytes=" << bodyText.size();
    return true;
}

bool SipServer::sendPtzControl(const std::string& deviceId, const std::string& channelId, const std::string& action, uint8_t speed, Control* control) {
    if (!running() || !ioLoop_.worker().is_current()) {
        return false;
    }
    LOG_DEBUG << "[GB28181][PTZ] Control requested, device=" << deviceId
              << ", channel=" << channelId
              << ", action=" << action
              << ", speed=" << static_cast<unsigned int>(speed);

    const auto route = deviceRegistry_.findRouteSnapshot(deviceId);
    const auto unavailableReason = routeUnavailableReason(route);
    if (!unavailableReason.empty()) {
        LOG_WARN << "[GB28181][PTZ] Control skipped, device=" << deviceId
                 << ", channel=" << channelId
                 << ", action=" << action
                 << ", reason=" << unavailableReason;
        return false;
    }

    const auto remote = registeredPeer(*route);
    if (!remote.has_value()) {
        LOG_WARN << "[GB28181][PTZ] Control skipped, device=" << deviceId
                 << ", channel=" << channelId
                 << ", action=" << action
                 << ", reason=peer_unavailable"
                 << ", remote_address=" << route->remoteAddress;
        return false;
    }

    const auto sn = cseq_.fetch_add(1);
    const auto command = ptzCommand(action, speed);
    std::ostringstream body;
    body << "<?xml version=\"1.0\" encoding=\"GB2312\"?>\r\n"
         << "<Control>\r\n"
         << "<CmdType>DeviceControl</CmdType>\r\n"
         << "<SN>" << sn << "</SN>\r\n"
         << "<DeviceID>" << escapeXmlText(channelId) << "</DeviceID>\r\n"
         << "<PTZCmd>" << command << "</PTZCmd>\r\n"
         << "<Info>\r\n"
         << "<ControlPriority>5</ControlPriority>\r\n"
         << "</Info>\r\n"
         << "</Control>\r\n";

    const auto bodyText = body.str();
    const auto publicHost = sipConfig_.publicIp.empty() || sipConfig_.publicIp == "YOUR_PUBLIC_SERVER_IP" ? sipConfig_.host : sipConfig_.publicIp;
    const auto branch = "z9hG4bK-" + makeToken("ptz");
    const auto tag = makeToken("tag");
    const auto callId = makeToken("ptz") + "@" + sipConfig_.domain;

    const SipRequestHead request{
        .method = "MESSAGE",
        .targetUser = channelId,
        .targetHost = remote->address,
        .targetPort = remote->port,
        .transport = transportName(remote->transport),
        .platformId = sipConfig_.id,
        .platformHost = publicHost,
        .platformPort = sipConfig_.port,
        .domain = sipConfig_.domain,
        .branch = branch,
        .fromTag = tag,
        .callId = callId,
        .cseq = sn,
        .contentType = "Application/MANSCDP+xml",
    };

    if (!sendRequest(request.serialize(bodyText), *remote, deviceId, route->sessionGeneration, control)) {
        return false;
    }
    LOG_DEBUG << "[GB28181][PTZ] Control sent, device=" << deviceId
              << ", channel=" << channelId
              << ", action=" << action
              << ", speed=" << static_cast<unsigned int>(speed)
              << ", command=" << command
              << ", sn=" << sn
              << ", call_id=" << callId
              << ", branch=" << branch
              << ", remote=" << transportName(remote->transport) << " " << peerToString(*remote)
              << ", body_bytes=" << bodyText.size();
    return true;
}

bool SipServer::sendPtzPreciseControl(
    const std::string& deviceId,
    const std::string& channelId,
    double pan,
    double tilt,
    double zoom,
    Control* control
) {
    if (!running() || !ioLoop_.worker().is_current()) {
        return false;
    }
    LOG_DEBUG << "[GB28181][PTZ] Precise control requested, device=" << deviceId
              << ", channel=" << channelId
              << ", pan=" << pan
              << ", tilt=" << tilt
              << ", zoom=" << zoom;

    const auto route = deviceRegistry_.findRouteSnapshot(deviceId);
    const auto unavailableReason = routeUnavailableReason(route);
    if (!unavailableReason.empty()) {
        LOG_WARN << "[GB28181][PTZ] Precise control skipped, device=" << deviceId
                 << ", channel=" << channelId
                 << ", reason=" << unavailableReason;
        return false;
    }

    const auto remote = registeredPeer(*route);
    if (!remote.has_value()) {
        LOG_WARN << "[GB28181][PTZ] Precise control skipped, device=" << deviceId
                 << ", channel=" << channelId
                 << ", reason=peer_unavailable"
                 << ", remote_address=" << route->remoteAddress;
        return false;
    }

    const auto sn = cseq_.fetch_add(1);
    std::ostringstream body;
    body.imbue(std::locale::classic());
    body << std::fixed << std::setprecision(2)
         << "<?xml version=\"1.0\" encoding=\"GB2312\"?>\r\n"
         << "<Control>\r\n"
         << "<CmdType>DeviceControl</CmdType>\r\n"
         << "<SN>" << sn << "</SN>\r\n"
         << "<DeviceID>" << escapeXmlText(channelId) << "</DeviceID>\r\n"
         << "<PTZPreciseCtrl>\r\n"
         << "<Pan>" << pan << "</Pan>\r\n"
         << "<Tilt>" << tilt << "</Tilt>\r\n"
         << "<Zoom>" << zoom << "</Zoom>\r\n"
         << "</PTZPreciseCtrl>\r\n"
         << "</Control>\r\n";

    const auto bodyText = body.str();
    const auto publicHost = sipConfig_.publicIp.empty() || sipConfig_.publicIp == "YOUR_PUBLIC_SERVER_IP" ? sipConfig_.host : sipConfig_.publicIp;
    const auto branch = "z9hG4bK-" + makeToken("ptz-precise");
    const auto tag = makeToken("tag");
    const auto callId = makeToken("ptz-precise") + "@" + sipConfig_.domain;

    const SipRequestHead request{
        .method = "MESSAGE",
        .targetUser = channelId,
        .targetHost = remote->address,
        .targetPort = remote->port,
        .transport = transportName(remote->transport),
        .platformId = sipConfig_.id,
        .platformHost = publicHost,
        .platformPort = sipConfig_.port,
        .domain = sipConfig_.domain,
        .branch = branch,
        .fromTag = tag,
        .callId = callId,
        .cseq = sn,
        .contentType = "Application/MANSCDP+xml",
    };

    if (!sendRequest(request.serialize(bodyText), *remote, deviceId, route->sessionGeneration, control)) {
        return false;
    }
    LOG_DEBUG << "[GB28181][PTZ] Precise control sent, device=" << deviceId
              << ", channel=" << channelId
              << ", pan=" << pan
              << ", tilt=" << tilt
              << ", zoom=" << zoom
              << ", sn=" << sn
              << ", call_id=" << callId
              << ", branch=" << branch
              << ", remote=" << transportName(remote->transport) << " " << peerToString(*remote)
              << ", body_bytes=" << bodyText.size();
    return true;
}

std::optional<SipPreviewStartResult>
SipServer::startPreview(const std::string& deviceId, const std::string& channelId, Control* control) {
    if (!running() || !ioLoop_.worker().is_current()) {
        return std::nullopt;
    }
    // Every SDK call made by this SIP actor is attributed to the Collector
    // that owns its listening socket.  The marker is thread-local and the
    // whole method runs on ioLoop_, so SDK callbacks can route back without
    // hashing or handing the session to another worker.
    media::ZlmSdk::OwnerScope sdkOwner(owner_);
    LOG_DEBUG << "[GB28181][Preview] Start requested, device=" << deviceId
              << ", channel=" << channelId;

    const auto route = deviceRegistry_.findRouteSnapshot(deviceId, channelId);
    const auto unavailableReason = routeUnavailableReason(route);
    if (!unavailableReason.empty()) {
        LOG_WARN << "[GB28181][Preview] Start skipped, device=" << deviceId
                 << ", channel=" << channelId
                 << ", reason=" << unavailableReason;
        return std::nullopt;
    }
    if (route->hasChannels && !route->channelExists) {
        LOG_WARN << "[GB28181][Preview] Start skipped, device=" << deviceId
                 << ", channel=" << channelId
                 << ", reason=channel_not_found";
        return std::nullopt;
    }

    const auto remote = registeredPeer(*route);
    if (!remote || !registered(deviceId, route->sessionGeneration) || !withinControlWindow(control, route->sessionGeneration)) {
        LOG_WARN << "[GB28181][Preview] Start skipped, device=" << deviceId
                 << ", channel=" << channelId
                 << ", reason=peer_unavailable"
                 << ", remote_address=" << route->remoteAddress;
        return std::nullopt;
    }

    std::vector<std::string> staleSessionIds;
    const auto now = std::chrono::steady_clock::now();
    for (auto& [_, session] : previewSessions_) {
        if (session.deviceId == deviceId && session.channelId == channelId) {
            if (session.generation != route->sessionGeneration || !samePeer(session.remote, *remote) ||
                (!session.mediaOnline && now >= session.inviteExpiresAt)) {
                staleSessionIds.push_back(session.sessionId);
                continue;
            }
            const auto viewerId = makeToken("viewer");
            ++session.viewerCount;
            previewViewers_[viewerId] = session.sessionId;
            if (zlmSdk_) {
                session.playUrls = zlmSdk_->buildPlayUrls(session.streamId);
            }
            scheduleDeadline(
                DeadlineKind::ViewerLease,
                viewerId,
                std::chrono::seconds(sipConfig_.viewerLeaseTimeoutSeconds)
            );
            LOG_DEBUG << "[GB28181][Preview] Stream reused, device=" << deviceId
                      << ", channel=" << channelId
                      << ", viewer_session=" << viewerId
                      << ", stream_session=" << session.sessionId
                      << ", stream_id=" << session.streamId
                      << ", viewers=" << session.viewerCount;
            SipPreviewStartResult result{
                viewerId,
                session.deviceId,
                session.channelId,
                session.streamId,
                session.ssrc,
                session.rtpPort,
                session.playUrls,
                static_cast<unsigned int>(sipConfig_.viewerLeaseTimeoutSeconds),
            };
            notifyViewerCountChanged(result.streamId, session.viewerCount);
            return result;
        }
    }

    for (const auto& staleSessionId : staleSessionIds) {
        const auto result = stopPreview(staleSessionId);
        if (result.has_value()) {
            LOG_DEBUG << "[GB28181][Preview] Closed stale session before restart, session=" << staleSessionId
                      << ", stream_id=" << result->streamId
                      << ", bye_sent=" << result->byeSent
                      << ", rtp_server_closed=" << result->rtpServerClosed;
        }
    }

    const auto cseq = cseq_.fetch_add(1);
    const auto publicHost = sipConfig_.publicIp.empty() || sipConfig_.publicIp == "YOUR_PUBLIC_SERVER_IP" ? sipConfig_.host : sipConfig_.publicIp;
    const auto mediaHost = mediaConfig_.rtpPublicIp.empty() || mediaConfig_.rtpPublicIp == "YOUR_PUBLIC_SERVER_IP" ? publicHost : mediaConfig_.rtpPublicIp;
    const auto sessionId = makeToken("preview");
    const auto branch = "z9hG4bK-" + makeToken("branch");
    const auto fromTag = makeToken("tag");
    const auto callId = sessionId + "@" + sipConfig_.domain;
    const auto nowMs = static_cast<unsigned long long>(std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count());
    const auto ssrcNumber = 1000000000ULL + ((nowMs + cseq) % 899999999ULL);
    const auto ssrc = std::to_string(ssrcNumber);
    LOG_DEBUG << "[GB28181][Preview] Opening ZLM RTP server, device=" << deviceId
              << ", channel=" << channelId
              << ", ssrc=" << ssrc;
    const auto rtpServer = zlmSdk_->openRtpServer(deviceId, channelId, ssrc, service::infra::nextUuidV7(uuidState_));
    if (!rtpServer.has_value()) {
        LOG_WARN << "[GB28181][Preview] Start failed, device=" << deviceId
                 << ", channel=" << channelId
                 << ", reason=zlm_open_rtp_failed"
                 << ", ssrc=" << ssrc;
        return std::nullopt;
    }
    LOG_DEBUG << "[GB28181][Preview] ZLM RTP server opened, stream_id=" << rtpServer->streamId
              << ", rtp_port=" << rtpServer->port
              << ", ssrc=" << ssrc;

    std::ostringstream body;
    body << "v=0\r\n"
         << "o=" << channelId << " 0 0 IN IP4 " << mediaHost << "\r\n"
         << "s=Play\r\n"
         << "c=IN IP4 " << mediaHost << "\r\n"
         << "t=0 0\r\n"
         << "m=video " << rtpServer->port << " TCP/RTP/AVP 96\r\n"
         << "a=recvonly\r\n"
         << "a=setup:passive\r\n"
         << "a=connection:new\r\n"
         << "a=rtpmap:96 PS/90000\r\n"
         << "y=" << ssrc << "\r\n";

    const auto bodyText = body.str();
    const auto subject = channelId + ":" + ssrc + "," + sipConfig_.id + ":0";
    const SipRequestHead invite{
        .method = "INVITE",
        .targetUser = channelId,
        .targetHost = remote->address,
        .targetPort = remote->port,
        .transport = transportName(remote->transport),
        .platformId = sipConfig_.id,
        .platformHost = publicHost,
        .platformPort = sipConfig_.port,
        .domain = sipConfig_.domain,
        .branch = branch,
        .fromTag = fromTag,
        .callId = callId,
        .cseq = cseq,
        .contact = true,
        .subject = subject,
        .contentType = "application/sdp",
    };

    PreviewSession session;
    session.sessionId = sessionId;
    session.deviceId = deviceId;
    session.channelId = channelId;
    session.streamId = rtpServer->streamId;
    session.generation = route->sessionGeneration;
    session.callId = callId;
    session.fromTag = fromTag;
    session.branch = branch;
    session.ssrc = ssrc;
    session.inviteCseq = cseq;
    session.rtpPort = rtpServer->port;
    session.playUrls = rtpServer->playUrls;
    session.remote = *remote;
    session.viewerCount = 1;
    session.inviteExpiresAt =
        ruvia::deadline_after(std::chrono::seconds(sipConfig_.inviteTimeoutSeconds));

    const auto viewerId = makeToken("viewer");

    if (!sendRequest(invite.serialize(bodyText), *remote, deviceId, session.generation, control)) {
        (void)zlmSdk_->closeRtpServer(session.streamId);
        return std::nullopt;
    }
    previewSessions_.emplace(sessionId, session);
    previewViewers_.emplace(viewerId, sessionId);
    scheduleDeadline(DeadlineKind::Invite, sessionId, std::chrono::seconds(sipConfig_.inviteTimeoutSeconds));
    scheduleDeadline(DeadlineKind::ViewerLease, viewerId, std::chrono::seconds(sipConfig_.viewerLeaseTimeoutSeconds));
    LOG_DEBUG << "[GB28181][Preview] Session stored, viewer_session=" << viewerId
              << ", stream_session=" << sessionId
              << ", stream_id=" << session.streamId
              << ", call_id=" << callId
              << ", cseq=" << cseq;

    notifyViewerCountChanged(session.streamId, session.viewerCount);
    LOG_DEBUG << "[GB28181][Preview] INVITE sent, device=" << deviceId
              << ", channel=" << channelId
              << ", viewer_session=" << viewerId
              << ", stream_session=" << sessionId
              << ", stream_id=" << rtpServer->streamId
              << ", rtp_port=" << rtpServer->port
              << ", ssrc=" << ssrc
              << ", call_id=" << callId
              << ", branch=" << branch
              << ", remote=" << transportName(remote->transport) << " " << peerToString(*remote)
              << ", sdp=\"" << compactForLog(bodyText, 700) << "\"";

    return SipPreviewStartResult{
        viewerId,
        session.deviceId,
        session.channelId,
        session.streamId,
        session.ssrc,
        session.rtpPort,
        session.playUrls,
        static_cast<unsigned int>(sipConfig_.viewerLeaseTimeoutSeconds),
    };
}

void SipServer::markStreamOnline(const std::string& streamId, bool online) {
    bool found = false;
    for (auto& [_, session] : previewSessions_) {
        if (session.streamId == streamId) {
            found = true;
            session.mediaOnline = online;
            LOG_DEBUG << "[GB28181][Media] Session media state changed, session=" << session.sessionId
                      << ", device=" << session.deviceId
                      << ", channel=" << session.channelId
                      << ", stream_id=" << streamId
                      << ", online=" << online
                      << ", viewers=" << session.viewerCount;
        }
    }
    if (!found) {
        LOG_DEBUG << "[GB28181][Media] Stream state ignored because session was not found, stream_id="
                  << streamId << ", online=" << online;
    }
}

std::optional<SipPreviewStopResult>
SipServer::stopPreview(const std::string& sessionId, Control* control) {
    if (!ioLoop_.worker().is_current()) {
        return std::nullopt;
    }
    media::ZlmSdk::OwnerScope sdkOwner(owner_);
    LOG_DEBUG << "[GB28181][Preview] Stop requested, session=" << sessionId;

    PreviewSession session;
    std::string streamSessionId = sessionId;
    std::vector<std::string> closedSessionIds;
    const auto viewerIter = previewViewers_.find(sessionId);
    const bool viewerRequest = viewerIter != previewViewers_.end();
    if (viewerRequest) {
        streamSessionId = viewerIter->second;
    }

    const auto iter = previewSessions_.find(streamSessionId);
    if (iter == previewSessions_.end()) {
        LOG_WARN << "[GB28181][Preview] Stop skipped, session=" << sessionId
                 << ", resolved_stream_session=" << streamSessionId
                 << ", reason=session_not_found";
        return std::nullopt;
    }

    if (control && (!registered(iter->second.deviceId, iter->second.generation) || !withinControlWindow(control, iter->second.generation))) {
        return std::nullopt;
    }
    if (viewerRequest) {
        closedSessionIds.push_back(sessionId);
        cancelDeadline(DeadlineKind::ViewerLease, sessionId);
        previewViewers_.erase(viewerIter);
    }
    if (viewerRequest && iter->second.viewerCount > 0) {
        --iter->second.viewerCount;
        if (iter->second.viewerCount > 0) {
            LOG_DEBUG << "[GB28181][Preview] Viewer released, viewer_session=" << sessionId
                      << ", stream_session=" << streamSessionId
                      << ", stream_id=" << iter->second.streamId
                      << ", viewers=" << iter->second.viewerCount;
            SipPreviewStopResult result{ sessionId, iter->second.streamId, false, false };
            const auto generation = iter->second.generation;
            notifyViewerCountChanged(result.streamId, iter->second.viewerCount);
            notifyPreviewClosed(result.sessionId, generation);
            return result;
        }
    }

    session = std::move(iter->second);
    for (auto viewer = previewViewers_.begin(); viewer != previewViewers_.end();) {
        if (viewer->second == streamSessionId) {
            cancelDeadline(DeadlineKind::ViewerLease, viewer->first);
            if (!viewerRequest || viewer->first != sessionId) {
                closedSessionIds.push_back(viewer->first);
            }
            viewer = previewViewers_.erase(viewer);
        } else {
            ++viewer;
        }
    }
    previewSessions_.erase(iter);
    cancelDeadline(DeadlineKind::Invite, streamSessionId);
    if (viewerRequest) {
        notifyViewerCountChanged(session.streamId, 0);
    }
    for (const auto& closedSessionId : closedSessionIds) {
        notifyPreviewClosed(closedSessionId, session.generation);
    }
    if (!viewerRequest && session.viewerCount > 0) {
        notifyViewerCountChanged(session.streamId, 0);
    }

    LOG_DEBUG << "[GB28181][Preview] Stream session removed, requested_session=" << sessionId
              << ", stream_session=" << streamSessionId
              << ", device=" << session.deviceId
              << ", channel=" << session.channelId
              << ", stream_id=" << session.streamId
              << ", established=" << session.established
              << ", media_online=" << session.mediaOnline
              << ", viewers=" << session.viewerCount;

    bool byeSent = false;
    bool admitted;
    if (session.established) {
        const auto cseq = cseq_.fetch_add(1);
        const auto publicHost = sipConfig_.publicIp.empty() || sipConfig_.publicIp == "YOUR_PUBLIC_SERVER_IP" ? sipConfig_.host : sipConfig_.publicIp;
        const auto branch = "z9hG4bK-" + makeToken("bye");

        const SipRequestHead bye{
            .method = "BYE",
            .targetUser = session.channelId,
            .targetHost = session.remote.address,
            .targetPort = session.remote.port,
            .transport = transportName(session.remote.transport),
            .platformId = sipConfig_.id,
            .platformHost = publicHost,
            .platformPort = sipConfig_.port,
            .domain = sipConfig_.domain,
            .branch = branch,
            .fromTag = session.fromTag,
            .toTag = session.toTag,
            .callId = session.callId,
            .cseq = cseq,
            .contact = true,
        };

        admitted = sendRequest(bye.serialize({}), session.remote, session.deviceId, session.generation, control);
        byeSent = admitted;
        LOG_DEBUG << "[GB28181][Preview] BYE admitted=" << admitted << ", session=" << streamSessionId
                  << ", stream_id=" << session.streamId
                  << ", call_id=" << session.callId
                  << ", cseq=" << cseq
                  << ", remote=" << transportName(session.remote.transport) << " " << peerToString(session.remote);
    } else {
        const auto publicHost =
            sipConfig_.publicIp.empty() ||
                sipConfig_.publicIp == "YOUR_PUBLIC_SERVER_IP"
            ? sipConfig_.host
            : sipConfig_.publicIp;
        const SipRequestHead cancel{
            .method = "CANCEL",
            .targetUser = session.channelId,
            .targetHost = session.remote.address,
            .targetPort = session.remote.port,
            .transport = transportName(session.remote.transport),
            .platformId = sipConfig_.id,
            .platformHost = publicHost,
            .platformPort = sipConfig_.port,
            .domain = sipConfig_.domain,
            .branch = session.branch,
            .fromTag = session.fromTag,
            .callId = session.callId,
            .cseq = session.inviteCseq,
        };
        admitted = sendRequest(cancel.serialize({}), session.remote, session.deviceId, session.generation, control);
        LOG_DEBUG << "[GB28181][Preview] CANCEL admitted=" << admitted << ", session="
                  << streamSessionId << ", stream_id=" << session.streamId
                  << ", call_id=" << session.callId;
    }

    const bool rtpServerClosed = zlmSdk_->closeRtpServer(session.streamId);
    notifyStreamClosed(session.streamId, session.generation);
    LOG_DEBUG << "[GB28181][Preview] RTP server close finished, session=" << streamSessionId
              << ", stream_id=" << session.streamId
              << ", closed=" << rtpServerClosed
              << ", bye_sent=" << byeSent;

    if (control && !admitted) {
        return std::nullopt;
    }
    return SipPreviewStopResult{
        sessionId,
        session.streamId,
        byeSent,
        rtpServerClosed,
    };
}

bool SipServer::renewPreview(const std::string& sessionId) {
    if (!running() || !ioLoop_.worker().is_current()) {
        return false;
    }
    const auto viewer = previewViewers_.find(sessionId);
    if (viewer == previewViewers_.end()) {
        LOG_DEBUG << "[GB28181][Preview] Viewer lease renewal skipped, viewer_session="
                  << sessionId << ", reason=viewer_not_found";
        return false;
    }
    const auto session = previewSessions_.find(viewer->second);
    if (session == previewSessions_.end()) {
        cancelDeadline(DeadlineKind::ViewerLease, sessionId);
        previewViewers_.erase(viewer);
        LOG_WARN << "[GB28181][Preview] Orphan viewer lease removed, viewer_session="
                 << sessionId;
        return false;
    }
    if (!registered(session->second.deviceId, session->second.generation)) {
        return false;
    }
    scheduleDeadline(DeadlineKind::ViewerLease, sessionId, std::chrono::seconds(sipConfig_.viewerLeaseTimeoutSeconds));
    LOG_DEBUG << "[GB28181][Preview] Viewer lease renewed, viewer_session="
              << sessionId << ", stream_session=" << session->second.sessionId
              << ", stream_id=" << session->second.streamId
              << ", timeout_seconds=" << sipConfig_.viewerLeaseTimeoutSeconds;
    return true;
}

std::optional<SipPreviewStopResult>
SipServer::stopPreviewByStream(const std::string& streamId) {
    LOG_DEBUG << "[GB28181][Preview] Stop by stream requested, stream_id=" << streamId;

    std::string sessionId;
    for (const auto& [candidateSessionId, session] : previewSessions_) {
        if (session.streamId == streamId) {
            sessionId = candidateSessionId;
            break;
        }
    }

    if (sessionId.empty()) {
        LOG_WARN << "[GB28181][Preview] Stop by stream skipped, stream_id=" << streamId
                 << ", reason=session_not_found";
        return std::nullopt;
    }
    return stopPreview(sessionId);
}

void SipServer::closeDeviceSessions(const std::string& deviceId) {
    std::vector<std::string> sessions;
    for (const auto& [id, session] : previewSessions_) {
        if (session.deviceId == deviceId) {
            sessions.push_back(id);
        }
    }
    for (const auto& id : sessions) {
        (void)stopPreview(id);
    }
}

void SipServer::invalidateDeviceInLoop(const std::string& deviceId, std::string reason, bool closeTransport) {
    if (!ioLoop_.worker().is_current()) {
        LOG_WARN << "[GB28181][SIP] Device invalidation ignored outside owning loop, device="
                 << deviceId;
        return;
    }

    const auto device = deviceRegistry_.findRouteSnapshot(deviceId);
    cancelDeadline(DeadlineKind::Registration, deviceId);
    cancelDeadline(DeadlineKind::Catalog, deviceId);
    deviceRegistry_.markOffline(deviceId);
    closeDeviceSessions(deviceId);
    bool closed = false;
    if (device && device->registration.tcpConnectionId) {
        const auto found = tcpConnections_.find(device->remoteAddress);
        if (found != tcpConnections_.end() && found->second->id == *device->registration.tcpConnectionId) {
            const auto connection = found->second;
            connection->registrations.erase(deviceId);
            if (closeTransport && connection->registrations.empty()) {
                removeTcpConnection(connection);
                closed = true;
            }
        }
    }

    LOG_INFO << "[GB28181][SIP] Device session invalidated, device=" << deviceId
             << ", reason=" << (reason.empty() ? "unspecified" : reason)
             << ", transport_closed=" << closed;
}

} // namespace service::gb28181::sip
