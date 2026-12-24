#include "service/features/gb28181/media/media.runtime.h"

#include <algorithm>

namespace service::gb28181::media {

void StreamRegistry::updateStreamChanged(const std::string& app, const std::string& stream, const std::string& schema, bool online, int readerCount) {
    const auto key = keyFor(app, stream, schema);
    if (!online) {
        // A schema going offline does not close the other viewer routes.
        StreamStatus offline;
        if (const auto existing = streams_.find(key); existing != streams_.end()) {
            offline = std::move(existing->second);
            streams_.erase(existing);
        } else {
            offline.app = app;
            offline.stream = stream;
            offline.schema = schema;
        }
        offline.online = false;
        offline.readerCount = 0;
        if (observer_) {
            observer_(offline);
        }
        return;
    }
    if (const auto viewer = viewerCounts_.find(stream);
        viewer != viewerCounts_.end()) {
        readerCount = viewer->second;
    }

    auto& status = streams_[key];
    status.app = app;
    status.stream = stream;
    status.schema = schema;
    status.online = online;
    status.readerCount = readerCount;
    if (observer_) {
        observer_(status);
    }
}

void StreamRegistry::updateViewerCount(const std::string& stream, int viewerCount) {
    viewerCount = std::max(0, viewerCount);
    if (viewerCount > 0) {
        viewerCounts_.insert_or_assign(stream, viewerCount);
    } else {
        viewerCounts_.erase(stream);
    }

    for (auto& [_, status] : streams_) {
        if (!status.online || status.stream != stream ||
            status.readerCount == viewerCount) {
            continue;
        }
        status.readerCount = viewerCount;
        if (observer_) {
            observer_(status);
        }
    }
}

void StreamRegistry::closeStream(const std::string& stream) {
    viewerCounts_.erase(stream);
    for (auto it = streams_.begin(); it != streams_.end();) {
        if (it->second.stream != stream) {
            ++it;
            continue;
        }
        auto offline = std::move(it->second);
        it = streams_.erase(it);
        offline.online = false;
        offline.readerCount = 0;
        if (observer_) {
            observer_(offline);
        }
    }
}

std::string StreamRegistry::keyFor(const std::string& app, const std::string& stream, const std::string& schema) {
    return app + "\n" + stream + "\n" + schema;
}

} // namespace service::gb28181::media
