#include "service/features/gb28181/media/media.runtime.h"

#include <algorithm>

namespace service::gb28181::media {

bool StreamRegistry::updateStreamChanged(const std::string& app, const std::string& stream, const std::string& schema, bool online, int readerCount) {
    const auto key = app + '\n' + schema;
    if (!online) {
        bool stillOnline = false;
        if (const auto it = streams_.find(stream); it != streams_.end()) {
            it->second.schemas.erase(key);
            stillOnline = !it->second.schemas.empty();
            if (!stillOnline && !it->second.viewers) {
                streams_.erase(it);
            }
        }
        if (observer_) {
            observer_(StreamStatus{ app, stream, schema, false, 0 });
        }
        return stillOnline;
    }
    auto& group = streams_[stream];
    auto& status = group.schemas[key];
    status.app = app;
    status.stream = stream;
    status.schema = schema;
    status.online = true;
    status.readerCount = group.viewers ? group.viewers : readerCount;
    if (observer_) {
        observer_(status);
    }
    return true;
}

void StreamRegistry::updateViewerCount(const std::string& stream, int viewerCount) {
    viewerCount = std::max(0, viewerCount);
    if (!viewerCount) {
        const auto it = streams_.find(stream);
        if (it == streams_.end()) {
            return;
        }
        if (it->second.schemas.empty()) {
            streams_.erase(it);
            return;
        }
    }
    auto& group = streams_[stream];
    group.viewers = viewerCount;
    for (auto& [_, status] : group.schemas) {
        if (status.readerCount == viewerCount) {
            continue;
        }
        status.readerCount = viewerCount;
        if (observer_) {
            observer_(status);
        }
    }
}

void StreamRegistry::closeStream(const std::string& stream) {
    auto group = streams_.extract(stream);
    if (group.empty() || !observer_) {
        return;
    }
    for (auto& [_, status] : group.mapped().schemas) {
        status.online = false;
        status.readerCount = 0;
        observer_(status);
    }
}

} // namespace service::gb28181::media
