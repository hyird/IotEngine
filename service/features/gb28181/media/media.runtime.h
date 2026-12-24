#pragma once

#include <functional>
#include <string>
#include <unordered_map>
#include <utility>

#include "service/features/gb28181/media/media.types.h"

namespace service::gb28181::media {

class StreamRegistry {
  public:
    using Observer = std::function<void(const StreamStatus&)>;

    explicit StreamRegistry(Observer observer = {})
        : observer_(std::move(observer)) {}

    // Projects the individual schema and returns the whole stream's liveness.
    bool updateStreamChanged(const std::string& app, const std::string& stream, const std::string& schema, bool online, int readerCount);
    void updateViewerCount(const std::string& stream, int viewerCount);
    void closeStream(const std::string& stream);

  private:
    struct Stream {
        int viewers{};
        std::unordered_map<std::string, StreamStatus> schemas;
    };

    std::unordered_map<std::string, Stream> streams_;
    Observer observer_;
};

} // namespace service::gb28181::media
