#include "service/features/gb28181/directory.h"

#include <algorithm>
#include <variant>

#include "service/features/gb28181/sip/sip.transport.h"

namespace service::gb28181 {

media::MediaStatus Directory::mediaStatus() const {
    const std::lock_guard lock(mutex_);
    return media_;
}

void Directory::attach(std::size_t index, ruvia::worker_ref worker, std::shared_ptr<Controls> controls, std::weak_ptr<sip::SipServer> server, media::MediaStatus status) {
    const std::lock_guard lock(mutex_);
    collectors_.emplace(index, Endpoint{ std::move(worker), std::move(controls), std::move(server) });
    media_ = status;
}

void Directory::detach(std::size_t index) {
    const std::lock_guard lock(mutex_);
    collectors_.erase(index);
    if (collectors_.empty()) {
        media_ = {};
    }
    std::erase_if(devices_, [index](const auto& entry) {
        return entry.second.owner.collector == index;
    });
    std::erase_if(sessions_, [index](const auto& entry) {
        return entry.second.owner.collector == index;
    });
    std::erase_if(streams_, [index](const auto& entry) {
        return entry.second.binding.owner.collector == index;
    });
}

void Directory::registerDevice(const std::string& id, Owner owner) {
    ruvia::worker_ref worker;
    std::weak_ptr<sip::SipServer> server;
    std::uint64_t generation{};
    {
        const std::lock_guard lock(mutex_);
        const auto [pos, inserted] = devices_.try_emplace(id, Registration{ owner });
        if (inserted || pos->second.owner == owner) {
            return;
        }
        const auto previous = std::exchange(pos->second, Registration{ owner });
        if (!previous.online || previous.owner.collector == owner.collector) {
            return;
        }
        const auto& endpoint = collectors_.at(previous.owner.collector);
        worker = endpoint.worker;
        server = endpoint.server;
        generation = previous.owner.generation;
    }
    if (!worker.defer_completion([server, id, generation] {
            if (const auto sip = server.lock()) {
                sip->invalidateDevice(id, generation);
            }
        })) {
        LOG_WARN << "[GB28181] displaced registration lost its Worker, device=" << id;
    }
}

void Directory::disconnect(const std::string& id, Owner owner) {
    const std::lock_guard lock(mutex_);
    if (const auto it = devices_.find(id); it != devices_.end() && it->second.owner == owner) {
        it->second.online = false;
    }
}

bool Directory::owns(const std::string& id, Owner owner) const {
    const std::lock_guard lock(mutex_);
    const auto it = devices_.find(id);
    return it != devices_.end() && it->second.online && it->second.owner == owner;
}

bool Directory::current(const ProjectionEvent& event) const {
    const std::lock_guard lock(mutex_);
    if (const auto* rename = std::get_if<RenameProjection>(&event)) {
        const auto it = devices_.find(rename->deviceId);
        return it != devices_.end() && it->second.owner == rename->owner && it->second.online && it->second.ready;
    }
    if (const auto* device = std::get_if<DeviceProjection>(&event)) {
        const auto it = devices_.find(device->device.id);
        return it != devices_.end() && it->second.owner == device->owner;
    }
    const auto& projection = std::get<StreamProjection>(event);
    const auto it = streams_.find(projection.stream.stream);
    // A replaced device must still close its own unique RTP stream, but
    // cannot revive it or touch a stream now owned by another registration.
    return it != streams_.end() && it->second.binding.owner == projection.owner &&
        (!projection.stream.online || (it->second.open && live(it->second.binding)));
}

bool Directory::committed(const ProjectionEvent& event) {
    if (std::holds_alternative<RenameProjection>(event)) {
        return current(event);
    }
    const std::lock_guard lock(mutex_);
    if (const auto* device = std::get_if<DeviceProjection>(&event)) {
        const auto it = devices_.find(device->device.id);
        if (it == devices_.end() || it->second.owner != device->owner) {
            return false;
        }
        if (device->device.online) {
            it->second.ready = true;
        } else {
            devices_.erase(it);
        }
        return true;
    }
    const auto& projection = std::get<StreamProjection>(event);
    const auto& stream = projection.stream;
    const auto it = streams_.find(stream.stream);
    if (it == streams_.end() || it->second.binding.owner != projection.owner) {
        return false;
    }
    if (stream.online) {
        return it->second.open && live(it->second.binding);
    }
    auto& schemas = it->second.schemas;
    const auto schema = schemas.find(media::StreamStatus::identity(stream.app, stream.stream, stream.schema));
    if (schema != schemas.end() && !schema->second) {
        schemas.erase(schema);
    }
    if (!it->second.open && schemas.empty()) {
        streams_.erase(it);
    }
    return true;
}

bool Directory::live(const Binding& binding) const {
    const auto it = devices_.find(binding.device);
    return it != devices_.end() && it->second.owner == binding.owner && it->second.online && it->second.ready;
}

bool Directory::preview(Owner owner, const std::string& device, const std::string& session, const std::string& stream) {
    const std::lock_guard lock(mutex_);
    const Binding binding{ owner, device };
    if (!live(binding) || sessions_.contains(session)) {
        return false;
    }
    const auto [it, created] = streams_.try_emplace(stream, Stream{ .binding = binding });
    if (!created && (!it->second.open || it->second.binding.owner != owner || it->second.binding.device != device)) {
        return false;
    }
    sessions_.emplace(session, binding);
    return true;
}

void Directory::closeSession(Owner owner, const std::string& session) {
    const std::lock_guard lock(mutex_);
    const auto it = sessions_.find(session);
    if (it != sessions_.end() && it->second.owner == owner) {
        sessions_.erase(it);
    }
}

void Directory::closeStream(Owner owner, const std::string& stream) {
    const std::lock_guard lock(mutex_);
    const auto it = streams_.find(stream);
    if (it == streams_.end() || it->second.binding.owner != owner) {
        return;
    }
    if (it->second.schemas.empty()) {
        streams_.erase(it);
    } else {
        it->second.open = false;
    }
}

std::optional<Owner> Directory::streamChange(std::size_t index, const media::StreamStatus& stream) {
    const std::lock_guard lock(mutex_);
    const auto it = streams_.find(stream.stream);
    if (it == streams_.end() || it->second.binding.owner.collector != index || !it->second.open ||
        (stream.online && !live(it->second.binding))) {
        return std::nullopt;
    }
    it->second.schemas[media::StreamStatus::identity(stream.app, stream.stream, stream.schema)] = stream.online;
    return it->second.binding.owner;
}

std::string Directory::sessionDevice(const std::string& session) const {
    const std::lock_guard lock(mutex_);
    const auto it = sessions_.find(session);
    return it != sessions_.end() && live(it->second) ? it->second.device : std::string{};
}

std::string Directory::streamDevice(const std::string& stream) const {
    const std::lock_guard lock(mutex_);
    const auto it = streams_.find(stream);
    return it != streams_.end() && it->second.open && live(it->second.binding) ? it->second.binding.device : std::string{};
}

std::optional<Owner> Directory::lookup(const message::gb28181::ControlRequest& request) const {
    const auto it = devices_.find(request.deviceId);
    if (it == devices_.end() || !it->second.online || !it->second.ready) {
        return std::nullopt;
    }
    const auto owner = it->second.owner;
    if (!request.sessionId.empty()) {
        const auto session = sessions_.find(request.sessionId);
        if (session == sessions_.end() || session->second.owner != owner || session->second.device != request.deviceId) {
            return std::nullopt;
        }
    }
    if (!request.streamId.empty()) {
        const auto stream = streams_.find(request.streamId);
        if (stream == streams_.end() || stream->second.binding.owner != owner || stream->second.binding.device != request.deviceId ||
            !stream->second.open || std::ranges::none_of(stream->second.schemas, [](const auto& schema) {
                return schema.second;
            })) {
            return std::nullopt;
        }
    }
    return owner;
}

std::optional<Directory::Route> Directory::route(const message::gb28181::ControlRequest& request) const {
    const std::lock_guard lock(mutex_);
    const auto owner = lookup(request);
    if (!owner) {
        return std::nullopt;
    }
    return Route{ *owner, collectors_.at(owner->collector).controls };
}

bool Directory::executable(const Command& command) const {
    const std::lock_guard lock(mutex_);
    return !command.stop.stop_requested() && std::chrono::steady_clock::now() < command.deadline &&
        lookup(command.request) == command.owner;
}

} // namespace service::gb28181
