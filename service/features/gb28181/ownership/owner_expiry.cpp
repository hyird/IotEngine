#include "service/features/gb28181/ownership/owner_expiry.h"

#include <algorithm>
#include <cstdint>
#include <exception>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/db_installer.h>
#include <ruvia/db_repository.h>
#include <ruvia/redis_executor.h>

#include "service/common/worker/identity.h"
#include "service/features/gb28181/gb28181.entity.h"
#include "service/features/gb28181/gb28181.protocol.h"
#include "service/features/gb28181/ownership/owner_lease.h"
#include "service/features/gb28181/projection/device_projection.h"
#include "service/infra/logging/log.h"

namespace service::gb28181 {

ruvia::task<std::optional<std::chrono::milliseconds>>
OwnerExpiry::reconcileDue(ruvia::web_worker_context& context) {
    const auto claim = co_await OwnerLeaseStore::claimDue(ruvia::redis(context));
    for (const auto& owner : claim.owners) {
        const auto member = control_protocol::stream::parseOwnerDeadlineMember(owner.member);
        try {
            if (member && member->kind == control_protocol::stream::kDeviceDeadlineKind) {
                co_await DeviceProjector::releaseUnownedDevice(context, member->aggregateId);
            } else if (member) {
                if (const auto stream = projection_protocol::streamFromIdentity(member->aggregateId)) {
                    co_await DeviceProjector::releaseUnownedStream(context, *stream);
                }
            }
            co_await OwnerLeaseStore::complete(ruvia::redis(context), owner);
        } catch (const std::exception& error) {
            // The claim keeps the member until its processing deadline, so
            // the next claimer retries this aggregate.
            LOG_WARN << "[GB28181][OwnerExpiry] owner expiry failed, member="
                     << owner.member << ": " << error.what();
        }
    }
    if (!claim.next) {
        co_return std::nullopt;
    }
    co_return std::chrono::milliseconds(std::max<std::int64_t>(0, *claim.next - claim.now));
}

ruvia::task<void> OwnerExpiry::seed(ruvia::web_worker_context& context) {
    ruvia::redis_set_options options;
    options.condition_ = ruvia::redis_set_condition::if_absent;
    options.expiration_ = ruvia::redis_set_expiration::expires_after(std::chrono::hours(24));
    const auto seed = co_await ruvia::redis(context).set(
        control_protocol::stream::ownerDeadlineSeed(context.worker_state<std::optional<common::WorkerIdentity>>().value().instanceId),
        "1",
        std::move(options)
    );
    if (!seed.applied()) {
        co_return;
    }
    std::vector<std::string> arguments{ "ZADD", std::string(control_protocol::stream::kOwnerDeadlines), "NX" };

    using Device = persistence::Gb28181DeviceEntity;
    auto deviceQueryBuilder = ruvia::db(context).repository<Device>().query_builder();
    deviceQueryBuilder.select({ Device::column<"id">().select() }).where((ruvia::db_expr::column(Device::column_name<"online">()) == ruvia::db_expr::value(true)));
    for (const auto& id : co_await deviceQueryBuilder.get_scalars<std::string>()) {
        if (!id.empty()) {
            arguments.emplace_back("0");
            arguments.push_back(control_protocol::stream::ownerDeadlineMember(control_protocol::stream::kDeviceDeadlineKind, id));
        }
    }

    using Stream = persistence::Gb28181StreamEntity;
    auto streamQueryBuilder = ruvia::db(context).repository<Stream>().query_builder();
    streamQueryBuilder.select({ Stream::column<"app">().select(), Stream::column<"stream">().select(), Stream::column<"schema">().select() }).where((ruvia::db_expr::column(Stream::column_name<"online">()) == ruvia::db_expr::value(true)));
    for (const auto& row : co_await streamQueryBuilder.get_many()) {
        const auto& app = row.get<"app">();
        const auto& stream = row.get<"stream">();
        const auto& schema = row.get<"schema">();
        if (!app.empty() && !stream.empty() && !schema.empty()) {
            arguments.emplace_back("0");
            arguments.push_back(control_protocol::stream::ownerDeadlineMember(control_protocol::stream::kStreamDeadlineKind, media::StreamStatus::identity(app, stream, schema)));
        }
    }
    if (arguments.size() == 3) {
        co_return;
    }
    (void)co_await ruvia::redis(context).command<std::int64_t>(std::vector<std::string_view>(arguments.begin(), arguments.end()));
}

} // namespace service::gb28181
