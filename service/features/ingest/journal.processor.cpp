#include "service/features/ingest/journal.processor.h"

#include <algorithm>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "service/common/telemetry/telemetry.message.h"
#include "service/features/ingest/telemetry.protocol.h"
#include "service/infra/redis/commands.h"
#include "service/infra/redis/partition_log.h"

namespace service::telemetry {
namespace {
// A fixed namespace, independent of worker count and the current physical width.
std::uint32_t slotFor(std::string_view device) noexcept {
    std::uint32_t hash = 2166136261U;
    for (auto character : device) {
        if (character >= 'A' && character <= 'F') {
            character = static_cast<char>(character + ('a' - 'A'));
        }
        hash = (hash ^ static_cast<std::uint8_t>(character)) * 16777619U;
    }
    return hash >> 20U;
}
} // namespace

ruvia::task<void> initializeJournal(const ruvia::redis_executor& redis, const message::RedisChannelScope& scope) {
    using namespace message::telemetry;
    const auto prefix = scope.name({ kJournal, ":" });
    const std::string_view keys[]{ kJournal };
    const std::string_view args[]{ "init", kJournalGroup, prefix };
    const auto result = co_await redis.eval_script(infra::redis::partitionScript(), keys, args);
    if (!result.is_integer()) {
        infra::redis::throwReplyError("initialize telemetry journal", result);
    }
}

ruvia::task<void> publishJournal(const ruvia::redis_executor& redis, const message::RedisChannelScope& scope, std::span<const JournalEntry> entries) {
    const auto prefix = scope.name({ message::telemetry::kJournal, ":" });
    const std::string_view keys[]{ message::telemetry::kJournal, prefix };
    while (!entries.empty()) {
        const auto batch = entries.first(std::min<std::size_t>(256, entries.size()));
        std::vector<std::string> storage;
        storage.reserve(2 * batch.size());
        std::vector<std::string_view> args;
        args.reserve(1 + 4 * batch.size());
        args.emplace_back("append");
        for (const auto& entry : batch) {
            const auto& input = *entry.sample;
            if (input.acquisitionId.empty()) {
                throw std::invalid_argument("telemetry acquisition ID is required");
            }
            args.emplace_back(storage.emplace_back(std::to_string(slotFor(input.deviceId))));
            // SL651 report IDs also survive a fresh TCP session.
            args.emplace_back(entry.deduplicate || input.protocol == "SL651" ? std::string_view(input.acquisitionId) : std::string_view{});
            args.emplace_back(!input.rawPacketIds.empty() && input.protocol != "MQTT" ? "raw" : "normal");
            if (contract::plainReadings(input)) {
                args.emplace_back(storage.emplace_back(infra::redis::packFields(message::parsedFields(input))));
            } else {
                // 协议确认和调试仍需原报文。
                auto normalized = input;
                normalized.observedAtMs = message::effectiveObservedAt(input.observedAtMs, input.occurredAtMs);
                contract::normalize(normalized);
                args.emplace_back(storage.emplace_back(infra::redis::packFields(message::parsedFields(normalized))));
            }
        }
        const auto result = co_await redis.eval_script(infra::redis::partitionScript(), keys, args);
        if (!result.is_integer() || result.integer() != 1) {
            infra::redis::throwReplyError("append telemetry journal", result);
        }
        entries = entries.subspan(batch.size());
    }
}
} // namespace service::telemetry
