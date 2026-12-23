#include "service/features/ingest/journal.processor.h"

#include <algorithm>
#include <cstdint>
#include <string_view>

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
    const std::string_view keys[]{ kJournal, "iot:v3:telemetry", "iot:v3:telemetry:history", "iot:v3:telemetry:latest", "iot:v3:telemetry:alerts", "iot:v3:telemetry:delivery", "iot:v3:telemetry:sync" };
    const std::string_view args[]{ "init", kJournalGroups, prefix };
    const auto result = co_await redis.eval_script(infra::redis::partitionScript(), keys, args);
    if (!result.is_integer()) {
        infra::redis::throwReplyError("initialize telemetry journal", result);
    }
}

void encodeJournalEntry(std::vector<std::string>& arguments, JournalEntry entry) {
    const auto& input = *entry.sample;
    // Keep the protocol packet unchanged for the caller's debug and ACK paths.
    auto normalized = input;
    normalized.observedAtMs = message::effectiveObservedAt(input.observedAtMs, input.occurredAtMs);
    contract::normalize(normalized);
    const auto fields = message::parsedFields(normalized);
    arguments.push_back(std::to_string(slotFor(input.deviceId)));
    arguments.push_back(entry.deduplicate ? message::telemetry::derivedReceiptKey(normalized.messageId) : std::string{});
    arguments.emplace_back(!input.rawPacketIds.empty() && input.protocol != "MQTT" ? "raw" : "normal");
    arguments.push_back(infra::redis::packFields(fields));
}

ruvia::task<void> publishJournal(const ruvia::redis_executor& redis, const message::RedisChannelScope& scope, std::span<const JournalEntry> entries) {
    const auto prefix = scope.name({ message::telemetry::kJournal, ":" });
    const std::string_view keys[]{ message::telemetry::kJournal, prefix };
    while (!entries.empty()) {
        const auto batch = entries.first(std::min<std::size_t>(256, entries.size()));
        std::vector<std::string> storage{ "append", "", "" };
        storage.reserve(3 + 4 * batch.size());
        for (auto entry : batch) {
            // Deterministic SL651 report IDs also survive a fresh TCP session.
            entry.deduplicate |= entry.sample->protocol == "SL651";
            encodeJournalEntry(storage, entry);
        }
        const std::vector<std::string_view> args(storage.begin(), storage.end());
        const auto result = co_await redis.eval_script(infra::redis::partitionScript(), keys, args);
        if (!result.is_integer() || result.integer() != 1) {
            infra::redis::throwReplyError("append telemetry journal", result);
        }
        entries = entries.subspan(batch.size());
    }
}
} // namespace service::telemetry
