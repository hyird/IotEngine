#pragma once

#include <span>
#include <string>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/common/messaging/redis_scope.h"
#include "service/common/telemetry/parsed.message.h"

namespace service::telemetry {
struct JournalEntry {
    const message::ParsedDeviceMessage* sample;
    bool deduplicate;
};

ruvia::task<void> initializeJournal(const ruvia::redis_executor& redis, const message::RedisChannelScope& scope);
void encodeJournalEntry(std::vector<std::string>& arguments, JournalEntry entry);
ruvia::task<void> publishJournal(const ruvia::redis_executor& redis, const message::RedisChannelScope& scope, std::span<const JournalEntry> entries);
} // namespace service::telemetry
