#include "service/middleware/live/live.collection.h"

#include "service/middleware/live/live.channel.h"
#include "service/utils/json.h"

namespace service::middleware {

std::string dataJson(std::string_view value) {
    constexpr std::string_view prefix = R"({"code":0,"message":"ok","data":)";
    std::string result;
    result.reserve(prefix.size() + value.size() + 1);
    result.append(prefix).append(value).push_back('}');
    return result;
}

std::string deltaJson(std::string_view upsertArray, std::string_view removeArray) {
    constexpr std::string_view prefix = R"({"code":0,"message":"ok","delta":{"upsert":)";
    constexpr std::string_view separator = R"(,"remove":)";
    std::string result;
    result.reserve(prefix.size() + upsertArray.size() + separator.size() + removeArray.size() + 2);
    result.append(prefix).append(upsertArray).append(separator).append(removeArray).append("}}");
    return result;
}

std::string idArrayJson(const std::vector<std::string>& ids) {
    std::string result = "[";
    for (const auto& id : ids) {
        if (result.size() > 1) {
            result.push_back(',');
        }
        result.push_back('"');
        service::utils::appendJsonEscaped(result, id);
        result.push_back('"');
    }
    result.push_back(']');
    return result;
}

LiveCollection::LiveCollection(bool paginated) : paginated_(paginated) {}

void LiveCollection::assign(const std::vector<Row>& rows) {
    visible_.clear();
    for (const auto& row : rows) {
        visible_.insert_or_assign(row.id, row.json);
    }
}

bool LiveCollection::contains(std::string_view id) const {
    return visible_.contains(id);
}

LiveCollection::Answer LiveCollection::answer(const std::set<std::string, std::less<>>& requested, const std::vector<Row>& rows) {
    // Decide whether a full snapshot is needed before changing membership.
    std::set<std::string_view> present;
    for (const auto& row : rows) {
        if (!contains(row.id)) {
            return { Outcome::Snapshot, {} };
        }
        present.insert(row.id);
    }
    std::vector<std::string> removed;
    for (const auto& id : requested) {
        if (!present.contains(id) && contains(id)) {
            if (paginated_) {
                return { Outcome::Snapshot, {} };
            }
            removed.push_back(id);
        }
    }
    std::string upsert = "[";
    for (const auto& row : rows) {
        auto& current = visible_.find(row.id)->second;
        if (current == row.json) {
            continue;
        }
        current = row.json;
        if (upsert.size() > 1) {
            upsert.push_back(',');
        }
        upsert += row.json;
    }
    if (upsert.size() == 1 && removed.empty()) {
        return {};
    }
    upsert.push_back(']');
    for (const auto& id : removed) {
        visible_.erase(id);
    }
    return { Outcome::Delta, deltaJson(upsert, idArrayJson(removed)) };
}

} // namespace service::middleware
