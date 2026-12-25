#include "service/middleware/live/live.collection.h"

#include <stdexcept>
#include <utility>

#include <ruvia/model_json.h>

#include "service/common/http/http.h"

namespace service::middleware {

namespace {
RUVIA_MODEL(CollectionDelta, RUVIA_REQUIRED_FIELD(upsert, ruvia::model_array<ruvia::json_value>), RUVIA_REQUIRED_FIELD(remove, ruvia::model_array<ruvia::model_string>));
RUVIA_MODEL(DeltaResponse, RUVIA_REQUIRED_FIELD(code, std::int64_t), RUVIA_REQUIRED_FIELD(message, ruvia::model_string), RUVIA_REQUIRED_FIELD(delta, CollectionDelta));

using JsonRows = ruvia::model_array<ruvia::json_value>;

// Retain only the wire bytes, not the temporary JSON indexes, between events.
std::string encodeSnapshot(std::vector<LiveCollection::Row>& rows, auto& visible, const auto& response, JsonRows& list) {
    list.reserve(rows.size());
    for (auto& row : rows) {
        list.push_back(std::move(row.json));
    }
    auto payload = ruvia::to_json(response);
    std::map<std::string, std::string, std::less<>> next;
    for (std::size_t i = 0; i < rows.size(); ++i) {
        if (!next.emplace(std::move(rows[i].id), std::move(list[i]).take_string()).second) {
            throw std::invalid_argument("duplicate live row id");
        }
    }
    visible.swap(next);
    return payload;
}
} // namespace

LiveCollection::LiveCollection(bool paginated) : paginated_(paginated) {}

std::string LiveCollection::assignList(std::vector<Row> rows) {
    auto response = common::dataResponse(JsonRows{});
    return encodeSnapshot(rows, visible_, response, response.ensure<"data">());
}

std::string LiveCollection::assignPage(std::vector<Row> rows, std::int64_t total, std::optional<Pagination> pagination) {
    auto response = common::dataResponse(common::JsonPage{});
    auto& data = response.ensure<"data">();
    data.set<"total">(total);
    if (pagination) {
        const auto [page, pageSize] = *pagination;
        data.set<"page">(page).set<"pageSize">(pageSize).set<"totalPages">(total / pageSize + (total % pageSize != 0));
    }
    auto payload = encodeSnapshot(rows, visible_, response, data.ensure<"list">());
    hasOffPageRows_ = std::cmp_greater(total, visible_.size());
    return payload;
}

bool LiveCollection::contains(std::string_view id) const {
    return visible_.contains(id);
}

void LiveCollection::appendIds(std::set<std::string, std::less<>>& ids) const {
    for (const auto& [id, _] : visible_) {
        ids.insert(id);
    }
}

LiveCollection::Answer LiveCollection::answer(const std::set<std::string, std::less<>>& requested, std::vector<Row> rows) {
    // Decide whether a full snapshot is needed before changing membership.
    std::set<std::string_view> present;
    for (const auto& row : rows) {
        if (!contains(row.id)) {
            return { Outcome::Snapshot, {} };
        }
        if (!present.insert(row.id).second) {
            throw std::invalid_argument("duplicate live row id");
        }
    }
    DeltaResponse response;
    response.set<"code">(0).set<"message">("ok");
    auto& delta = response.ensure<"delta">();
    auto& removed = delta.ensure<"remove">();
    for (const auto& id : requested) {
        if (present.contains(id)) {
            continue;
        }
        // A removal outside the window can shift this page or change its total.
        // If all matches fit here, an unknown id was never part of the result.
        if (paginated_ && hasOffPageRows_) {
            return { Outcome::Snapshot, {} };
        }
        if (contains(id)) {
            if (paginated_) {
                return { Outcome::Snapshot, {} };
            }
            removed.emplace_back(id);
        }
    }
    auto& upsert = delta.ensure<"upsert">();
    std::vector<std::string*> changed;
    for (auto& row : rows) {
        auto& current = visible_.find(row.id)->second;
        if (current != row.json.view()) {
            changed.push_back(&current);
            upsert.push_back(std::move(row.json));
        }
    }
    if (upsert.empty() && removed.empty()) {
        return {};
    }
    auto payload = ruvia::to_json(response);
    // Commit membership only after all rows and the envelope encoded successfully.
    for (std::size_t i = 0; i < changed.size(); ++i) {
        *changed[i] = std::move(upsert[i]).take_string();
    }
    for (const auto& id : removed) {
        visible_.erase(visible_.find(id.view()));
    }
    return { Outcome::Delta, std::move(payload) };
}

} // namespace service::middleware
