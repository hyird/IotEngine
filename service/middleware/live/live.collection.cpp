#include "service/middleware/live/live.collection.h"

#include <utility>

#include <ruvia/model_json.h>

#include "service/common/http/http.h"
#include "service/middleware/live/live.channel.h"

namespace service::middleware {

namespace {
RUVIA_MODEL(CollectionDelta, RUVIA_REQUIRED_FIELD(upsert, ruvia::model_array<ruvia::json_value>), RUVIA_REQUIRED_FIELD(remove, ruvia::model_array<ruvia::model_string>));
RUVIA_MODEL(DeltaResponse, RUVIA_REQUIRED_FIELD(code, std::int64_t), RUVIA_REQUIRED_FIELD(message, ruvia::model_string), RUVIA_REQUIRED_FIELD(delta, CollectionDelta));
} // namespace

std::string dataJson(std::string_view value) {
    return ruvia::to_json(common::dataResponse(ruvia::json_value::parse(value).value()));
}

LiveCollection::LiveCollection(bool paginated) : paginated_(paginated) {}

void LiveCollection::assign(const std::vector<Row>& rows) {
    visible_.clear();
    for (const auto& row : rows) {
        visible_.insert_or_assign(row.id, row.json);
    }
}

std::string LiveCollection::assignPage(std::vector<Row> rows, std::int64_t total, std::optional<Pagination> pagination) {
    common::JsonPage data;
    auto& list = data.ensure<"list">();
    list.reserve(rows.size());
    decltype(visible_) next;
    for (auto& row : rows) {
        auto [entry, inserted] = next.emplace(std::move(row.id), std::move(row.json));
        if (!inserted) {
            throw std::invalid_argument("duplicate live row id");
        }
        list.push_back(ruvia::json_value::parse(entry->second).value());
    }
    data.set<"total">(total);
    if (pagination) {
        const auto [page, pageSize] = *pagination;
        data.set<"page">(page).set<"pageSize">(pageSize).set<"totalPages">(total / pageSize + (total % pageSize != 0));
    }
    auto result = ruvia::to_json(common::dataResponse(std::move(data)));
    visible_.swap(next);
    return result;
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
    CollectionDelta delta;
    auto& removed = delta.ensure<"remove">();
    for (const auto& id : requested) {
        if (!present.contains(id) && contains(id)) {
            if (paginated_) {
                return { Outcome::Snapshot, {} };
            }
            removed.emplace_back(id);
        }
    }
    auto& upsert = delta.ensure<"upsert">();
    for (const auto& row : rows) {
        if (visible_.find(row.id)->second != row.json) {
            upsert.push_back(ruvia::json_value::parse(row.json).value());
        }
    }
    if (upsert.empty() && removed.empty()) {
        return {};
    }
    DeltaResponse response;
    response.set<"code">(0).set<"message">("ok").set<"delta">(std::move(delta));
    auto payload = ruvia::to_json(response);
    // Commit membership only after all rows and the envelope encoded successfully.
    for (const auto& row : rows) {
        auto& current = visible_.find(row.id)->second;
        if (current != row.json) {
            current = row.json;
        }
    }
    for (const auto& id : response.get<"delta">().get<"remove">()) {
        visible_.erase(visible_.find(id.view()));
    }
    return { Outcome::Delta, std::move(payload) };
}

} // namespace service::middleware
