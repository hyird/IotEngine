#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/model_json.h>

namespace service::middleware {

// Membership and canonical row JSON of the last delivered collection view.
// One instance belongs to one channel; it never performs I/O.
class LiveCollection final {
  public:
    struct Row {
        std::string id;
        ruvia::json_value json;
    };

    struct Pagination {
        std::int64_t page;
        std::int64_t pageSize;
    };

    template <typename Model>
    static std::vector<Row> modelRows(const ruvia::model_boxed_array<Model>& items) {
        std::vector<Row> result;
        result.reserve(items.size());
        for (const auto& item : items) {
            const auto& id = item.template get<"id">();
            result.push_back({ id ? std::string(id->view()) : std::string{}, ruvia::json_value(item) });
        }
        return result;
    }

    enum class Outcome {
        Unchanged,
        Delta,
        // Rows alone cannot express a newly visible id's position, or the
        // replacement for an id removed from a paginated view.
        Snapshot,
    };

    struct Answer {
        Outcome outcome = Outcome::Unchanged;
        std::string payload;
    };

    explicit LiveCollection(bool paginated = false);

    // Emit the same canonical row bytes that seed subsequent delta comparisons.
    [[nodiscard]] std::string assignList(std::vector<Row> rows);
    [[nodiscard]] std::string assignPage(std::vector<Row> rows, std::int64_t total, std::optional<Pagination> pagination = std::nullopt);
    [[nodiscard]] bool contains(std::string_view id) const;
    void appendIds(std::set<std::string, std::less<>>& ids) const;

    // `requested` contains changed ids; `rows` are those still visible in
    // this channel's scope, serialized in the snapshot row shape.
    [[nodiscard]] Answer answer(const std::set<std::string, std::less<>>& requested, std::vector<Row> rows);

  private:
    bool paginated_;
    bool hasOffPageRows_ = false;
    std::map<std::string, std::string, std::less<>> visible_;
};

} // namespace service::middleware
