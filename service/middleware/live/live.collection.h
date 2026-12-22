#pragma once

#include <functional>
#include <map>
#include <set>
#include <string>
#include <string_view>
#include <vector>

namespace service::middleware {

// Membership and canonical row JSON of the last delivered collection view.
// One instance belongs to one channel; it never performs I/O.
class LiveCollection final {
  public:
    struct Row {
        std::string id;
        std::string json;
    };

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

    void assign(const std::vector<Row>& rows);
    [[nodiscard]] bool contains(std::string_view id) const;

    // `requested` contains changed ids; `rows` are those still visible in
    // this channel's scope, serialized in the snapshot row shape.
    [[nodiscard]] Answer answer(const std::set<std::string, std::less<>>& requested, const std::vector<Row>& rows);

  private:
    bool paginated_;
    std::map<std::string, std::string, std::less<>> visible_;
};

} // namespace service::middleware
