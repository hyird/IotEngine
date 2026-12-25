#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/decimal_text.h>
#include <ruvia/model_json.h>

namespace service::utils {

// 传入 segments 时在校验的同时收集解码后的键，供写路径和配置比较使用。
void parseJsonFieldPath(std::string_view path, std::vector<std::string>* segments);

[[nodiscard]] std::vector<std::string> jsonFieldSegments(std::string_view path);

template <typename Visitor>
inline bool visitJsonField(const ruvia::json_value& root, std::string_view path, Visitor&& visitor) {
    if (path.empty() || path.front() == '/') {
        if (std::count(path.begin(), path.end(), '/') <= 32 && root.visit_pointer(path, std::forward<Visitor>(visitor))) {
            return true;
        }
        // visit_pointer 对缺失和非法转义均返回 false，且可能未访问路径后半段。
        parseJsonFieldPath(path, nullptr);
        return false;
    }
    if (!root.is_array()) {
        // 裸字段是一个未转义的键，而不是指针片段。
        const auto field = root.get<ruvia::json_value>(path).take_value();
        if (!field) {
            return false;
        }
        std::forward<Visitor>(visitor)(*field);
        return true;
    }
    // 裸数组索引只能有一段，具体索引格式与越界检查交给 visit_pointer。
    std::array<char, 1 + ruvia::max_decimal_size> pointer{ '/' };
    if (path.size() >= pointer.size() || path.find('/') != std::string_view::npos) {
        return false;
    }
    std::copy(path.begin(), path.end(), pointer.begin() + 1);
    return root.visit_pointer({ pointer.data(), path.size() + 1 }, std::forward<Visitor>(visitor));
}

[[nodiscard]] std::optional<ruvia::json_value> jsonField(const ruvia::json_value& root, std::string_view path);

// Compile JSON value placeholders without interpreting their domain-specific meaning.
class JsonValueTemplate final {
  public:
    using Tokens = std::set<std::string, std::less<>>;
    using Values = std::map<std::string, std::string, std::less<>>;

    JsonValueTemplate(std::string_view input, const Tokens& allowed, const Tokens& sparse = {}, bool unique = false, std::size_t maxBytes = 16384, unsigned maxDepth = 32, const Tokens& prefixes = {});

    [[nodiscard]] bool references(std::string_view token) const { return references_.contains(token); }

    [[nodiscard]] const Tokens& references() const noexcept { return references_; }

    [[nodiscard]] std::string render(const Values& values) const;

  private:
    struct ObjectMember;

    struct Node {
        enum class Kind { Scalar,
                          Object,
                          Array,
                          Token } kind = Kind::Scalar;
        std::string value;
        bool sparse = false;
        std::vector<ObjectMember> members;
        std::vector<Node> elements;
    };

    struct ObjectMember {
        std::string key;
        Node value;
    };

    Node parse(const ruvia::json_value& raw, const Tokens& allowed, const Tokens& sparse, bool unique, unsigned depth, unsigned maxDepth, const Tokens& prefixes);
    static ruvia::model_map<ruvia::json_value> renderObject(const Node& node, const Values& values);
    static ruvia::json_value renderValue(const Node& node, const Values& values);

    Node root_;
    Tokens references_;
};

} // namespace service::utils
