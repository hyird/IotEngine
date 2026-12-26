#pragma once

#include <algorithm>
#include <cstddef>
#include <map>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/model_json.h>

namespace service::utils {

// 传入 segments 时在校验的同时收集解码后的键，供写路径和配置比较使用。
void parseJsonFieldPath(std::string_view path, std::vector<std::string>* segments);

[[nodiscard]] std::vector<std::string> jsonFieldSegments(std::string_view path);

[[nodiscard]] std::string jsonPointerKey(std::string_view key);

template <typename Visitor>
bool visitJsonField(const ruvia::json_value_view& root, std::string_view path, Visitor&& visitor) {
    if (!path.empty() && path.front() != '/') {
        // 裸字段是一个未转义的键或单个数组下标。
        return root.visit_pointer(jsonPointerKey(path), std::forward<Visitor>(visitor));
    }
    if (std::count(path.begin(), path.end(), '/') <= 32 && root.visit_pointer(path, std::forward<Visitor>(visitor))) {
        return true;
    }
    // visit_pointer 对缺失和非法转义均返回 false，且可能未访问路径后半段。
    parseJsonFieldPath(path, nullptr);
    return false;
}

// Compile JSON value placeholders without interpreting their domain-specific meaning.
class JsonValueTemplate final {
  public:
    using Tokens = std::set<std::string, std::less<>>;
    using Values = std::map<std::string, ruvia::json_value, std::less<>>;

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

    Node parse(const ruvia::json_value_view& raw, const Tokens& allowed, const Tokens& sparse, bool unique, unsigned depth, unsigned maxDepth, const Tokens& prefixes);
    static void appendValue(std::string& output, const Node& node, const Values& values);

    Node root_;
    Tokens references_;
};

} // namespace service::utils
