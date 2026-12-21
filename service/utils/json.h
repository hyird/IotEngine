#pragma once

#include <algorithm>
#include <array>
#include <map>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/decimal_text.h>
#include <ruvia/model_json.h>
#include <ruvia/utf8.h>

namespace service::utils {

inline void appendJsonUnicodeEscape(std::string& output, unsigned char byte) {
    output += "\\u00";
    output.push_back(ruvia::lower_hex_digit(byte >> 4U));
    output.push_back(ruvia::lower_hex_digit(byte));
}

// 按 JSON 规范转义字符串内容：引号、反斜杠与 \b \f \n \r \t 用短转义，其余控制字符用 \u00xx；
// 非法 UTF-8 字节按其码位 U+00xx 转义，保证输出总是合法 JSON 文本。
inline void appendJsonEscaped(std::string& output, std::string_view value) {
    for (std::size_t index = 0; index < value.size();) {
        const auto ch = static_cast<unsigned char>(value[index]);
        if (ch >= 0x80) {
            const auto sequence = ruvia::scan_utf8_sequence(value, index);
            const auto bytes = value.substr(index, sequence.length_);
            if (sequence.well_formed_) {
                output.append(bytes);
            } else {
                for (const auto byte : bytes) {
                    appendJsonUnicodeEscape(output, static_cast<unsigned char>(byte));
                }
            }
            index += sequence.length_;
            continue;
        }
        ++index;
        switch (ch) {
            case '"':
                output += "\\\"";
                break;
            case '\\':
                output += "\\\\";
                break;
            case '\b':
                output += "\\b";
                break;
            case '\f':
                output += "\\f";
                break;
            case '\n':
                output += "\\n";
                break;
            case '\r':
                output += "\\r";
                break;
            case '\t':
                output += "\\t";
                break;
            default:
                if (ch < 0x20) {
                    appendJsonUnicodeEscape(output, ch);
                } else {
                    output.push_back(static_cast<char>(ch));
                }
        }
    }
}

inline std::string jsonEscape(std::string_view value) {
    std::string output;
    output.reserve(value.size() + 8);
    appendJsonEscaped(output, value);
    return output;
}

inline std::string jsonQuoted(std::string_view value) {
    std::string output;
    output.reserve(value.size() + 10);
    output.push_back('"');
    appendJsonEscaped(output, value);
    output.push_back('"');
    return output;
}

// 修复已编码 JSON 文本中的非法 UTF-8：合法序列原样保留，非法字节替换为 \u00xx，其他内容不变。
inline std::string sanitizeJsonUtf8(std::string_view json) {
    std::string output;
    output.reserve(json.size());
    while (!json.empty()) {
        const auto valid = ruvia::utf8_prefix(json, json.size());
        output.append(valid);
        json.remove_prefix(valid.size());
        if (!json.empty()) {
            appendJsonUnicodeEscape(output, static_cast<unsigned char>(json.front()));
            json.remove_prefix(1);
        }
    }
    return output;
}

// 传入 segments 时在校验的同时收集解码后的键，供写路径和配置比较使用。
inline void parseJsonFieldPath(std::string_view path, std::vector<std::string>* segments) {
    if (!path.empty() && path.front() != '/') {
        if (segments) {
            segments->emplace_back(path);
        }
        return;
    }
    unsigned depth = 0;
    while (!path.empty()) {
        path.remove_prefix(1);
        const auto end = path.find('/');
        auto part = path.substr(0, end);
        auto* key = segments ? &segments->emplace_back() : nullptr;
        for (auto escape = part.find('~'); escape != std::string_view::npos; escape = part.find('~')) {
            if (escape + 1 == part.size() || (part[escape + 1] != '0' && part[escape + 1] != '1')) {
                throw std::invalid_argument("invalid JSON Pointer escape");
            }
            if (key) {
                key->append(part.substr(0, escape));
                key->push_back(part[escape + 1] == '0' ? '~' : '/');
            }
            part.remove_prefix(escape + 2);
        }
        if (key) {
            key->append(part);
        }
        if (++depth > 32) {
            throw std::invalid_argument("JSON Pointer exceeds 32 levels");
        }
        path = end == std::string_view::npos ? std::string_view{} : path.substr(end);
    }
}

inline std::vector<std::string> jsonFieldSegments(std::string_view path) {
    std::vector<std::string> result;
    parseJsonFieldPath(path, &result);
    return result;
}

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

inline std::optional<ruvia::json_value> jsonField(const ruvia::json_value& root, std::string_view path) {
    std::optional<ruvia::json_value> result;
    visitJsonField(root, path, [&](const ruvia::json_value& value) {
        result.emplace(value.clone());
    });
    return result;
}

// Compile JSON value placeholders without interpreting their domain-specific meaning.
class JsonValueTemplate final {
  public:
    using Tokens = std::set<std::string, std::less<>>;
    using Values = std::map<std::string, std::string, std::less<>>;

    JsonValueTemplate(std::string_view input, const Tokens& allowed, const Tokens& sparse = {}, bool unique = false, std::size_t maxBytes = 16384, unsigned maxDepth = 32, const Tokens& prefixes = {}) : capacity_(input.size()) {
        if (input.empty() || input.size() > maxBytes) {
            throw std::invalid_argument("JSON 模板字节长度无效");
        }
        const auto root = ruvia::json_value::parse(input);
        if (!root.has_value() || !root.value().is_object()) {
            throw std::invalid_argument("JSON 模板根节点必须是对象");
        }
        root_ = parse(root.value(), allowed, sparse, unique, 0, maxDepth, prefixes);
    }

    bool references(std::string_view token) const { return references_.contains(token); }

    const Tokens& references() const noexcept { return references_; }

    std::string render(const Values& values) const {
        std::string result;
        result.reserve(capacity_);
        append(root_, values, result);
        return result;
    }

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

    Node parse(const ruvia::json_value& raw, const Tokens& allowed, const Tokens& sparse, bool unique, unsigned depth, unsigned maxDepth, const Tokens& prefixes) {
        if (depth > maxDepth) {
            throw std::invalid_argument("JSON 模板嵌套层数过多");
        }
        Node node;
        if (raw.is_object()) {
            node.kind = Node::Kind::Object;
            Tokens keys;
            (void)raw.for_each_field([&](std::string_view key, const ruvia::json_value& child) {
                if (!keys.emplace(key).second) {
                    throw std::invalid_argument("JSON 模板对象键重复");
                }
                node.members.emplace_back(jsonQuoted(key), parse(child, allowed, sparse, unique, depth + 1, maxDepth, prefixes));
                return true;
            });
        } else if (raw.is_array()) {
            node.kind = Node::Kind::Array;
            (void)raw.for_each_element([&](const ruvia::json_value& child) {
                node.elements.push_back(parse(child, allowed, sparse, unique, depth + 1, maxDepth, prefixes));
                return true;
            });
        } else if (const auto text = raw.get<ruvia::model_string>(); text && text->view().starts_with('$')) {
            const auto token = text->view();
            const bool named = std::any_of(prefixes.begin(), prefixes.end(), [&](const auto& prefix) {
                return token.starts_with(prefix) && token.size() > prefix.size();
            });
            if (!allowed.contains(token) && !named) {
                throw std::invalid_argument("JSON 模板包含未知占位符: " + std::string(token));
            }
            if (!references_.emplace(token).second && unique) {
                throw std::invalid_argument("JSON 模板占位符重复");
            }
            node.kind = Node::Kind::Token;
            node.value = token;
            node.sparse = sparse.contains(token);
        } else {
            node.value = raw.view();
        }
        return node;
    }

    static void append(const Node& node, const Values& values, std::string& result) {
        switch (node.kind) {
            case Node::Kind::Scalar:
                result += node.value;
                return;
            case Node::Kind::Token: {
                const auto value = values.find(node.value);
                if (value == values.end()) {
                    throw std::invalid_argument("JSON 模板占位符缺少值: " + node.value);
                }
                result += value->second;
                return;
            }
            case Node::Kind::Object: {
                result += '{';
                bool first = true;
                for (const auto& [key, child] : node.members) {
                    if (child.kind == Node::Kind::Token && child.sparse && !values.contains(child.value)) {
                        continue;
                    }
                    if (!first) {
                        result += ',';
                    }
                    first = false;
                    result += key;
                    result += ':';
                    append(child, values, result);
                }
                result += '}';
                return;
            }
            case Node::Kind::Array: {
                result += '[';
                bool first = true;
                for (const auto& child : node.elements) {
                    if (!first) {
                        result += ',';
                    }
                    first = false;
                    append(child, values, result);
                }
                result += ']';
                return;
            }
        }
        throw std::invalid_argument("JSON 模板节点无效");
    }

    Node root_;
    Tokens references_;
    std::size_t capacity_;
};

} // namespace service::utils
