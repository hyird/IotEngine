#include "service/utils/json.h"

#include <stdexcept>

namespace service::utils {

void parseJsonFieldPath(std::string_view path, std::vector<std::string>* segments) {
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

std::vector<std::string> jsonFieldSegments(std::string_view path) {
    std::vector<std::string> result;
    parseJsonFieldPath(path, &result);
    return result;
}

std::string jsonPointerKey(std::string_view key) {
    std::string result{ "/" };
    result.reserve(key.size() + 1);
    for (const auto ch : key) {
        if (ch == '~') {
            result += "~0";
        } else if (ch == '/') {
            result += "~1";
        } else {
            result += ch;
        }
    }
    return result;
}

JsonValueTemplate::JsonValueTemplate(std::string_view input, const Tokens& allowed, const Tokens& sparse, bool unique, std::size_t maxBytes, unsigned maxDepth, const Tokens& prefixes) {
    if (input.empty() || input.size() > maxBytes) {
        throw std::invalid_argument("JSON 模板字节长度无效");
    }
    const auto root = ruvia::json_value_view::parse(input);
    if (!root.has_value() || !root.value().is_object()) {
        throw std::invalid_argument("JSON 模板根节点必须是对象");
    }
    root_ = parse(root.value(), allowed, sparse, unique, 0, maxDepth, prefixes);
}

std::string JsonValueTemplate::render(const Values& values) const {
    std::string output;
    appendValue(output, root_, values);
    return output;
}

JsonValueTemplate::Node JsonValueTemplate::parse(const ruvia::json_value_view& raw, const Tokens& allowed, const Tokens& sparse, bool unique, unsigned depth, unsigned maxDepth, const Tokens& prefixes) {
    if (depth > maxDepth) {
        throw std::invalid_argument("JSON 模板嵌套层数过多");
    }
    Node node;
    if (raw.is_object()) {
        node.kind = Node::Kind::Object;
        Tokens keys;
        (void)raw.for_each_field([&](std::string_view key, const ruvia::json_value_view& child) {
            if (!keys.emplace(key).second) {
                throw std::invalid_argument("JSON 模板对象键重复");
            }
            node.members.emplace_back(std::string(key), parse(child, allowed, sparse, unique, depth + 1, maxDepth, prefixes));
            return true;
        });
    } else if (raw.is_array()) {
        node.kind = Node::Kind::Array;
        (void)raw.for_each_element([&](const ruvia::json_value_view& child) {
            node.elements.push_back(parse(child, allowed, sparse, unique, depth + 1, maxDepth, prefixes));
            return true;
        });
    } else if (auto text = raw.get<std::string>(); text && text->starts_with('$')) {
        const auto& token = *text;
        const bool named = std::any_of(prefixes.begin(), prefixes.end(), [&](const auto& prefix) {
            return token.starts_with(prefix) && token.size() > prefix.size();
        });
        if (!allowed.contains(token) && !named) {
            throw std::invalid_argument("JSON 模板包含未知占位符: " + token);
        }
        if (!references_.emplace(token).second && unique) {
            throw std::invalid_argument("JSON 模板占位符重复");
        }
        node.kind = Node::Kind::Token;
        node.sparse = sparse.contains(token);
        node.value = std::move(*text);
    } else {
        node.value = raw.view();
    }
    return node;
}

void JsonValueTemplate::appendValue(std::string& output, const Node& node, const Values& values) {
    switch (node.kind) {
        case Node::Kind::Scalar:
            // 编译时已校验的字面量，保留数值及转义原文。
            output += node.value;
            break;
        case Node::Kind::Token: {
            const auto value = values.find(node.value);
            if (value == values.end()) {
                throw std::invalid_argument("JSON 模板占位符缺少值: " + node.value);
            }
            ruvia::append_json(output, value->second);
            break;
        }
        case Node::Kind::Object: {
            output += '{';
            bool first = true;
            for (const auto& [key, child] : node.members) {
                if (child.sparse && !values.contains(child.value)) {
                    continue;
                }
                if (!first) {
                    output += ',';
                }
                first = false;
                ruvia::append_json_string(output, key);
                output += ':';
                appendValue(output, child, values);
            }
            output += '}';
            break;
        }
        case Node::Kind::Array:
            output += '[';
            for (std::size_t i = 0; i < node.elements.size(); ++i) {
                if (i) {
                    output += ',';
                }
                appendValue(output, node.elements[i], values);
            }
            output += ']';
            break;
    }
}

} // namespace service::utils
