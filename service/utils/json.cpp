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

std::optional<ruvia::json_value> jsonField(const ruvia::json_value& root, std::string_view path) {
    std::optional<ruvia::json_value> result;
    visitJsonField(root, path, [&](const ruvia::json_value& value) {
        result.emplace(value.clone());
    });
    return result;
}

JsonValueTemplate::JsonValueTemplate(std::string_view input, const Tokens& allowed, const Tokens& sparse, bool unique, std::size_t maxBytes, unsigned maxDepth, const Tokens& prefixes) {
    if (input.empty() || input.size() > maxBytes) {
        throw std::invalid_argument("JSON 模板字节长度无效");
    }
    const auto root = ruvia::json_value::parse(input);
    if (!root.has_value() || !root.value().is_object()) {
        throw std::invalid_argument("JSON 模板根节点必须是对象");
    }
    root_ = parse(root.value(), allowed, sparse, unique, 0, maxDepth, prefixes);
}

std::string JsonValueTemplate::render(const Values& values) const {
    return ruvia::to_json(renderObject(root_, values));
}

JsonValueTemplate::Node JsonValueTemplate::parse(const ruvia::json_value& raw, const Tokens& allowed, const Tokens& sparse, bool unique, unsigned depth, unsigned maxDepth, const Tokens& prefixes) {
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
            node.members.emplace_back(std::string(key), parse(child, allowed, sparse, unique, depth + 1, maxDepth, prefixes));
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

ruvia::model_map<ruvia::json_value> JsonValueTemplate::renderObject(const Node& node, const Values& values) {
    ruvia::model_map<ruvia::json_value> result;
    result.reserve(node.members.size());
    for (const auto& [key, child] : node.members) {
        if (child.kind == Node::Kind::Token && child.sparse && !values.contains(child.value)) {
            continue;
        }
        result.insert_or_assign(key, renderValue(child, values));
    }
    return result;
}

ruvia::json_value JsonValueTemplate::renderValue(const Node& node, const Values& values) {
    switch (node.kind) {
        case Node::Kind::Scalar:
            return ruvia::json_value::parse(node.value).value();
        case Node::Kind::Token: {
            const auto value = values.find(node.value);
            if (value == values.end()) {
                throw std::invalid_argument("JSON 模板占位符缺少值: " + node.value);
            }
            auto parsed = ruvia::json_value::parse(value->second);
            if (!parsed) {
                throw std::invalid_argument("JSON 模板占位符的值无效: " + node.value);
            }
            return std::move(*parsed);
        }
        case Node::Kind::Object:
            return ruvia::json_value::parse(ruvia::to_json(renderObject(node, values))).value();
        case Node::Kind::Array: {
            ruvia::model_array<ruvia::json_value> items;
            items.reserve(node.elements.size());
            for (const auto& child : node.elements) {
                items.push_back(renderValue(child, values));
            }
            return ruvia::json_value::parse(ruvia::to_json(items)).value();
        }
    }
    throw std::invalid_argument("JSON 模板节点无效");
}

} // namespace service::utils
