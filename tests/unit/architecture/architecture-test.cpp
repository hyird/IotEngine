#include <algorithm>
#include <array>
#include <cctype>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <iterator>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "service/assembly/assembly.lifecycle.h"
#include "service/common/collector/protocol_task.h"

namespace {

void require(bool condition, std::string_view message) {
    if (!condition) {
        throw std::runtime_error(std::string(message));
    }
}

std::filesystem::path repositoryRoot() {
    return IOT_ENGINE_SOURCE_DIRECTORY;
}

std::string source(std::string_view relative) {
    const auto path = repositoryRoot() / relative;
    std::ifstream input(path, std::ios::binary);
    require(input.good(), "cannot read architecture source");
    return { std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>() };
}

void requireFeatureRule(bool condition, const std::filesystem::path& path, std::string_view message) {
    if (!condition) {
        throw std::runtime_error(std::string(message) + ": " + path.generic_string());
    }
}

bool isSnakeCase(std::string_view value) {
    if (value.empty() || value.front() < 'a' || value.front() > 'z' ||
        value.back() == '_') {
        return false;
    }
    bool previousUnderscore = false;
    for (const auto character : value) {
        if (character == '_') {
            if (previousUnderscore) {
                return false;
            }
            previousUnderscore = true;
            continue;
        }
        if ((character < 'a' || character > 'z') &&
            (character < '0' || character > '9')) {
            return false;
        }
        previousUnderscore = false;
    }
    return true;
}

template <std::size_t Size>
bool contains(const std::array<std::string_view, Size>& values, std::string_view value) {
    for (const auto candidate : values) {
        if (candidate == value) {
            return true;
        }
    }
    return false;
}

bool isArchitectureSource(const std::filesystem::path& path) {
    static constexpr std::array<std::string_view, 7> extensions{
        ".h",
        ".hpp",
        ".hh",
        ".hxx",
        ".cpp",
        ".cc",
        ".cxx",
    };
    return contains(extensions, path.extension().string());
}

std::string pathKey(const std::filesystem::path& path) {
    return path.lexically_relative(repositoryRoot()).generic_string();
}

void testServiceTopLevelLayout() {
    const auto root = repositoryRoot() / "service";
    static constexpr std::array<std::string_view, 8> allowed{
        "assembly",
        "common",
        "config",
        "features",
        "middleware",
        "modules",
        "utils",
        "server.cpp",
    };
    require(std::filesystem::is_directory(root), "service directory is missing");
    for (const auto& entry : std::filesystem::directory_iterator(root)) {
        requireFeatureRule(contains(allowed, entry.path().filename().string()), entry.path(), "service top-level entry is not whitelisted");
    }
    for (const auto requiredDirectory : { "assembly", "common", "config", "features", "middleware", "modules", "utils" }) {
        requireFeatureRule(std::filesystem::is_directory(root / requiredDirectory), root / requiredDirectory, "required service top-level directory is missing");
    }
    requireFeatureRule(std::filesystem::is_regular_file(root / "server.cpp"), root / "server.cpp", "service/server.cpp is missing");
}

bool isIdentStart(char ch) {
    return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_';
}

bool isIdentChar(char ch) {
    return isIdentStart(ch) || (ch >= '0' && ch <= '9');
}

void skipSpaces(std::string_view text, std::size_t& pos) {
    while (pos < text.size() && (text[pos] == ' ' || text[pos] == '\t' || text[pos] == '\r' || text[pos] == '\n')) {
        ++pos;
    }
}

void skipInlineSpaces(std::string_view text, std::size_t& pos) {
    while (pos < text.size() && (text[pos] == ' ' || text[pos] == '\t' || text[pos] == '\r')) {
        ++pos;
    }
}

bool consumeWord(std::string_view text, std::size_t& pos, std::string_view word) {
    if (pos + word.size() > text.size() || text.substr(pos, word.size()) != word) {
        return false;
    }
    if (pos + word.size() < text.size() && isIdentChar(text[pos + word.size()])) {
        return false;
    }
    pos += word.size();
    return true;
}

bool consumeIdent(std::string_view text, std::size_t& pos) {
    if (pos >= text.size() || !isIdentStart(text[pos])) {
        return false;
    }
    ++pos;
    while (pos < text.size() && isIdentChar(text[pos])) {
        ++pos;
    }
    return true;
}

bool consumeStdThread(std::string_view text, std::size_t& pos) {
    if (text.substr(pos).starts_with("std::jthread")) {
        const auto end = pos + 12;
        if (end == text.size() || !isIdentChar(text[end])) {
            pos = end;
            return true;
        }
    }
    if (text.substr(pos).starts_with("std::thread")) {
        const auto end = pos + 11;
        if (end == text.size() || !isIdentChar(text[end])) {
            pos = end;
            return true;
        }
    }
    return false;
}

bool consumeWrappedStdThread(std::string_view text, std::size_t& pos, std::string_view wrapper) {
    std::size_t cur = pos;
    if (!text.substr(cur).starts_with(wrapper)) {
        return false;
    }
    cur += wrapper.size();
    skipInlineSpaces(text, cur);
    if (cur >= text.size() || text[cur] != '<') {
        return false;
    }
    ++cur;
    skipInlineSpaces(text, cur);
    if (!consumeStdThread(text, cur)) {
        return false;
    }
    skipInlineSpaces(text, cur);
    if (cur >= text.size() || text[cur] != '>') {
        return false;
    }
    pos = cur + 1;
    return true;
}

bool declaresPrivateExecutorLine(std::string_view line) {
    std::size_t pos = 0;
    skipInlineSpaces(line, pos);
    while (true) {
        std::size_t next = pos;
        if (consumeWord(line, next, "static") || consumeWord(line, next, "inline")) {
            if (next < line.size() && (line[next] == ' ' || line[next] == '\t')) {
                skipInlineSpaces(line, next);
                pos = next;
                continue;
            }
        }
        break;
    }
    std::size_t typeEnd = pos;
    bool matchedType = consumeStdThread(line, typeEnd) ||
        consumeWrappedStdThread(line, typeEnd, "std::optional") ||
        consumeWrappedStdThread(line, typeEnd, "std::vector");
    if (!matchedType) {
        for (const std::string_view token : { std::string_view{ "asio::io_context" }, std::string_view{ "ruvia::worker_pool" } }) {
            if (line.substr(pos).starts_with(token)) {
                const auto end = pos + token.size();
                if (end == line.size() || !isIdentChar(line[end])) {
                    typeEnd = end;
                    matchedType = true;
                    break;
                }
            }
        }
    }
    if (matchedType && typeEnd < line.size() && (line[typeEnd] == ' ' || line[typeEnd] == '\t')) {
        skipInlineSpaces(line, typeEnd);
        if (consumeIdent(line, typeEnd)) {
            skipInlineSpaces(line, typeEnd);
            if (typeEnd < line.size() && (line[typeEnd] == ';' || line[typeEnd] == '{' || line[typeEnd] == '(' || line[typeEnd] == '=')) {
                return true;
            }
        }
    }
    for (std::size_t index = 0; index < line.size(); ++index) {
        if (index > 0 && isIdentChar(line[index - 1])) {
            continue;
        }
        std::size_t cur = index;
        if (line.substr(cur).starts_with("std::async")) {
            cur += 10;
            if (cur == line.size() || !isIdentChar(line[cur])) {
                skipInlineSpaces(line, cur);
                if (cur < line.size() && line[cur] == '(') {
                    return true;
                }
            }
        } else if (consumeWrappedStdThread(line, cur, "std::make_unique")) {
            skipInlineSpaces(line, cur);
            if (cur < line.size() && line[cur] == '(') {
                return true;
            }
        }
    }
    return false;
}

bool declaresPrivateExecutor(const std::string& code) {
    for (std::size_t start = 0; start < code.size();) {
        const auto end = code.find('\n', start);
        const auto length = end == std::string::npos ? code.size() - start : end - start;
        const auto line = std::string_view(code).substr(start, length);
        const auto trimmed = line.find_first_not_of(" \t\r");
        const bool comment = trimmed != std::string_view::npos && line.substr(trimmed, 2) == "//";
        if (!comment && declaresPrivateExecutorLine(line)) {
            return true;
        }
        if (end == std::string::npos) {
            break;
        }
        start = end + 1;
    }
    return false;
}

bool containsWord(std::string_view text, std::string_view word) {
    std::size_t pos = 0;
    while ((pos = text.find(word, pos)) != std::string_view::npos) {
        const bool leftOk = pos == 0 || !isIdentChar(text[pos - 1]);
        const bool rightOk = pos + word.size() == text.size() || !isIdentChar(text[pos + word.size()]);
        if (leftOk && rightOk) {
            return true;
        }
        pos += word.size();
    }
    return false;
}

void testModuleExecutorDetection() {
    for (const auto* declaration : {
             "    std::thread outbound_;",
             "std::jthread worker([] {});",
             "asio::io_context io;",
             "ruvia::worker_pool pool({.loop_count_ = 1});" }) {
        require(declaresPrivateExecutor(declaration), "module executor declaration was missed");
    }
    for (const auto* allowed : {
             "// std::thread example;",
             "std::thread::id owner;",
             "auto client = context.http_client();" }) {
        require(!declaresPrivateExecutor(allowed), "non-owning worker usage was rejected");
    }
}

// Roles constrain dependencies, not the number of files or depth of a domain.
bool businessFile(std::string_view file, bool module) {
    const auto dot = file.find('.');
    if (dot == std::string_view::npos || !isSnakeCase(file.substr(0, dot))) {
        return false;
    }
    const auto role = file.substr(dot);
    static constexpr std::array<std::string_view, 5> shared{
        ".types.h",
        ".entity.h",
        ".error.h",
        ".internal.h",
        ".config.h"
    };
    if (contains(shared, role)) {
        return true;
    }
    if (module) {
        return role == ".controller.h" || role == ".tables.entity.h" || role == ".service.h" || role == ".service.cpp" ||
            role == ".query.h" || role == ".query.cpp" || role == ".upload.h" || role == ".upload.cpp";
    }
    static constexpr std::array<std::string_view, 9> background{
        ".processor.h",
        ".processor.cpp",
        ".runtime.h",
        ".runtime.cpp",
        ".protocol.h",
        ".protocol.cpp",
        ".transport.h",
        ".transport.cpp",
        ".proto"
    };
    return contains(background, role);
}

void testBusinessFileLayout() {
    for (const bool module : { true, false }) {
        const auto root = repositoryRoot() / "service" / (module ? "modules" : "features");
        for (const auto& entry : std::filesystem::recursive_directory_iterator(root)) {
            const auto& path = entry.path();
            if (entry.is_directory()) {
                requireFeatureRule(isSnakeCase(path.filename().string()), path, "business directory must use snake_case");
                continue;
            }
            requireFeatureRule(path.parent_path() != root && (!module || path.parent_path() != root / "system"), path, "business file outside a domain");
            requireFeatureRule(entry.is_regular_file() && businessFile(path.filename().string(), module), path, "unknown file role for business layer");
            if (isArchitectureSource(path)) {
                const auto code = source(pathKey(path));
                requireFeatureRule(!declaresPrivateExecutor(code), path, "business code must use its owning Worker");
                requireFeatureRule(!module || !containsWord(code, "thread_local"), path, "module must not declare thread_local state");
            }
        }
    }
}

void testCommonFileLayout() {
    const auto root = repositoryRoot() / "service" / "common";
    for (const auto& entry : std::filesystem::recursive_directory_iterator(root)) {
        const auto& path = entry.path();
        if (entry.is_directory()) {
            requireFeatureRule(isSnakeCase(path.filename().string()), path, "contract directory must use snake_case");
        } else {
            requireFeatureRule(path.parent_path() != root, path, "common header must belong to a domain");
            requireFeatureRule(entry.is_regular_file() && path.extension() == ".h" && !path.filename().string().ends_with(".entity.h"), path, "common contains a non-contract file or storage entity");
        }
    }
}

struct IncludeGraph {
    std::vector<std::filesystem::path> files;
    std::unordered_map<std::string, std::filesystem::path> paths;
    std::unordered_map<std::string, std::vector<std::string>> includes;
};

std::vector<std::filesystem::path> serviceSourceFiles() {
    const auto root = repositoryRoot() / "service";
    require(std::filesystem::is_directory(root), "service directory is missing");
    std::vector<std::filesystem::path> result;
    for (const auto& entry : std::filesystem::recursive_directory_iterator(root)) {
        if (entry.is_regular_file() && isArchitectureSource(entry.path())) {
            result.push_back(entry.path());
        }
    }
    return result;
}

// 引号形式先搜索所在目录，尖括号形式只搜索包含路径；保留形式以免同名第三方头被解析为自身。
struct IncludeDirective {
    std::string target;
    bool angled{ false };

    bool operator==(const IncludeDirective&) const = default;
};

std::optional<IncludeDirective> includeTarget(std::string_view line) {
    auto cursor = line.find_first_not_of(" \t\r");
    if (cursor == std::string_view::npos || line[cursor] != '#') {
        return std::nullopt;
    }
    ++cursor;
    while (cursor < line.size() &&
           std::isspace(static_cast<unsigned char>(line[cursor]))) {
        ++cursor;
    }
    constexpr std::string_view directive = "include";
    if (line.substr(cursor, directive.size()) != directive) {
        return std::nullopt;
    }
    cursor += directive.size();
    if (cursor < line.size() && !std::isspace(static_cast<unsigned char>(line[cursor])) &&
        line[cursor] != '"' && line[cursor] != '<') {
        return std::nullopt;
    }
    while (cursor < line.size() &&
           std::isspace(static_cast<unsigned char>(line[cursor]))) {
        ++cursor;
    }
    if (cursor == line.size() || (line[cursor] != '"' && line[cursor] != '<')) {
        return std::nullopt;
    }
    const auto closing = line[cursor] == '"' ? '"' : '>';
    ++cursor;
    const auto end = line.find(closing, cursor);
    if (end == std::string_view::npos) {
        return std::nullopt;
    }
    return IncludeDirective{ std::string(line.substr(cursor, end - cursor)), closing == '>' };
}

struct SourceStructure {
    std::vector<IncludeDirective> includes;
    bool includeAfterDeclaration{ false };
    bool declaresRoutes{ false };
};

SourceStructure sourceStructure(std::string_view input) {
    // 先执行预处理续行，再屏蔽注释和字面量；两份视图保持位置一致，
    // include 路径从保留字面量的视图读取，结构只从代码 token 判断。
    std::string text;
    text.reserve(input.size());
    for (std::size_t cursor = 0; cursor < input.size(); ++cursor) {
        if (input[cursor] == '\\' && cursor + 1 < input.size()) {
            if (input[cursor + 1] == '\n') {
                ++cursor;
                continue;
            }
            if (input[cursor + 1] == '\r' && cursor + 2 < input.size() &&
                input[cursor + 2] == '\n') {
                cursor += 2;
                continue;
            }
        }
        text.push_back(input[cursor]);
    }
    auto tokens = text;
    const auto mask = [](std::string& value, std::size_t begin, std::size_t end) {
        for (auto cursor = begin; cursor < end; ++cursor) {
            if (value[cursor] != '\n') {
                value[cursor] = ' ';
            }
        }
    };
    for (std::size_t cursor = 0; cursor < text.size();) {
        const auto begin = cursor;
        if (text.compare(cursor, 2, "//") == 0) {
            const auto end = text.find('\n', cursor + 2);
            cursor = end == std::string::npos ? text.size() : end;
            mask(tokens, begin, cursor);
            mask(text, begin, cursor);
        } else if (text.compare(cursor, 2, "/*") == 0) {
            const auto end = text.find("*/", cursor + 2);
            cursor = end == std::string::npos ? text.size() : end + 2;
            mask(tokens, begin, cursor);
            mask(text, begin, cursor);
        } else if (text.compare(cursor, 2, "R\"") == 0) {
            const auto opening = text.find('(', cursor + 2);
            if (opening == std::string::npos || opening - cursor > 18) {
                ++cursor;
                continue;
            }
            const auto delimiter = text.substr(cursor + 2, opening - cursor - 2);
            const auto closing = ")" + delimiter + "\"";
            const auto end = text.find(closing, opening + 1);
            cursor = end == std::string::npos ? text.size() : end + closing.size();
            mask(tokens, begin, cursor);
        } else if (text[cursor] == '"' || text[cursor] == '\'') {
            // 数字分隔符不是字符字面量。
            auto tokenStart = cursor;
            while (tokenStart > 0 &&
                   (std::isalnum(static_cast<unsigned char>(text[tokenStart - 1])) ||
                    text[tokenStart - 1] == '_' || text[tokenStart - 1] == '\'')) {
                --tokenStart;
            }
            if (text[cursor] == '\'' && tokenStart < cursor &&
                std::isdigit(static_cast<unsigned char>(text[tokenStart]))) {
                ++cursor;
                continue;
            }
            const auto quote = text[cursor++];
            while (cursor < text.size()) {
                if (text[cursor] == '\\' && cursor + 1 < text.size()) {
                    cursor += 2;
                } else if (text[cursor++] == quote) {
                    break;
                }
            }
            mask(tokens, begin, cursor);
        } else {
            ++cursor;
        }
    }

    const auto containsRouteDeclaration = [](std::string_view line) {
        static constexpr std::array<std::string_view, 26> macros{
            "RUVIA_CONTROLLER_GROUP",
            "RUVIA_ROUTES_BEGIN",
            "RUVIA_ROUTES_END",
            "RUVIA_GROUP_BEGIN",
            "RUVIA_GROUP_END",
            "RUVIA_GET",
            "RUVIA_GET_STREAM",
            "RUVIA_GET_SSE",
            "RUVIA_GET_WS",
            "RUVIA_GET_WS_OPTIONS",
            "RUVIA_POST",
            "RUVIA_POST_STREAM",
            "RUVIA_PUT",
            "RUVIA_PUT_STREAM",
            "RUVIA_PATCH",
            "RUVIA_PATCH_STREAM",
            "RUVIA_DELETE",
            "RUVIA_HEAD",
            "RUVIA_OPTIONS",
            "RUVIA_CONNECT",
            "RUVIA_CONNECT_OPTIONS",
            "RUVIA_CONNECT_PROTOCOL",
            "RUVIA_CONNECT_PROTOCOL_OPTIONS",
            "RUVIA_METHOD",
            "RUVIA_ALL",
            "RUVIA_ON",
        };
        for (const auto macro : macros) {
            if (containsWord(line, macro)) {
                return true;
            }
        }
        return false;
    };

    struct ConditionalBranch {
        bool before;
        bool previous;
    };

    std::vector<ConditionalBranch> branches;
    bool declarationSeen = false;
    SourceStructure result;
    for (std::size_t start = 0; start < tokens.size();) {
        const auto end = tokens.find('\n', start);
        const auto length = end == std::string::npos ? tokens.size() - start : end - start;
        const auto line = std::string_view(tokens).substr(start, length);
        auto cursor = line.find_first_not_of(" \t\r");
        if (cursor != std::string_view::npos && line[cursor] == '#') {
            cursor = line.find_first_not_of(" \t\r", cursor + 1);
            const auto directiveEnd = cursor == std::string_view::npos
                ? cursor
                : line.find_first_not_of("abcdefghijklmnopqrstuvwxyz_", cursor);
            const auto directive = cursor == std::string_view::npos
                ? std::string_view{}
                : line.substr(cursor, directiveEnd - cursor);
            if (directive == "define") {
                result.declaresRoutes |= containsRouteDeclaration(line);
            }
            if (directive == "include") {
                result.includeAfterDeclaration |= declarationSeen;
                if (const auto target = includeTarget(std::string_view(text).substr(start, length))) {
                    result.includes.push_back(*target);
                }
            } else if (directive == "if" || directive == "ifdef" || directive == "ifndef") {
                branches.push_back({ declarationSeen, false });
            } else if ((directive == "else" || directive == "elif") && !branches.empty()) {
                auto& branch = branches.back();
                branch.previous |= declarationSeen;
                declarationSeen = branch.before;
            } else if (directive == "endif" && !branches.empty()) {
                declarationSeen |= branches.back().previous;
                branches.pop_back();
            }
        } else if (cursor != std::string_view::npos) {
            declarationSeen = true;
            result.declaresRoutes |= containsRouteDeclaration(line);
        }
        if (end == std::string::npos) {
            break;
        }
        start = end + 1;
    }
    return result;
}

void testSourceStructureDetection() {
    const auto header = sourceStructure(
        "/* #include \"ignored.h\" */\n"
        "#pragma once\n#define FLAG \\\n 1\n"
        "#if defined(PLATFORM)\n#include \"first.h\"\nstruct First {};\n"
        "#else\n#include \"second.h\"\nstruct Second {};\n#endif\n"
        "constexpr auto text = R\"code(\n#include \"ignored.h\"\n"
        "RUVIA_ROUTES_BEGIN(Ignored)\n)code\";\n"
        "constexpr auto letter = L'\\'';\nconstexpr auto count = 1'000;\n"
        "// RUVIA_GET(\"/ignored\", ignored)\n"
    );
    require(header.includes == std::vector<IncludeDirective>{ { "first.h" }, { "second.h" } }, "include lexer reads comments or raw string contents");
    require(sourceStructure("#include <crypto.h>\n").includes == std::vector<IncludeDirective>{ { "crypto.h", true } }, "include lexer lost the angle-bracket form");
    require(!header.includeAfterDeclaration, "mutually exclusive preprocessor branches reject header includes");
    require(!header.declaresRoutes, "route lexer reads comments or string literals");
    for (const auto* code : {
             "struct Value {};\n#include \"late.h\"\n",
             "constexpr auto letter = L'#';\n#include <late.h>\n",
             "constexpr auto count = 1'000;\n#include <late.h>\n",
             "#if FLAG\nstruct Value {};\n#endif\n#include <late.h>\n",
             "namespace example {\n#if FLAG\n# include HEADER\n#endif\n}\n" }) {
        require(sourceStructure(code).includeAfterDeclaration, "declaration followed by an include was missed");
    }
    for (const auto* code : {
             "RUVIA_ROUTES_BEGIN(Endpoint)\nRUVIA_ROUTES_END",
             "RUVIA_GET(\"/events\", events)",
             "RUVIA_CONNECT_PROTOCOL_OPTIONS(\"protocol\", \"/\", stream, options)",
             "RUVIA_GROUP_BEGIN(\"/group\")\nRUVIA_GROUP_END" }) {
        require(sourceStructure(code).declaresRoutes, "structural routing macro was missed");
    }
    require(!sourceStructure("void route();\nvoid events();\n").declaresRoutes, "business function spelling was mistaken for a route declaration");
    require(!sourceStructure("#ifdef RUVIA_ROUTES_END\n#endif\n").declaresRoutes, "preprocessor macro availability check was mistaken for a route declaration");
}

std::optional<std::string> resolveInclude(
    const std::filesystem::path& including,
    const IncludeDirective& include,
    const std::unordered_map<std::string, std::filesystem::path>& known
) {
    std::string normalized(include.target);
    for (auto& character : normalized) {
        if (character == '\\') {
            character = '/';
        }
    }

    std::vector<std::filesystem::path> candidates;
    const auto target = std::filesystem::path(normalized);
    if (normalized.starts_with("service/")) {
        candidates.push_back(repositoryRoot() / target);
    } else {
        if (!include.angled) {
            candidates.push_back(including.parent_path() / target);
        }
        candidates.push_back(repositoryRoot() / "service" / target);
        candidates.push_back(repositoryRoot() / target);
    }

    for (const auto& candidate : candidates) {
        const auto lookup = [&](const std::filesystem::path& path)
            -> std::optional<std::string> {
            const auto key = pathKey(path.lexically_normal());
            if (known.contains(key)) {
                return key;
            }
            return std::nullopt;
        };
        if (const auto result = lookup(candidate)) {
            return result;
        }
        if (!candidate.has_extension()) {
            for (const auto suffix : { ".h", ".hpp", ".hh", ".hxx", ".cpp", ".cc", ".cxx" }) {
                auto withSuffix = candidate;
                withSuffix += suffix;
                if (const auto result = lookup(withSuffix)) {
                    return result;
                }
            }
        }
    }
    return std::nullopt;
}

void testIncludeResolution() {
    const auto including = repositoryRoot() / "service" / "utils" / "crypto.h";
    const std::unordered_map<std::string, std::filesystem::path> known{ { pathKey(including), including } };
    require(!resolveInclude(including, { "crypto.h", true }, known), "angle-bracket include resolved against the including directory");
    require(resolveInclude(including, { "crypto.h" }, known) == pathKey(including), "quoted include skipped the including directory");
}

bool isLayerReference(std::string_view spelling) {
    std::string normalized(spelling);
    for (auto& character : normalized) {
        if (character == '\\') {
            character = '/';
        }
    }
    return normalized.starts_with("service/modules/") ||
        normalized.starts_with("service/features/");
}

IncludeGraph buildIncludeGraph() {
    IncludeGraph graph;
    graph.files = serviceSourceFiles();
    require(!graph.files.empty(), "service contains no C++ source files");
    for (const auto& path : graph.files) {
        const auto key = pathKey(path);
        graph.paths.emplace(key, path);
        graph.includes.emplace(key, std::vector<std::string>{});
    }

    for (const auto& path : graph.files) {
        std::ifstream input(path, std::ios::binary);
        requireFeatureRule(input.good(), path, "cannot read service source for include graph");
        const auto from = pathKey(path);
        const std::string content{
            std::istreambuf_iterator<char>(input),
            std::istreambuf_iterator<char>()
        };
        const auto structure = sourceStructure(content);
        requireFeatureRule(!structure.includeAfterDeclaration, path, "include appears after a declaration");
        const bool routeOwner = (from.starts_with("service/modules/") && from.ends_with(".controller.h")) ||
            (from.starts_with("service/features/") && from.ends_with(".transport.h"));
        requireFeatureRule(!structure.declaresRoutes || routeOwner, path, "routing macros declared outside a module controller or feature transport header");
        for (const auto& target : structure.includes) {
            const auto resolved = resolveInclude(path, target, graph.paths);
            if (!resolved) {
                requireFeatureRule(!isLayerReference(target.target), path, "service layer include target does not exist");
                continue;
            }
            auto& edges = graph.includes.at(from);
            if (std::find(edges.begin(), edges.end(), *resolved) == edges.end()) {
                edges.push_back(*resolved);
            }
        }
    }
    return graph;
}

bool isModulePath(std::string_view key) {
    return key.starts_with("service/modules/");
}

bool isFeaturePath(std::string_view key) {
    return key.starts_with("service/features/");
}

bool isRuntimePath(std::string_view key) {
    const auto separator = key.find_last_of('/');
    const auto filename = key.substr(separator == std::string_view::npos ? 0 : separator + 1);
    return filename.ends_with(".runtime.h") || filename.ends_with(".runtime.cpp");
}

bool isBusinessLogic(std::string_view key) {
    return key.ends_with(".service.h") || key.ends_with(".service.cpp") ||
        key.ends_with(".processor.h") || key.ends_with(".processor.cpp");
}

bool isImplementationPath(std::string_view key) {
    return isRuntimePath(key) || isBusinessLogic(key) || key.ends_with(".query.h") || key.ends_with(".query.cpp") || key.ends_with(".upload.h") || key.ends_with(".upload.cpp") || key.ends_with(".controller.h") ||
        key.ends_with(".transport.h") || key.ends_with(".transport.cpp");
}

std::string_view featureOwner(std::string_view key) {
    constexpr std::string_view prefix = "service/features/";
    if (!key.starts_with(prefix)) {
        return {};
    }
    const auto end = key.find('/', prefix.size());
    return key.substr(0, end);
}

// Subdomains share their parent's ownership; system/ groups independent modules.
std::string_view businessOwner(std::string_view key) {
    if (isModulePath(key)) {
        constexpr std::string_view system = "service/modules/system/";
        constexpr std::string_view modules = "service/modules/";
        return key.substr(0, key.find('/', key.starts_with(system) ? system.size() : modules.size()));
    }
    return featureOwner(key);
}

bool isTableContract(std::string_view key) {
    return isModulePath(key) && key.ends_with(".tables.entity.h");
}

using Dependencies = std::unordered_map<std::string, std::vector<std::string>>;

void requireAcyclic(const Dependencies& edges) {
    std::unordered_map<std::string, unsigned char> state;
    std::vector<std::string_view> path;
    const auto visit = [&](auto& self, const std::string& current) -> void {
        auto& mark = state[current];
        if (mark == 2) {
            return;
        }
        if (mark == 1) {
            std::string message = "dependency cycle: ";
            for (auto it = std::find(path.begin(), path.end(), current); it != path.end(); ++it) {
                message.append(*it).append(" -> ");
            }
            throw std::runtime_error(message + current);
        }
        mark = 1;
        path.emplace_back(current);
        if (const auto found = edges.find(current); found != edges.end()) {
            for (const auto& target : found->second) {
                self(self, target);
            }
        }
        path.pop_back();
        mark = 2;
    };
    for (const auto& [owner, imports] : edges) {
        visit(visit, owner);
    }
}

Dependencies businessDependencies(const Dependencies& includes) {
    Dependencies edges;
    for (const auto& [file, imports] : includes) {
        const auto owner = businessOwner(file);
        if (owner.empty()) {
            continue;
        }
        auto& targets = edges[std::string(owner)];
        for (const auto& path : imports) {
            const auto target = businessOwner(path);
            // Table contracts are checked leaves, not dependencies on their owner's business code.
            if (!target.empty() && target != owner && !isTableContract(path) && std::find(targets.begin(), targets.end(), target) == targets.end()) {
                targets.emplace_back(target);
            }
        }
    }
    return edges;
}

void testBusinessDependencies() {
    require(businessOwner("service/modules/device/history/history.service.cpp") == "service/modules/device", "nested module lost its owner");
    require(businessOwner("service/modules/system/auth/session/session.service.cpp") == "service/modules/system/auth", "system module lost its owner");
    const Dependencies includes{
        { "service/modules/system/a/session/session.service.cpp", { "service/modules/system/b/b.service.h" } },
        { "service/modules/system/b/b.service.cpp", { "service/modules/system/a/a.types.h" } },
        { "service/features/a/component/component.processor.h", { "service/features/a/a.types.h" } }
    };
    requireAcyclic(includes);
    try {
        requireAcyclic(businessDependencies(includes));
    } catch (const std::runtime_error& error) {
        require(std::string_view(error.what()).find("service/modules/system/b") != std::string_view::npos, "incorrect business cycle");
        return;
    }
    throw std::runtime_error("acyclic headers concealed a business dependency cycle");
}

std::optional<std::string_view> directIncludeViolation(std::string_view owner, std::string_view target) {
    if (target.starts_with("service/assembly/") && !owner.starts_with("service/assembly/") && owner != "service/server.cpp") {
        return "only the application entry and assembly may depend on assembly";
    }
    if (isTableContract(owner) && !businessOwner(target).empty()) {
        return "public table mapping depends on business code";
    }
    if ((target.ends_with(".internal.h") || target.ends_with(".query.h") || target.ends_with(".upload.h")) &&
        businessOwner(owner) != businessOwner(target)) {
        return "business domain includes another owner's internal header";
    }
    if (isFeaturePath(owner) && isModulePath(target)) {
        if (!target.ends_with(".entity.h") && !target.ends_with(".service.h")) {
            return "feature may only include module entity and service headers";
        }
    } else if (target.ends_with(".entity.h") && !isTableContract(target) && !businessOwner(target).empty() &&
               !businessOwner(owner).empty() && businessOwner(owner) != businessOwner(target)) {
        return "business domain includes another owner's private storage";
    }
    if (owner.ends_with(".controller.h") && target.ends_with(".entity.h")) {
        return "controller directly includes storage";
    }
    if (isModulePath(owner) && owner.ends_with(".controller.h") &&
        isModulePath(target) && businessOwner(owner) != businessOwner(target)) {
        return "module controller directly includes another module";
    }
    if (isFeaturePath(owner) && isRuntimePath(owner) && isFeaturePath(target) &&
        featureOwner(owner) != featureOwner(target) && isImplementationPath(target)) {
        return "feature runtime directly includes another feature's implementation";
    }
    if ((owner.ends_with(".transport.h") || owner.ends_with(".transport.cpp")) &&
        (isBusinessLogic(target) || isRuntimePath(target) || target.ends_with(".controller.h"))) {
        return "transport directly includes service, runtime or controller implementation";
    }
    if (isFeaturePath(owner) && target.starts_with("service/middleware/")) {
        return "feature directly includes request middleware";
    }
    return std::nullopt;
}

void testDirectIncludeBoundaryDetection() {
    for (const auto& [owner, target] : {
             std::pair{ "service/modules/alpha/alpha.service.cpp", "service/modules/beta/beta.entity.h" },
             std::pair{ "service/features/a/a.processor.h", "service/features/b/b.entity.h" },
             std::pair{ "service/features/a/a.processor.cpp", "service/modules/b/b.controller.h" },
             std::pair{ "service/features/a/a.processor.h", "service/modules/b/b.types.h" },
             std::pair{ "service/features/a/a.runtime.h", "service/modules/b/b.error.h" },
             std::pair{ "service/features/a/a.processor.cpp", "service/modules/b/b.service.cpp" },
             std::pair{ "service/features/a/a.transport.h", "service/modules/b/b.service.h" },
             std::pair{ "service/modules/alpha/alpha.controller.h", "service/modules/b/b.tables.entity.h" },
             std::pair{ "service/modules/alpha/alpha.tables.entity.h", "service/modules/alpha/alpha.service.h" },
             std::pair{ "service/modules/alpha/sub/sub.service.cpp", "service/modules/b/b.internal.h" },
             std::pair{ "service/modules/a/a.service.cpp", "service/modules/b/live/live.query.h" },
             std::pair{ "service/modules/a/a.service.cpp", "service/modules/b/firmware/firmware.upload.h" },
             std::pair{ "service/features/a/a.runtime.h", "service/assembly/workers.h" },
             std::pair{ "service/modules/alpha/alpha.controller.h", "service/modules/beta/beta.service.h" },
             std::pair{ "service/modules/alpha/alpha.controller.h", "service/modules/beta/beta.types.h" },
             std::pair{ "service/modules/system/alpha/alpha.controller.h", "service/modules/system/beta/beta.entity.h" },
             std::pair{ "service/features/alpha/alpha.runtime.h", "service/features/beta/beta.processor.h" },
             std::pair{ "service/features/alpha/alpha.runtime.cpp", "service/features/beta/socket/socket.transport.h" },
             std::pair{ "service/features/alpha/socket/socket.transport.h", "service/features/alpha/alpha.runtime.h" },
             std::pair{ "service/features/alpha/socket/socket.transport.cpp", "service/features/alpha/alpha.processor.h" },
             std::pair{ "service/features/alpha/alpha.types.h", "service/middleware/auth.h" } }) {
        require(directIncludeViolation(owner, target).has_value(), "direct include boundary violation was missed");
    }
    for (const auto& [owner, target] : {
             std::pair{ "service/modules/alpha/alpha.controller.h", "service/modules/alpha/alpha.service.h" },
             std::pair{ "service/modules/alpha/alpha.controller.h", "service/modules/alpha/sub/sub.service.h" },
             std::pair{ "service/modules/alpha/sub/sub.service.cpp", "service/modules/alpha/alpha.entity.h" },
             std::pair{ "service/modules/alpha/sub/sub.service.cpp", "service/modules/b/b.tables.entity.h" },
             std::pair{ "service/modules/system/alpha/alpha.controller.h", "service/modules/system/alpha/alpha.types.h" },
             std::pair{ "service/modules/alpha/alpha.service.h", "service/modules/beta/beta.service.h" },
             std::pair{ "service/features/a/a.processor.cpp", "service/modules/b/b.entity.h" },
             std::pair{ "service/features/a/a.processor.h", "service/modules/b/b.service.h" },
             std::pair{ "service/features/a/sub/sub.runtime.h", "service/modules/system/b/b.service.h" },
             std::pair{ "service/features/alpha/alpha.runtime.h", "service/features/alpha/socket/socket.transport.h" },
             std::pair{ "service/features/alpha/alpha.runtime.h", "service/features/beta/beta.protocol.h" },
             std::pair{ "service/features/alpha/socket/socket.transport.h", "service/features/alpha/alpha.protocol.h" } }) {
        require(!directIncludeViolation(owner, target), "allowed direct include was rejected");
    }
}

void requireTransitiveBoundaries(const Dependencies& includes) {
    for (const auto& [start, imports] : includes) {
        const bool module = isModulePath(start);
        const bool pureDefinition = start.ends_with(".entity.h") ||
            start.ends_with(".types.h") || start.ends_with(".config.h") ||
            start.ends_with(".protocol.h") || start.ends_with(".protocol.cpp");
        const bool service = isBusinessLogic(start);
        if (!module && (!isFeaturePath(start) || (!service && !pureDefinition))) {
            continue;
        }
        std::unordered_set<std::string_view> visited;
        std::vector<const std::vector<std::string>*> pending{ &imports };
        while (!pending.empty()) {
            const auto& targets = *pending.back();
            pending.pop_back();
            for (const auto& target : targets) {
                if (!visited.insert(target).second) {
                    continue;
                }
                if (module && isFeaturePath(target)) {
                    throw std::runtime_error("modules include graph reaches features: " + start + " -> " + target);
                }
                if (pureDefinition && isImplementationPath(target)) {
                    throw std::runtime_error("pure definition transitively includes I/O implementation: " + start + " -> " + target);
                }
                if (service && isRuntimePath(target)) {
                    throw std::runtime_error("service transitively includes runtime: " + start + " -> " + target);
                }
                if (const auto edge = includes.find(target); edge != includes.end()) {
                    pending.push_back(&edge->second);
                }
            }
        }
    }
}

void testLayerDependencies() {
    const Dependencies allowed{
        { "service/features/a/a.processor.cpp", { "service/modules/b/b.entity.h", "service/modules/b/b.service.h" } },
        { "service/modules/b/b.service.h", { "service/modules/b/b.types.h", "service/middleware/request_context.h" } }
    };
    requireTransitiveBoundaries(allowed);
    for (const auto& forbidden : {
             Dependencies{ { "service/modules/b/b.service.h", { "service/features/a/a.processor.h" } } },
             Dependencies{ { "service/modules/b/b.entity.h", { "service/common/shared.h" } },
                           { "service/common/shared.h", { "service/features/a/a.entity.h" } } },
             Dependencies{ { "service/features/a/a.types.h", { "service/modules/b/b.service.h" } } } }) {
        try {
            requireTransitiveBoundaries(forbidden);
        } catch (const std::runtime_error&) {
            continue;
        }
        throw std::runtime_error("forbidden layer dependency was missed");
    }
}

// Count production owners, not translation units. A common-to-common include
// alone is not evidence of reuse, nor are two subdirectories of one feature.
void requireSharedHeaders(const Dependencies& includes) {
    constexpr std::string_view prefix = "service/common/";
    std::unordered_map<std::string_view, std::unordered_set<std::string_view>> consumers;
    for (const auto& [file, imports] : includes) {
        if (file.starts_with(prefix)) {
            continue;
        }
        auto owner = businessOwner(file);
        if (owner.empty()) {
            constexpr std::string_view root = "service/";
            owner = file == "service/server.cpp" ? "service/assembly" : std::string_view(file).substr(0, file.find('/', root.size()));
        }
        for (const auto& target : imports) {
            if (target.starts_with(prefix)) {
                consumers[target].insert(owner);
            }
        }
    }
    for (const auto& [file, imports] : includes) {
        if (file.starts_with(prefix) && consumers[file].size() < 2) {
            throw std::runtime_error("common header needs two independent production consumers: " + file);
        }
    }
}

void testIncludeGraphBoundaries(const IncludeGraph& graph) {
    requireTransitiveBoundaries(graph.includes);
    requireSharedHeaders(graph.includes);
    for (const auto& [owner, imports] : graph.includes) {
        const bool infrastructure = owner.starts_with("service/common/") ||
            owner.starts_with("service/utils/") ||
            owner.starts_with("service/middleware/") ||
            owner.starts_with("service/config/");
        for (const auto& target : imports) {
            if (const auto violation = directIncludeViolation(owner, target)) {
                throw std::runtime_error(std::string(*violation) + ": " + owner + " -> " + target);
            }
            if (infrastructure) {
                requireFeatureRule(!isModulePath(target) && !isFeaturePath(target), graph.paths.at(owner), "shared infrastructure depends on business implementation");
            }
        }
    }

    requireAcyclic(graph.includes);
    requireAcyclic(businessDependencies(graph.includes));
}

std::string withoutEntityScriptDefinitions(const std::string& content) {
    // 实体可声明纯 Redis 映射文本；只排除完整 constexpr 原始字面量声明，
    // 客户端调用和其他包含命令的表达式仍保留在 I/O 边界检查中。
    std::string out;
    out.reserve(content.size());
    std::string_view view(content);
    std::size_t pos = 0;
    while (pos < view.size()) {
        const bool atBoundary = pos == 0 || !isIdentChar(view[pos - 1]);
        std::size_t cur = pos;
        if (atBoundary && (consumeWord(view, cur, "static") || consumeWord(view, cur, "inline"))) {
            const auto afterStorage = cur;
            skipSpaces(view, cur);
            if (cur > afterStorage && consumeWord(view, cur, "constexpr")) {
                const auto afterConstexpr = cur;
                skipSpaces(view, cur);
                if (cur > afterConstexpr && view.substr(cur).starts_with("std::string_view")) {
                    cur += 16;
                    const auto afterType = cur;
                    skipSpaces(view, cur);
                    if (cur > afterType && consumeIdent(view, cur)) {
                        skipSpaces(view, cur);
                        if (cur < view.size() && view[cur] == '=') {
                            ++cur;
                            skipSpaces(view, cur);
                            if (view.substr(cur).starts_with("R\"lua(")) {
                                const auto close = view.find(")lua\"", cur + 6);
                                if (close != std::string_view::npos) {
                                    cur = close + 5;
                                    skipSpaces(view, cur);
                                    if (cur < view.size() && view[cur] == ';') {
                                        out.push_back(' ');
                                        pos = cur + 1;
                                        continue;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        out.push_back(view[pos++]);
    }
    return out;
}

bool matchMemberCall(std::string_view text, std::size_t pos, std::initializer_list<std::string_view> names) {
    if (text[pos] == '.') {
        ++pos;
    } else if (pos + 1 < text.size() && text[pos] == '-' && text[pos + 1] == '>') {
        pos += 2;
    } else {
        return false;
    }
    skipSpaces(text, pos);
    for (const auto name : names) {
        std::size_t cur = pos;
        if (consumeWord(text, cur, name)) {
            skipSpaces(text, cur);
            if (cur < text.size() && text[cur] == '(') {
                return true;
            }
        }
    }
    return false;
}

bool hasDatabaseAccess(std::string_view content) {
    for (std::size_t i = 0; i < content.size(); ++i) {
        // A query in a signature or a data member does not access storage.
        // Detect construction at the call site, including calls on borrowed queries.
        if ((content[i] == '.' || content[i] == '-') &&
            matchMemberCall(content, i, { "db", "select", "from", "query_builder", "update_builder", "insert_builder", "delete_builder", "transaction" })) {
            return true;
        }
        if (i == 0 || !isIdentChar(content[i - 1])) {
            std::size_t cur = i;
            if (consumeWord(content, cur, "repository")) {
                skipSpaces(content, cur);
                if (cur < content.size() && content[cur] == '<') {
                    return true;
                }
            }
        }
    }
    return false;
}

bool hasHashAccess(std::string_view content) {
    for (std::size_t i = 0; i < content.size(); ++i) {
        if ((content[i] == '.' || content[i] == '-') &&
            matchMemberCall(content, i, { "hget", "hget_all", "hset", "hdel", "hkeys", "hexists" })) {
            return true;
        }
        if (content[i] == ':' && i + 1 < content.size() && content[i + 1] == ':') {
            std::size_t cur = i + 2;
            skipSpaces(content, cur);
            for (const std::string_view name : { std::string_view{ "setHash" }, std::string_view{ "getHash" }, std::string_view{ "eraseHash" } }) {
                std::size_t next = cur;
                if (consumeWord(content, next, name)) {
                    skipSpaces(content, next);
                    if (next < content.size() && content[next] == '(') {
                        return true;
                    }
                }
            }
        }
    }
    return false;
}

bool equalsIgnoreCase(std::string_view lhs, std::string_view rhs) {
    if (lhs.size() != rhs.size()) {
        return false;
    }
    for (std::size_t i = 0; i < lhs.size(); ++i) {
        if (std::toupper(static_cast<unsigned char>(lhs[i])) != std::toupper(static_cast<unsigned char>(rhs[i]))) {
            return false;
        }
    }
    return true;
}

bool hasRawHashAccess(std::string_view content) {
    static constexpr std::array<std::string_view, 14> commands{
        "HGET",
        "HGETALL",
        "HMGET",
        "HSET",
        "HSETNX",
        "HMSET",
        "HDEL",
        "HKEYS",
        "HVALS",
        "HEXISTS",
        "HLEN",
        "HSCAN",
        "HINCRBY",
        "HINCRBYFLOAT",
    };
    for (std::size_t i = 0; i < content.size(); ++i) {
        if (content[i] != '"' && content[i] != '\'') {
            continue;
        }
        const auto quote = content[i];
        const auto end = content.find(quote, i + 1);
        if (end == std::string_view::npos) {
            continue;
        }
        const auto token = content.substr(i + 1, end - (i + 1));
        for (const auto command : commands) {
            if (equalsIgnoreCase(token, command)) {
                return true;
            }
        }
    }
    return false;
}

bool hasRedisExecution(std::string_view content) {
    for (std::size_t i = 0; i < content.size(); ++i) {
        std::size_t cur = i;
        if (content[cur] == '.') {
            ++cur;
        } else if (cur + 1 < content.size() && content[cur] == '-' && content[cur + 1] == '>') {
            cur += 2;
        } else {
            continue;
        }
        skipSpaces(content, cur);
        {
            std::size_t tpl = cur;
            if (consumeWord(content, tpl, "template")) {
                const auto afterTpl = tpl;
                skipSpaces(content, tpl);
                if (tpl > afterTpl) {
                    cur = tpl;
                }
            }
        }
        {
            std::size_t cmd = cur;
            if (consumeWord(content, cmd, "command")) {
                skipSpaces(content, cmd);
                if (cmd < content.size() && content[cmd] == '<') {
                    ++cmd;
                    int depth = 1;
                    while (cmd < content.size() && depth > 0 && content[cmd] != ';' && content[cmd] != '(' && content[cmd] != ')') {
                        if (content[cmd] == '<') {
                            ++depth;
                        } else if (content[cmd] == '>') {
                            --depth;
                        }
                        ++cmd;
                    }
                    if (depth == 0) {
                        skipSpaces(content, cmd);
                    }
                }
                if (cmd < content.size() && content[cmd] == '(') {
                    return true;
                }
            }
        }
        for (const std::string_view name : { std::string_view{ "eval" }, std::string_view{ "eval_sha" }, std::string_view{ "eval_script" }, std::string_view{ "script_load" }, std::string_view{ "pipeline" } }) {
            std::size_t next = cur;
            if (consumeWord(content, next, name)) {
                skipSpaces(content, next);
                if (next < content.size() && content[next] == '(') {
                    return true;
                }
            }
        }
    }
    return false;
}

bool hasImplicitIdentityGeneration(std::string_view content) {
    for (std::size_t i = 0; i < content.size(); ++i) {
        if (i > 0 && isIdentChar(content[i - 1])) {
            continue;
        }
        for (const std::string_view fn : { std::string_view{ "nextUuid" }, std::string_view{ "nextUuidV7" }, std::string_view{ "nextMessageId" } }) {
            std::size_t cur = i;
            if (consumeWord(content, cur, fn)) {
                skipSpaces(content, cur);
                if (cur < content.size() && content[cur] == '(') {
                    return true;
                }
            }
        }
        std::size_t cur = i;
        if (consumeWord(content, cur, "runtime")) {
            skipSpaces(content, cur);
            if (cur + 1 < content.size() && content[cur] == ':' && content[cur + 1] == ':') {
                cur += 2;
                skipSpaces(content, cur);
                if (consumeWord(content, cur, "instanceId")) {
                    skipSpaces(content, cur);
                    if (cur < content.size() && content[cur] == '(') {
                        return true;
                    }
                }
            }
        }
    }
    return false;
}

bool hasEntityDeclaration(std::string_view content) {
    for (std::size_t i = 0; i < content.size(); ++i) {
        if (i > 0 && isIdentChar(content[i - 1])) {
            continue;
        }
        for (const std::string_view macro : { std::string_view{ "RUVIA_DB_ENTITY" }, std::string_view{ "RUVIA_REDIS_ENTITY" } }) {
            std::size_t cur = i;
            if (consumeWord(content, cur, macro)) {
                skipSpaces(content, cur);
                if (cur < content.size() && content[cur] == '(') {
                    ++cur;
                    skipSpaces(content, cur);
                    if (consumeIdent(content, cur)) {
                        return true;
                    }
                }
            }
        }
    }
    return false;
}

bool importsEntity(std::string_view owner, const std::vector<std::string>& imports) {
    return std::any_of(imports.begin(), imports.end(), [owner](std::string_view target) {
        return target.ends_with(".entity.h") && (businessOwner(owner) == businessOwner(target) || isTableContract(target) || (isFeaturePath(owner) && isModulePath(target)));
    });
}

void testStorageOwnership(const IncludeGraph& graph) {
    require(importsEntity("service/features/a/a.processor.cpp", { "service/modules/b/b.entity.h" }), "feature cannot reuse a module mapping");
    require(importsEntity("service/modules/a/sub/sub.service.cpp", { "service/modules/a/a.entity.h" }), "subdomain cannot reuse an owner mapping");
    require(!importsEntity("service/features/a/a.processor.cpp", { "service/modules/b/b.service.h" }), "module service mistaken for an entity mapping");
    require(!hasDatabaseAccess("ruvia::db_query visible(); struct Scope { ruvia::db_query rows; };"), "query declarations mistaken for storage access");
    require(hasDatabaseAccess("void build(ruvia::db_query& q) { q.select(columns); }"), "storage check misses a borrowed query");
    require(hasDatabaseAccess("db(c).repository<Row>()"), "storage check misses repository access");
    require(hasRawHashAccess("redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])"), "storage ownership check misses Lua Hash writes");
    require(hasRawHashAccess("command(redis, {\"hgetall\", key})"), "storage ownership check misses raw Hash reads");
    require(!hasRawHashAccess("redis.call('GET', KEYS[1]); redis.call('XACK', KEYS[2], ARGV[1])"), "storage ownership check mistakes lock and queue commands for Hash records");
    const std::string scriptDefinition =
        "static constexpr std::string_view bindScript = R\"lua(\n"
        "redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])\n)lua\";";
    require(!hasRawHashAccess(withoutEntityScriptDefinitions(scriptDefinition)), "pure constexpr entity mapping was mistaken for Redis I/O");
    for (const auto* execution : { "redis.command({\"HSET\", key, field, value});",
                                   "return redis . eval(bindScript, keys, args);",
                                   "return redis.eval_script(script, keys, args);",
                                   "batch.eval_sha(sha, keys, args);",
                                   "redis.template command<std::vector<std::string>>(args);",
                                   "auto request = redis->pipeline();" }) {
        require(hasRedisExecution(withoutEntityScriptDefinitions(scriptDefinition + execution)), "entity mapping allowance hides a Redis client execution");
    }
    for (const auto* expression : { "const auto script = R\"lua(redis.call('HSET', KEYS[1], ARGV[1], ARGV[2]))lua\";",
                                    "return R\"lua(redis.call('HGET', KEYS[1], ARGV[1]))lua\";",
                                    "command(redis, {\"HSET\", key, field, value});" }) {
        require(hasRawHashAccess(withoutEntityScriptDefinitions(expression)), "entity mapping allowance hides a non-declarative Hash operation");
    }
    require(hasImplicitIdentityGeneration("message::nextMessageId ()"), "identity boundary check misses a message UUID call");
    require(hasImplicitIdentityGeneration("service::common::nextUuidV7()"), "identity boundary check misses a direct UUID call");
    require(!hasImplicitIdentityGeneration("uuidBytes(messageId, bytes)"), "identity boundary check rejects pure UUID conversion");
    require(hasImplicitIdentityGeneration("service::runtime::instanceId()"), "identity boundary check misses implicit process state");
    for (const auto& path : graph.files) {
        const auto key = pathKey(path);
        const bool common = key.starts_with("service/common/");
        if (!isModulePath(key) && !isFeaturePath(key) && !common && !key.starts_with("service/middleware/")) {
            continue;
        }
        const auto content = source(key);
        if (common) {
            requireFeatureRule(!hasImplicitIdentityGeneration(content), path, "common contract implicitly reads or generates a runtime identity");
            for (const auto name : { "co_await", "task_group", "enable_shared_from_this", "worker_pool", "worker_timer", "stop_source" }) {
                requireFeatureRule(!containsWord(content, name), path, "common contract owns runtime state or executes I/O");
            }
            for (const auto name : { "decodeMqttReport", "orderedDerivedPoints", "validateDeviceParameterDefinitions", "deviceParameterValueMatches" }) {
                requireFeatureRule(!containsWord(content, name), path, "common contract implements protocol or business rules");
            }
        }
        if (isModulePath(key)) {
            requireFeatureRule(!containsWord(content, "stream_sse") && !containsWord(content, "withLiveSubscription"), path, "module bypasses the shared SSE stream");
            if (key.ends_with(".controller.h")) {
                for (const auto name : { "LiveCollection", "LiveSubscription", "ChangeSet" }) {
                    requireFeatureRule(!containsWord(content, name), path, "controller owns live query state");
                }
            }
            for (std::size_t i = 0; i < content.size(); ++i) {
                if (content[i] == '.' || content[i] == '-') {
                    if (matchMemberCall(content, i, { "post" })) {
                        const auto start = content.rfind(';', i);
                        const auto statement = std::string_view(content).substr(start + 1, i - start - 1);
                        requireFeatureRule(statement.find('=') != std::string_view::npos, path, "module discards Worker admission result");
                    }
                }
            }
        }
        const bool isEntity = key.ends_with(".entity.h");
        const bool isPureDefinition = isEntity || key.ends_with(".types.h") ||
            key.ends_with(".config.h") ||
            key.ends_with(".protocol.h") || key.ends_with(".protocol.cpp");
        if (isPureDefinition) {
            requireFeatureRule(!hasImplicitIdentityGeneration(content), path, "pure definition implicitly generates a runtime identity");
            requireFeatureRule(content.find("co_await") == std::string::npos, path, "pure definition or protocol performs asynchronous I/O");
        }
        if (isEntity) {
            requireFeatureRule(!hasRedisExecution(content), path, "storage entity executes Redis I/O instead of declaring its mapping");
        }
        requireFeatureRule(isEntity || !hasEntityDeclaration(content), path, "storage entity declared outside its entity file");
        const auto hashOperationContent = isEntity ? withoutEntityScriptDefinitions(content) : content;
        if (hasDatabaseAccess(content) || hasHashAccess(content) ||
            hasRawHashAccess(hashOperationContent)) {
            requireFeatureRule(isBusinessLogic(key), path, "database or persistent Redis Hash operation outside a module service or feature processor");
            const auto entityPath = path.parent_path() /
                (path.parent_path().filename().string() + ".entity.h");
            requireFeatureRule(std::filesystem::is_regular_file(entityPath) || importsEntity(key, graph.includes.at(key)), path, "database service has no owning or imported entity file");
        }
    }
}

void testLifecycleOrder() {
    service::observability::RuntimeDiagnostics metrics;
    service::assembly::ComponentLifecycle runtime(metrics);
    std::vector<std::string> calls;
    runtime.add({ .name = "database", .start = [&] {
                     calls.emplace_back("start-database");
                 },
                  .stop = [&] {
                      calls.emplace_back("stop-database");
                  } });
    runtime.add({ .name = "consumer", .dependencies = { "database" }, .start = [&] {
                     calls.emplace_back("start-consumer");
                 },
                  .stop = [&] {
                      calls.emplace_back("stop-consumer");
                  } });
    runtime.start();
    require(metrics.areComponentsReady(), "runtime did not become ready");
    runtime.stop();
    const std::vector<std::string> expected{ "start-database", "start-consumer", "stop-consumer", "stop-database" };
    require(calls == expected, "runtime lifecycle order is incorrect");
}

void testLifecycleSealing() {
    service::observability::RuntimeDiagnostics metrics;
    service::assembly::ComponentLifecycle lifecycle(metrics);
    int stopped = 0;
    const auto rejectLateRegistration = [&] {
        try {
            lifecycle.add({ .name = "late", .start = [] {
                           },
                            .stop = [] {
                            } });
        } catch (const std::logic_error&) {
            return;
        }
        throw std::runtime_error("registration reopened after start");
    };
    lifecycle.add({ .name = "first", .start = rejectLateRegistration, .stop = [&] {
                       ++stopped;
                       lifecycle.stop();
                   } });
    lifecycle.start();
    rejectLateRegistration();
    lifecycle.stop();
    lifecycle.stop();
    rejectLateRegistration();
    require(stopped == 1, "shutdown must release each component exactly once");

    service::assembly::ComponentLifecycle interrupted(metrics);
    interrupted.add({ .name = "interrupt", .start = [&] {
                         interrupted.stop();
                     },
                      .stop = [&] {
                          ++stopped;
                      } });
    bool cancelled = false;
    try {
        interrupted.start();
    } catch (const std::runtime_error&) {
        cancelled = true;
    }
    require(cancelled && stopped == 2, "stop during startup did not roll back the admitted component");
}

void testLifecycleRollback() {
    service::observability::RuntimeDiagnostics metrics;
    service::assembly::ComponentLifecycle runtime(metrics);
    bool stopped = false;
    runtime.add({ .name = "first", .start = [] {
                 },
                  .stop = [&] {
                      stopped = true;
                  } });
    runtime.add({ .name = "broken", .dependencies = { "first" }, .start = [] {
                     throw std::runtime_error("expected");
                 },
                  .stop = [] {
                  } });
    try {
        runtime.start();
        require(false, "runtime accepted a failed component");
    } catch (const std::runtime_error&) {
    }
    require(stopped, "runtime did not roll back started components");
    require(!metrics.areComponentsReady(), "failed runtime reported ready");
}

void testMessageEnvelope() {
    service::message::ProtocolTask task;
    task.messageId = "event-1";
    task.groupKey = "group-1";
    task.protocol = "Modbus";
    task.transport = "TCP";
    task.kind = "command";
    task.linkId = "link-1";
    task.connectionId = "connection-1";
    task.payload = "01";
    const auto fields = service::message::protocolTaskFields(task);
    const auto field = [&](std::string_view name) {
        for (const auto& item : fields) {
            if (item.name == name) {
                return item.value;
            }
        }
        return std::string{};
    };
    require(field("event_id") == task.messageId, "message envelope has no event id");
    require(field("schema_version") == "2", "message envelope has no schema version");
    require(field("event_type") == "protocol.task", "message envelope has no event type");
}

void testOperationalAlerts() {
    service::observability::RuntimeDiagnostics metrics;
    metrics.setComponentStatus("outbox", service::observability::ComponentState::Ready);
    require(metrics.setAlertState("outbox_dead_lettered", true, "value=1, threshold=1"), "activating an alert did not report a transition");
    require(metrics.healthJson().find("\"status\":\"degraded\"") != std::string::npos, "active operational alert does not degrade health status");
    require(metrics.prometheus().find("iot_engine_alert_active{alert=\"outbox_dead_lettered\"} 1") != std::string::npos, "active operational alert is missing from metrics");
    require(metrics.setAlertState("outbox_dead_lettered", false, "value=0, threshold=1"), "clearing an alert did not report a transition");
    require(metrics.healthJson().find("\"status\":\"ready\"") != std::string::npos, "cleared operational alert did not restore health status");
}

} // namespace

int main() {
    try {
        testServiceTopLevelLayout();
        testModuleExecutorDetection();
        testBusinessFileLayout();
        testCommonFileLayout();
        testSourceStructureDetection();
        testIncludeResolution();
        testDirectIncludeBoundaryDetection();
        testBusinessDependencies();
        testLayerDependencies();
        const auto graph = buildIncludeGraph();
        testIncludeGraphBoundaries(graph);
        testStorageOwnership(graph);
        testLifecycleOrder();
        testLifecycleSealing();
        testLifecycleRollback();
        testMessageEnvelope();
        testOperationalAlerts();
        std::cout << "architecture tests passed\n";
        return EXIT_SUCCESS;
    } catch (const std::exception& error) {
        std::cerr << "architecture test failed: " << error.what() << '\n';
        return EXIT_FAILURE;
    }
}
