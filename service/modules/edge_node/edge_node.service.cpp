#include "service/modules/edge_node/edge_node.service.h"

#include <ruvia/decimal_text.h>

namespace service::edge_node {

FirmwareUpload::StagedFileLock::StagedFileLock(const std::filesystem::path& path, bool create) : path_(path), created_(create) {
#ifdef _WIN32
    handle_ = CreateFileW(path.c_str(), GENERIC_READ | GENERIC_WRITE, FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr, create ? CREATE_NEW : OPEN_EXISTING, FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
    if (handle_ == INVALID_HANDLE_VALUE) {
        const auto error = GetLastError();
        if (!create && (error == ERROR_FILE_NOT_FOUND || error == ERROR_SHARING_VIOLATION || error == ERROR_ACCESS_DENIED)) {
            return;
        }
        throw std::system_error(error, std::system_category(), "open staged upload");
    }
    BY_HANDLE_FILE_INFORMATION info{};
    if (!GetFileInformationByHandle(handle_, &info) || (info.dwFileAttributes & (FILE_ATTRIBUTE_REPARSE_POINT | FILE_ATTRIBUTE_DIRECTORY))) {
        CloseHandle(handle_);
        handle_ = INVALID_HANDLE_VALUE;
        return;
    }
    // Reserve a byte beyond all supported upload sizes; regular writes use another handle.
    overlap_.Offset = 0xfffffffe;
    overlap_.OffsetHigh = 0xffffffff;
    locked_ = LockFileEx(handle_, LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &overlap_) != 0;
#else
    descriptor_ = ::open(path.c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW | (create ? O_CREAT | O_EXCL : 0), 0600);
    if (descriptor_ < 0) {
        if (!create && (errno == ENOENT || errno == ELOOP)) {
            return;
        }
        throw std::system_error(errno, std::generic_category(), "open staged upload");
    }
    struct stat status{};
    locked_ = ::fstat(descriptor_, &status) == 0 && S_ISREG(status.st_mode) && ::flock(descriptor_, LOCK_EX | LOCK_NB) == 0;
#endif
    if (create && !locked_) {
        release();
        std::error_code ignored;
        std::filesystem::remove(path_, ignored);
        throw std::runtime_error("Cannot lock staged upload");
    }
}

FirmwareUpload::StagedFileLock::~StagedFileLock() {
    if (created_ && locked_) {
        std::error_code ignored;
        std::filesystem::remove(path_, ignored);
    }
    release();
}

void FirmwareUpload::StagedFileLock::release() noexcept {
#ifdef _WIN32
    if (handle_ != INVALID_HANDLE_VALUE) {
        CloseHandle(handle_);
        handle_ = INVALID_HANDLE_VALUE;
    }
#else
    if (descriptor_ >= 0) {
        ::close(descriptor_);
        descriptor_ = -1;
    }
#endif
    locked_ = false;
}

FirmwareUpload::DirectoryLock::DirectoryLock(const std::filesystem::path& directory, Mode mode) {
    const auto path = directory / ".upload-recovery.lock";
#ifdef _WIN32
    handle_ = CreateFileW(path.c_str(), GENERIC_READ | GENERIC_WRITE, FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr, OPEN_ALWAYS, FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
    if (handle_ == INVALID_HANDLE_VALUE) {
        throw std::system_error(GetLastError(), std::system_category(), "open upload directory lock");
    }
    BY_HANDLE_FILE_INFORMATION info{};
    if (!GetFileInformationByHandle(handle_, &info) || (info.dwFileAttributes & (FILE_ATTRIBUTE_REPARSE_POINT | FILE_ATTRIBUTE_DIRECTORY))) {
        release();
        throw std::runtime_error("Upload directory lock is not a regular file");
    }
    OVERLAPPED overlap{};
    const DWORD flags = mode == Mode::ExclusiveTry ? LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY : 0;
    if (LockFileEx(handle_, flags, 0, 1, 0, &overlap)) {
        locked_ = true;
        return;
    }
    const auto error = GetLastError();
    release();
    if (mode == Mode::ExclusiveTry && error == ERROR_LOCK_VIOLATION) {
        return;
    }
    throw std::system_error(error, std::system_category(), "lock upload directory");
#else
    descriptor_ = ::open(path.c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW | O_CREAT, 0600);
    if (descriptor_ < 0) {
        throw std::system_error(errno, std::generic_category(), "open upload directory lock");
    }
    struct stat status{};
    if (::fstat(descriptor_, &status) != 0 || !S_ISREG(status.st_mode)) {
        release();
        throw std::runtime_error("Upload directory lock is not a regular file");
    }
    const int operation = mode == Mode::ExclusiveTry ? LOCK_EX | LOCK_NB : LOCK_SH;
    int result{};
    do {
        result = ::flock(descriptor_, operation);
    } while (result != 0 && errno == EINTR);
    if (result == 0) {
        locked_ = true;
        return;
    }
    const auto error = errno;
    release();
    if (mode == Mode::ExclusiveTry && error == EWOULDBLOCK) {
        return;
    }
    throw std::system_error(error, std::generic_category(), "lock upload directory");
#endif
}

FirmwareUpload::DirectoryLock::~DirectoryLock() {
    release();
}

void FirmwareUpload::DirectoryLock::release() noexcept {
#ifdef _WIN32
    if (handle_ != INVALID_HANDLE_VALUE) {
        CloseHandle(handle_);
        handle_ = INVALID_HANDLE_VALUE;
    }
#else
    if (descriptor_ >= 0) {
        ::close(descriptor_);
        descriptor_ = -1;
    }
#endif
}

std::optional<std::size_t> FirmwareUpload::recoverAbandoned(const std::filesystem::path& directory) {
    std::error_code error;
    if (!std::filesystem::exists(directory, error)) {
        if (error) {
            throw std::filesystem::filesystem_error("inspect upload directory", directory, error);
        }
        return std::size_t{ 0 };
    }
    DirectoryLock directoryClaim(directory, DirectoryLock::Mode::ExclusiveTry);
    if (!directoryClaim.locked()) {
        return std::nullopt;
    }
    std::size_t removed{};
    for (const auto& entry : std::filesystem::directory_iterator(directory)) {
        const auto path = entry.path();
        if (path.extension() != ".upload" || !ruvia::uuid::try_parse(path.stem().string())) {
            continue;
        }
        const auto status = entry.symlink_status(error);
        if (error == std::errc::no_such_file_or_directory) {
            error.clear();
            continue;
        }
        if (error) {
            throw std::filesystem::filesystem_error("inspect staged upload", path, error);
        }
        if (!std::filesystem::is_regular_file(status)) {
            continue;
        }
        StagedFileLock claim(path, false);
        if (!claim.locked()) {
            continue;
        }
        if (std::filesystem::remove(path, error)) {
            ++removed;
        } else if (error && error != std::errc::no_such_file_or_directory) {
            throw std::filesystem::filesystem_error("remove abandoned upload", path, error);
        }
    }
    return removed;
}

FirmwareUpload::FirmwareUpload(std::string id, std::filesystem::path directory, std::uint64_t size)
    : id(std::move(id)), path(std::move(directory) / (this->id + ".upload")), size(size) {
    if (size == 0 || size > kMaxBytes) {
        throw std::invalid_argument("Invalid upload size");
    }
    // 并发上传共享目录锁互不阻塞；恢复扫描持排他锁时等待其结束，而不是失败。
    DirectoryLock directoryClaim(path.parent_path(), DirectoryLock::Mode::SharedWait);
    fileLock_ = std::make_unique<StagedFileLock>(path, true);
    output_.open(path, std::ios::binary | std::ios::trunc);
    if (!output_) {
        throw std::runtime_error("Cannot create upload file");
    }
}

FirmwareUpload::~FirmwareUpload() {
    output_.close();
    std::error_code ignored;
    std::filesystem::remove(path, ignored);
}

void FirmwareUpload::appendBytes(std::string_view bytes) {
    if (finished_ || bytes.empty() || bytes.size() > kChunkBytes || bytes.size() > size - received) {
        throw std::invalid_argument("Upload exceeds declared size");
    }
    output_.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    if (!output_) {
        throw std::runtime_error("Cannot persist upload chunk");
    }
    try {
        digest_.update(bytes);
    } catch (const std::runtime_error&) {
        throw std::runtime_error("Cannot persist upload chunk");
    }
    received += bytes.size();
}

std::string FirmwareUpload::finish() {
    if (received != size) {
        throw std::invalid_argument("Upload is incomplete");
    }
    if (finished_) {
        return hash_;
    }
    output_.flush();
    if (!output_) {
        throw std::runtime_error("Cannot flush upload file");
    }
    output_.close();
    try {
        hash_ = ruvia::encode_lower_hex(digest_.finish());
    } catch (const std::runtime_error&) {
        throw std::runtime_error("Cannot finish upload digest");
    }
    finished_ = true;
    return hash_;
}

namespace {

const service::middleware::AuthPort& debugAuth(ruvia::upgraded_context& context) {
    const auto& auth = service::middleware::authPort(context);
    if (!auth.verifyUpgradedAccessToken || !auth.verifyUpgradedSession) {
        service::common::fail(service::common::kServerErrorCode, "认证能力未装配", 500);
    }
    return auth;
}

service::middleware::AccessTokenCheck debugPrincipal(ruvia::upgraded_context& context, std::string_view token) {
    auto principal = debugAuth(context).verifyUpgradedAccessToken(context, token);
    if (principal.state != service::middleware::AccessTokenState::valid) {
        const bool expired = principal.state == service::middleware::AccessTokenState::expired;
        throw debug::EventError(expired ? 11005 : 11006, expired ? "登录已过期" : "登录令牌无效");
    }
    return principal;
}

} // namespace

ruvia::task<debug::EventResult> EdgeService::authenticateDebugConnection(debug::EventContext& c, const DebugAuthenticationBody& body) {
    const auto revision = c.identity.revision;
    const auto token = body.get<"token">().view();
    auto principal = debugPrincipal(c.connection, token);
    const auto& auth = debugAuth(c.connection);
    co_await auth.verifyUpgradedSession(c.connection, principal);
    c.userId = std::move(principal.userId);
    (void)co_await auth.currentUserSnapshot(c);
    if (c.stop.stop_requested() || c.identity.revision != revision) {
        throw debug::EventError(10002, "认证操作已取消或会话已变更");
    }
    c.identity.accessToken.assign(token);
    ++c.identity.revision;
    co_return debug::EventResult{ "null", {}, true };
}

ruvia::task<debug::EventResult> EdgeService::openSerial(debug::EventContext& c, const NodeSerialOpenInput& body) {
    if (c.resources.size() >= 8) {
        throw debug::EventError(17021, "当前连接的调试会话过多");
    }
    co_await requireNodeAccess(c, body.get<"id">().view(), "control");
    const auto session = std::make_shared<debug::SerialSession>(service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()), c.userId, std::string(body.get<"id">().view()), c.identity.connectionId);
    const auto key = "serial:" + session->id;
    c.resources.emplace(key, session);
    c.bindLifetime(session->lifetime);
    std::exception_ptr failure;
    try {
        co_await requireNodeCapability(c, session->node, "serialDebug", "串口调试");
        const std::string path(body.get<"path">().view());
        if (!path.starts_with("/dev/") || path.find_first_of("\r\n") != std::string::npos) {
            service::common::fail(17021, "串口路径无效", 400);
        }
        auto portBuilder = db(c).template repository<entities::EdgeNodeSerialEntity>().query_builder();
        portBuilder.select({ entities::EdgeNodeSerialEntity::column<"available">().select() }).where(ruvia::db_expr::column(entities::EdgeNodeSerialEntity::column_name<"node_id">()) == ruvia::db_expr::value(session->node).cast(Type::uuid)).and_where(ruvia::db_expr::column(entities::EdgeNodeSerialEntity::column_name<"path">()) == path);
        if (!(co_await portBuilder.get_scalar<bool>()).value_or(false)) {
            service::common::fail(17008, "节点串口不存在或不可用", 409);
        }
        const auto result = co_await serialOperation(c, session->node, session->id, session->connection, "serial-open", [&path](service::message::serial_debug::Request& request) {
            request.set<"path">(path);
        });
        const auto parsed = [&c, &result] {
            try {
                return std::move(ruvia::parse_json<service::message::serial_debug::OpenReply>(result)).value();
            } catch (const std::invalid_argument&) {
                service::common::fail(17029, "串口会话响应无效", 502);
            }
        }();
        if (parsed.get<"id">().view() != session->id) {
            service::common::fail(17029, "串口会话响应无效", 502);
        }
        if (c.stop.stop_requested()) {
            throw debug::EventError(17021, "串口打开已取消");
        }
        co_return debug::EventResult{ result };
    } catch (...) {
        failure = std::current_exception();
    }
    session->lifetime.request_stop();
    c.stop = {};
    co_await releaseResource(c, key, *session);
    std::rethrow_exception(failure);
}

ruvia::task<debug::EventResult> EdgeService::sendSerialCommand(debug::EventContext& c, const NodeSerialCommandInput& body) {
    const auto payload = std::move(ruvia::json_value::parse(c.request.data)).value();
    const auto command = payload.get<ruvia::json_value>("command").take_value();
    if (!command || command->view().size() > 4096) {
        throw debug::EventError(10001, "串口指令过大");
    }
    const auto session = serialSession(c, body.get<"id">().view(), body.get<"sessionId">().view());
    c.bindLifetime(session->lifetime);
    (void)co_await serialOperation(c, session->node, session->id, session->connection, "serial-command", [&command](service::message::serial_debug::Request& request) {
        request.set<"command">(*command);
    });
    co_return debug::EventResult{};
}

ruvia::task<debug::EventResult> EdgeService::serialEvents(debug::EventContext& c, const NodeSerialSessionInput& body) {
    const auto session = serialSession(c, body.get<"id">().view(), body.get<"sessionId">().view());
    c.bindLifetime(session->lifetime);
    if (!c.state.has_value()) {
        c.state.emplace<std::int64_t>(0);
    }
    auto& cursor = std::any_cast<std::int64_t&>(c.state);
    const auto after = cursor;
    const auto result = co_await serialOperation(c, session->node, session->id, session->connection, "serial-events", [after](service::message::serial_debug::Request& request) {
        request.set<"after">(after);
    });
    const auto parsed = [&c, &result] {
        try {
            return std::move(ruvia::parse_json<service::message::serial_debug::EventsReply>(result)).value();
        } catch (const std::invalid_argument&) {
            service::common::fail(17029, "串口事件响应无效", 502);
        }
    }();
    if (parsed.get<"cursor">() < cursor) {
        service::common::fail(17029, "串口事件响应无效", 502);
    }
    cursor = parsed.get<"cursor">();
    co_return debug::EventResult{ result, service::message::serial_debug::eventTopic(c.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, session->node, session->id), false, session->lifetime.token() };
}

ruvia::task<debug::EventResult> EdgeService::closeSerial(debug::EventContext& c, const NodeSerialSessionInput& body) {
    const auto key = "serial:" + std::string(body.get<"sessionId">().view());
    if (!c.resources.contains(key)) {
        co_return debug::EventResult{};
    }
    const auto session = serialSession(c, body.get<"id">().view(), body.get<"sessionId">().view());
    session->lifetime.request_stop();
    co_await session->close(c);
    c.resources.erase(key);
    co_return debug::EventResult{};
}

ruvia::task<debug::EventResult> EdgeService::openTerminal(debug::EventContext& c, const TerminalOpenInput& body) {
    if (c.resources.size() >= 8) {
        throw debug::EventError(17018, "当前连接的调试会话过多");
    }
    co_await requireNodeAccess(c, body.get<"id">().view(), "control");
    const auto session = std::make_shared<debug::TerminalSession>(service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()), c.userId, std::string(body.get<"id">().view()), c.identity.connectionId, static_cast<unsigned>(body.get<"columns">()), static_cast<unsigned>(body.get<"rows">()));
    const auto key = "terminal:" + session->id;
    c.resources.emplace(key, session);
    c.bindLifetime(session->lifetime);
    std::exception_ptr failure;
    try {
        auto queryBuilder = db(c).template repository<entities::EdgeNodeEntity>().query_builder();
        queryBuilder.select({ entities::EdgeNodeEntity::column<"enrollment_status">().select(), { "capability", booleanText(ruvia::pg_expr::json_get_text(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"capability">()), "terminal")) } }).where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(session->node).cast(Type::uuid));
        const auto node = co_await queryBuilder.get_first<entities::NodeCapability>();
        if (!node) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        if (node->get<"enrollment_status">() != "approved" || !node->get<"capability">()) {
            service::common::fail(17022, "节点未检测到 ttyd", 409);
        }
        if (!co_await redis(c).get(service::message::edge::sessionKey(session->node))) {
            service::common::fail(17019, "节点当前离线", 409);
        }
        const auto reply = co_await terminalOperation(c, session->node, session->id, session->connection, "terminal-open", [&session](service::message::terminal::Request& request) {
            request.set<"columns">(session->columns).set<"rows">(session->rows);
        });
        const auto parsed = [&c, &reply] {
            try {
                return std::move(ruvia::parse_json<service::message::terminal::OpenReply>(reply)).value();
            } catch (const std::invalid_argument&) {
                throw debug::EventError(17018, "终端打开已取消或响应无效");
            }
        }();
        if (c.stop.stop_requested() || parsed.template get<"id">().view() != session->id) {
            throw debug::EventError(17018, "终端打开已取消或响应无效");
        }
        co_return debug::EventResult{ "{\"id\":" + service::utils::jsonQuoted(session->id) + "}" };
    } catch (...) {
        failure = std::current_exception();
    }
    session->lifetime.request_stop();
    c.stop = {};
    co_await releaseResource(c, key, *session);
    std::rethrow_exception(failure);
}

ruvia::task<debug::EventResult> EdgeService::terminalEvents(debug::EventContext& c, const TerminalSessionInput& body) {
    const auto session = terminalSession(c, body);
    if (!c.state.has_value()) {
        if (!session->outputSubscription.expired()) {
            throw debug::EventError(kTerminalConflictErrorCode, "终端已有输出订阅");
        }
        const auto subscription = std::make_shared<std::string>(c.request.id);
        session->outputSubscription = subscription;
        c.state = debug::TerminalOutputCursor{ subscription };
    }
    auto& cursor = std::any_cast<debug::TerminalOutputCursor&>(c.state);
    const auto reply = co_await terminalOperation(c, session->node, session->id, session->connection, "terminal-events", [&cursor](service::message::terminal::Request& request) {
        request.set<"after">(cursor.sequence).set<"ready">(cursor.ready).set<"closed">(cursor.closed);
    });
    const auto parsed = [&c, &reply] {
        try {
            return std::move(ruvia::parse_json<service::message::terminal::EventsReply>(reply)).value();
        } catch (const std::invalid_argument&) {
            throw debug::EventError(17018, "终端输出响应无效");
        }
    }();

    for (const auto& event : parsed.get<"events">()) {
        const auto kind = event.get<"kind">().view();
        if (kind == "ready") {
            cursor.ready = true;
        } else if (kind == "close") {
            cursor.closed = true;
        } else if (kind == "data" && event.get<"sequence">()) {
            cursor.sequence = std::max(cursor.sequence, *event.get<"sequence">());
        }
    }
    co_return debug::EventResult{ reply, service::message::terminal::terminalEventTopic(c.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, session->node, session->id), false, session->lifetime.token(), parsed.get<"more">(), true };
}

ruvia::task<debug::EventResult> EdgeService::writeTerminal(debug::EventContext& c, const TerminalWriteInput& body) {
    const auto session = terminalSession(c, body);
    if (session->writing) {
        throw debug::EventError(kTerminalConflictErrorCode, "上一笔终端输入尚未确认");
    }
    session->writing = true;
    std::exception_ptr failure;
    try {
        co_await writeTerminalInput(c, *session, body.get<"content">().view());
    } catch (...) {
        failure = std::current_exception();
    }
    session->writing = false;
    if (failure) {
        session->lifetime.request_stop();
        c.stop = {};
        co_await releaseResource(c, "terminal:" + session->id, *session);
        std::rethrow_exception(failure);
    }
    co_return debug::EventResult{};
}

ruvia::task<debug::EventResult> EdgeService::resizeTerminal(debug::EventContext& c, const TerminalResizeInput& body) {
    const auto session = terminalSession(c, body);
    session->columns = static_cast<unsigned>(body.get<"columns">());
    session->rows = static_cast<unsigned>(body.get<"rows">());
    (void)co_await terminalOperation(c, session->node, session->id, session->connection, "terminal-resize", [&session](service::message::terminal::Request& request) {
        request.set<"columns">(session->columns).set<"rows">(session->rows);
    });
    co_return debug::EventResult{};
}

ruvia::task<debug::EventResult> EdgeService::keepTerminalAlive(debug::EventContext& c, const TerminalSessionInput& body) {
    const auto session = terminalSession(c, body);
    (void)co_await terminalOperation(c, session->node, session->id, session->connection, "terminal-keepalive", [&session](service::message::terminal::Request& request) {
        request.set<"columns">(session->columns).set<"rows">(session->rows);
    });
    co_return debug::EventResult{};
}

ruvia::task<debug::EventResult> EdgeService::acknowledgeTerminalOutput(debug::EventContext& c, const TerminalAckInput& body) {
    const auto session = terminalSession(c, body);
    (void)co_await terminalOperation(c, session->node, session->id, session->connection, "terminal-output-ack", [&body](service::message::terminal::Request& request) {
        request.set<"sequence">(body.get<"sequence">());
    });
    co_return debug::EventResult{};
}

ruvia::task<debug::EventResult> EdgeService::closeTerminal(debug::EventContext& c, const TerminalSessionInput& body) {
    const auto key = "terminal:" + std::string(body.get<"sessionId">().view());
    if (!c.resources.contains(key)) {
        co_return debug::EventResult{};
    }
    const auto session = terminalSession(c, body);
    session->lifetime.request_stop();
    c.stop = {};
    co_await session->close(c);
    c.resources.erase(key);
    co_return debug::EventResult{};
}

std::int64_t EdgeService::resolveLogsLimit(const LogsQuery& query) noexcept {
    return query.optional<"limit">().value_or(kDefaultLogsLimit);
}

ruvia::task<void> EdgeService::writeTerminalInput(debug::EventContext& c, debug::TerminalSession& session, std::string_view encoded) {
    std::string bytes;
    try {
        bytes = service::utils::decode_base64(encoded, 16384);
    } catch (const service::utils::base64_decode_error&) {
        service::common::fail(17018, "终端输入编码无效", 400);
    }
    for (std::size_t offset = 0; offset < bytes.size(); offset += 4096) {
        if (c.stop_token().stop_requested()) {
            service::common::fail(17022, "终端输入已取消", 409);
        }
        const auto part = std::string_view(bytes).substr(offset, std::min<std::size_t>(4096, bytes.size() - offset));
        const auto next = ++session.inputSequence;
        if (next > 9007199254740991ULL) {
            service::common::fail(17022, "终端输入序号已耗尽", 409);
        }
        const auto content = ruvia::base64_encode(part);
        co_await writeTerminalChunk(c, session, content, next);
    }
}

ruvia::task<void> EdgeService::writeTerminalChunk(debug::EventContext& c, debug::TerminalSession& session, const std::string& content, std::uint64_t next) {
    const auto hub = c.template worker_state<std::shared_ptr<service::common::LiveHub>>();
    if (!hub) {
        throw std::runtime_error("edge terminal input ack watcher requires LiveHub");
    }
    const auto topic = service::message::terminal::terminalAckTopic(c.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, session.node, session.id);
    const ruvia::operation_deadline deadline{ std::chrono::seconds(15) };
    service::utils::WorkerWake wake(c.worker());
    service::utils::WorkerWake confirmWake(c.worker());
    service::common::LiveHub::ChannelWatcher watcher(
        hub,
        std::vector<std::string>{ topic },
        [&wake](std::string_view, std::string_view) {
            wake.notify();
        },
        [&wake, &confirmWake](bool) {
            confirmWake.notify();
            wake.notify();
        }
    );
    bool sent = false;
    while (!c.stop_token().stop_requested() && !deadline.expired()) {
        while (!watcher.confirmed() && !c.stop_token().stop_requested() && !deadline.expired()) {
            const auto status = co_await confirmWake.wait({ .timeout_ = deadline.timeout(), .stop_token_ = c.stop_token() });
            if (status != ruvia::wait_status::value) {
                break;
            }
        }
        if (!watcher.confirmed() || deadline.expired() || c.stop_token().stop_requested()) {
            break;
        }
        if (!sent) {
            (void)co_await terminalOperation(c, session.node, session.id, session.connection, "terminal-write", [&content, next](service::message::terminal::Request& request) {
                request.set<"content">(content).set<"sequence">(static_cast<std::int64_t>(next));
            });
            sent = true;
        }
        while (!c.stop_token().stop_requested() && !deadline.expired() && watcher.confirmed()) {
            bool transientError = false;
            try {
                if (co_await terminalInputAcknowledged(c, session, next)) {
                    co_return;
                }
            } catch (const ruvia::redis_error& error) {
                if (error.code() != ruvia::backend_error_code::io_error &&
                    error.code() != ruvia::backend_error_code::timeout) {
                    throw;
                }
                LOG_DEBUG << "edge terminal input ack check interrupted: " << error.what();
                transientError = true;
            }
            if (transientError) {
                (void)co_await ruvia::sleep_for(c.worker(), std::chrono::milliseconds(50), c.stop_token());
                continue;
            }
            const auto status = co_await wake.wait({ .timeout_ = deadline.timeout(), .stop_token_ = c.stop_token() });
            if (status == ruvia::wait_status::cancelled) {
                service::common::fail(17022, "终端输入已取消", 409);
            }
            if (status != ruvia::wait_status::value) {
                break;
            }
        }
    }
    if (c.stop_token().stop_requested()) {
        service::common::fail(17022, "终端输入已取消", 409);
    }
    if (sent && co_await terminalInputAcknowledged(c, session, next)) {
        co_return;
    }
    service::common::fail(17024, "终端输入确认超时", 504);
}

ruvia::task<bool> EdgeService::terminalInputAcknowledged(debug::EventContext& c, const debug::TerminalSession& session, std::uint64_t sequence) {
    const auto reply = co_await terminalOperation(c, session.node, session.id, session.connection, "terminal-input-status", [sequence](service::message::terminal::Request& request) {
        request.set<"sequence">(static_cast<std::int64_t>(sequence));
    });
    const auto status = [&c, &reply] {
        try {
            return std::move(ruvia::parse_json<service::message::terminal::InputStatusReply>(reply)).value();
        } catch (const std::invalid_argument&) {
            service::common::fail(17023, "终端确认格式无效", 502);
        }
    }();

    co_return status.get<"acknowledged">();
}

std::shared_ptr<debug::SerialSession> EdgeService::serialSession(debug::EventContext& c, std::string_view node, std::string_view id) {
    const auto found = c.resources.find("serial:" + std::string(id));
    const auto session = found == c.resources.end() ? nullptr : std::dynamic_pointer_cast<debug::SerialSession>(found->second);
    if (!session || session->owner != c.userId || session->node != node || session->lifetime.stop_requested()) {
        throw debug::EventError(kSerialConflictErrorCode, "串口会话已结束或不属于当前连接");
    }
    return session;
}

ruvia::task<void> EdgeService::releaseResource(debug::EventContext& c, const std::string& key, debug::ConnectionResource& resource) {
    try {
        co_await resource.close(c);
        c.resources.erase(key);
    } catch (const std::exception& error) {
        LOG_WARN << "edge debug resource " << key << " close failed: " << error.what();
    }
}

std::string EdgeService::binary(const std::uint8_t* data, std::size_t size) {
    return { reinterpret_cast<const char*>(data), size };
}

ruvia::db_expr EdgeService::textDefault(const ruvia::db_expr& value, std::string_view fallback) {
    return ruvia::db_expr::coalesce({ value, ruvia::db_expr::value(fallback).cast(Type::text) });
}

ruvia::db_expr EdgeService::nullableText(std::string_view value) {
    return ruvia::db_expr::null_if(ruvia::db_expr::value(value).cast(Type::text), ruvia::db_expr::value("").cast(Type::text));
}

ruvia::db_expr EdgeService::booleanText(const ruvia::db_expr& value) {
    const auto normalized = ruvia::db_expr::call("lower", { textDefault(value) });
    const auto trueValue = ruvia::db_expr::value(true).cast(Type::boolean);
    const auto falseValue = ruvia::db_expr::value(false).cast(Type::boolean);
    return ruvia::db_expr::case_when({ { normalized == ruvia::db_expr::value("true").cast(Type::text), trueValue }, { normalized == ruvia::db_expr::value("t").cast(Type::text), trueValue }, { normalized == ruvia::db_expr::value("1").cast(Type::text), trueValue } }, falseValue);
}

ruvia::db_expr EdgeService::safeBigInt(const ruvia::db_expr& value, std::int64_t fallback) {
    const auto text = textDefault(value);
    const auto valid = ruvia::pg_expr::regex(text, "^-?[0-9]{1,18}$");
    return ruvia::db_expr::coalesce({ ruvia::db_expr::case_when({ { valid, ruvia::db_expr(text).cast(Type::big_int) } }), ruvia::db_expr::value(fallback).cast(Type::big_int) });
}

ruvia::db_query EdgeService::selectedGroupIds(std::string_view rootId) {
    ruvia::db_query roots;
    roots.select(entities::EdgeNodeGroupEntity::column<"id">("root").to_expr())
        .from(entities::EdgeNodeGroupEntity::table_name(), "root")
        .where(entities::EdgeNodeGroupEntity::column<"id">("root").to_expr() == ruvia::db_expr::value(rootId).cast(Type::uuid))
        .and_where(entities::EdgeNodeGroupEntity::column<"deleted_at">("root").is_null());

    ruvia::db_query descendants;
    descendants.select(entities::EdgeNodeGroupEntity::column<"id">("child").to_expr())
        .from(entities::EdgeNodeGroupEntity::table_name(), "child")
        .join(ruvia::db_join_type::inner, "selected_group", "parent", entities::EdgeNodeGroupEntity::column<"parent_id">("child") == entities::EdgeNodeGroupEntity::column<"id">("parent"))
        .and_where(entities::EdgeNodeGroupEntity::column<"deleted_at">("child").is_null());
    roots.combine(ruvia::db_set_operation::union_all, descendants);

    ruvia::db_query result;
    result.with("selected_group", roots, { .recursive_ = true })
        .select(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()))
        .from("selected_group");
    return result;
}

std::vector<std::string_view> EdgeService::split(std::string_view value) {
    std::vector<std::string_view> result;
    while (!value.empty()) {
        const auto comma = value.find(',');
        result.emplace_back(value.substr(0, comma));
        if (comma == std::string_view::npos) {
            break;
        }
        value.remove_prefix(comma + 1);
    }
    return result;
}

bool EdgeService::ipv4(std::string_view input, std::uint32_t& output) {
    output = 0;
    for (int part = 0; part < 4; ++part) {
        const auto dot = input.find('.');
        const auto token = input.substr(0, dot);
        const auto value = ruvia::parse_integer<unsigned>(token);
        if (!value || *value > 255 || (token.size() > 1 && token.front() == '0')) {
            return false;
        }
        output = (output << 8U) | *value;
        if (part == 3) {
            return dot == std::string_view::npos;
        }
        if (dot == std::string_view::npos) {
            return false;
        }
        input.remove_prefix(dot + 1);
    }
    return false;
}

void EdgeService::validateStaticNetwork(std::string_view ipText, std::uint32_t prefix, std::string_view gatewayText) {
    std::uint32_t address{};
    if (!ipv4(ipText, address) || prefix == 0 || prefix > 30) {
        service::common::fail(17003, "静态 IPv4 地址或前缀长度无效", 400);
    }
    const auto mask = 0xffffffffU << (32U - prefix);
    const auto host = address & ~mask;
    if (host == 0 || host == ~mask) {
        service::common::fail(17003, "静态 IPv4 不能是网络地址或广播地址", 400);
    }
    if (!gatewayText.empty()) {
        std::uint32_t gateway{};
        if (!ipv4(gatewayText, gateway) || (gateway & mask) != (address & mask) ||
            gateway == address || (gateway & ~mask) == 0 || (gateway & ~mask) == ~mask) {
            service::common::fail(17003, "网关必须是同网段内不同的合法主机地址", 400);
        }
    }
}

DebugConnection::DebugConnection(ruvia::upgraded_context& context, ruvia::websocket& socket, const debug::EventRegistry<debug::EventContext>& registry)
    : context_(context), socket_(socket), writeFinished_(context.worker()), tasks_(context.worker()), stop_({ context.stop_token(), tasks_.token() }),
      registry_(registry),
      identity_{ service::utils::nextUuid(context.worker_state<service::common::UuidV7State>()) } {}

ruvia::task<void> DebugConnection::run() {
    // Authorization loss fails closed; watch the Worker's LiveHub static auth channel.
    const auto hub = context_.worker_state<std::shared_ptr<service::common::LiveHub>>();
    if (!hub) {
        throw std::runtime_error("edge debug authorization watcher requires LiveHub");
    }
    const auto authTopic = service::message::live::channel(context_.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, service::message::live::topic::kAuth);
    service::utils::WorkerWake authWake(context_.worker());
    service::utils::WorkerWake authConfirm(context_.worker());
    service::common::LiveHub::ChannelWatcher authWatcher(
        hub,
        std::vector<std::string>{ authTopic },
        [&authWake](std::string_view, std::string_view) {
            authWake.notify();
        },
        [&authWake, &authConfirm](bool) {
            authConfirm.notify();
            authWake.notify();
        }
    );
    while (!authWatcher.confirmed()) {
        if (stop_.token().stop_requested()) {
            co_return;
        }
        const auto status = co_await authConfirm.wait({ .stop_token_ = stop_.token() });
        if (status != ruvia::wait_status::value) {
            co_return;
        }
    }
    bool malformed = false;
    try {
        tasks_.spawn(watchResourceAuthorization(authWake, authConfirm, authWatcher));
        tasks_.spawn(watchTokenExpiry());
        while (!closing_) {
            auto frame = co_await socket_.read();
            if (!frame || closing_) {
                break;
            }
            if (!frame->is_text()) {
                malformed = true;
                break;
            }
            co_await accept(debug::Request::parse(frame->text()));
        }
    } catch (const std::exception& error) {
        LOG_DEBUG << "edge debug connection closed after invalid frame: " << error.what();
        malformed = true;
    }
    co_await close({ .code_ = malformed ? ruvia::websocket_close_code(1002) : ruvia::websocket_close_status::normal_closure, .reason_ = "debug session ended" });
    try {
        co_await tasks_.join();
    } catch (const std::exception& error) {
        LOG_WARN << "edge debug connection task failed: " << error.what();
    }
    operations_.clear();
    co_await closeResources({});
    identity_.accessToken.clear();
}

ruvia::task<void> DebugConnection::close(ruvia::websocket_close_options options) {
    if (std::exchange(closing_, true)) {
        co_return;
    }
    for (auto& [id, operation] : operations_) {
        operation->stop.request_stop();
    }
    tasks_.request_stop();
    while (writing_) {
        co_await writeFinished_.wait();
    }
    try {
        co_await socket_.close(options);
    } catch (const std::exception& error) {
        LOG_DEBUG << "edge debug connection close handshake failed: " << error.what();
        socket_.abort();
    }
}

ruvia::task<void> DebugConnection::reply(std::string_view id, std::string_view data, ruvia::stop_token stop, bool error) {
    // Reauthentication can cancel a queued reply. Never interrupt a partial
    // frame: Ruvia shares one write lane between replies and the close handshake.
    while (writing_ && !closing_ && !stop.stop_requested()) {
        co_await writeFinished_.wait();
    }
    if (closing_ || stop.stop_requested()) {
        co_return;
    }
    auto wire = "{\"id\":" + service::utils::jsonQuoted(id);
    wire += error ? ",\"error\":" : ",\"data\":";
    wire.append(data).push_back('}');
    writing_ = true;
    try {
        co_await socket_.text(std::move(wire));
    } catch (...) {
        writing_ = false;
        writeFinished_.notify();
        throw;
    }
    writing_ = false;
    writeFinished_.notify();
}

ruvia::task<void> DebugConnection::reject(std::string_view id, std::int64_t code, std::string_view message, ruvia::stop_token stop) {
    const auto data = "{\"code\":" + std::to_string(code) + ",\"message\":" + service::utils::jsonQuoted(message) + "}";
    co_await reply(id, data, std::move(stop), true);
}

ruvia::task<void> DebugConnection::accept(debug::Request request) {
    if (seen_.size() >= 100000) {
        co_await reject(request.id, 10002, "当前会话请求数量已达上限，请重新连接");
        co_return;
    }
    if (!seen_.insert(request.id).second) {
        co_await reject(request.id, 10002, "每次请求必须使用新的 UUID");
        co_return;
    }
    if (request.event == "subscription.cancel") {
        const auto data = std::move(ruvia::json_value::parse(request.data)).value();
        const auto target = data.get<ruvia::model_string>("subscriptionId").take_value();
        if (!target || !ruvia::uuid::try_parse(target->view())) {
            co_await reject(request.id, 10001, "订阅编号无效");
            co_return;
        }
        const auto found = operations_.find(std::string(target->view()));
        if (found != operations_.end()) {
            const auto operation = found->second;
            if (!operation->request.event.ends_with(".subscribe")) {
                co_await reject(request.id, 10001, "只能取消订阅");
                co_return;
            }
            operation->stop.request_stop();
            // Acknowledge only after the subscription has released its
            // notification receiver and finished any in-flight response.
            (void)co_await operation->completion.wait({ .stop_token_ = tasks_.token() });
        }
        co_await reply(request.id, "null");
        co_return;
    }
    if (operations_.size() >= 128) {
        co_await reject(request.id, 10002, "并发请求过多");
        co_return;
    }
    auto operation = std::make_shared<debug::Operation>(context_.worker());
    operation->request = std::move(request);
    operations_.emplace(operation->request.id, operation);
    tasks_.spawn(execute(std::move(operation)));
}

ruvia::task<void> DebugConnection::execute(std::shared_ptr<debug::Operation> operation) {
    // Handle options replace, not accumulate, tokens: keep the connection's
    // cancellation on every handle this operation derives from context_.
    const ruvia::stop_group operationStop({ operation->stop.token(), stop_.token() });
    auto stop = operationStop.token();
    // Groups outlive every subscription, event context and wait using their
    // token; a subscription keeps the lifetime its first result returned.
    std::optional<ruvia::stop_group> resourceStop;
    std::optional<ruvia::stop_group> resultStop;
    ruvia::stop_token resultLifetime;
    const auto& request = operation->request;
    const bool subscription = request.event.ends_with(".subscribe");
    std::int64_t code = 0;
    std::string message;
    std::string previous;
    bool first = true;
    try {
        if (subscription) {
            (void)registry_.policy(request.event);
            if (identity_.accessToken.empty()) {
                throw debug::EventError(11004, "未登录");
            }
            const auto document = std::move(ruvia::json_value::parse(request.data)).value();
            const auto body = document.get<TerminalSessionInput>();
            if (body) {
                const auto prefix = request.event == "edge.terminal.events.subscribe" ? "terminal:" : "serial:";
                const auto found = resources_.find(prefix + std::string(body->get<"sessionId">().view()));
                if (found != resources_.end()) {
                    resourceStop.emplace(std::initializer_list<ruvia::stop_token>{ stop, found->second->lifetime.token() });
                    stop = resourceStop->token();
                }
            }
        }
        const auto topic = subscription ? subscriptionTopic(context_.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, request) : std::string{};
        service::utils::WorkerWake topicWake(context_.worker());
        service::utils::WorkerWake confirmWake(context_.worker());
        bool topicLost = false;
        std::optional<service::common::LiveHub::ChannelWatcher> watcher;
        if (subscription) {
            const auto hub = context_.worker_state<std::shared_ptr<service::common::LiveHub>>();
            if (!hub) {
                throw std::runtime_error("edge debug subscription requires LiveHub");
            }
            watcher.emplace(
                hub,
                std::vector<std::string>{ topic },
                [&topicWake](std::string_view, std::string_view) {
                    topicWake.notify();
                },
                [&topicWake, &confirmWake, &topicLost](bool ready) {
                    if (!ready) {
                        topicLost = true;
                    }
                    confirmWake.notify();
                    topicWake.notify();
                }
            );
        }
        bool reconnect = false;
        do {
            reconnect = false;
            if (subscription) {
                while (!watcher->confirmed() && !stop.stop_requested()) {
                    const auto status = co_await confirmWake.wait({ .stop_token_ = stop });
                    if (status != ruvia::wait_status::value) {
                        break;
                    }
                }
                if (stop.stop_requested()) {
                    break;
                }
                topicLost = false;
            }
            do {
                const auto revision = identity_.revision;
                debug::EventContext event(context_, identity_, request, stop, resources_, operation->state);
                const auto policy = registry_.policy(request.event);
                if (policy.authenticated) {
                    if (identity_.accessToken.empty()) {
                        throw debug::EventError(11004, "未登录");
                    }
                    event.userId = debugPrincipal(context_, identity_.accessToken).userId;
                    if (!policy.permission.empty()) {
                        co_await service::middleware::authPort(event).requirePermission(event, event.userId, policy.permission);
                    }
                    if (stop.stop_requested() || identity_.revision != revision) {
                        break;
                    }
                }
                auto result = co_await registry_.invoke(event);
                if (!resultStop) {
                    resultLifetime = result.lifetime;
                    resultStop.emplace(std::initializer_list<ruvia::stop_token>{ operationStop.token(), resultLifetime });
                } else if (result.lifetime != resultLifetime) {
                    throw std::logic_error("edge debug subscription lifetime changed");
                }
                stop = resultStop->token();
                if (stop.stop_requested()) {
                    break;
                }
                if (identity_.revision != revision) {
                    if (!result.identityChanged) {
                        break;
                    }
                    // A successful identity change invalidates all earlier work.
                    for (auto& [id, pending] : operations_) {
                        if (id != request.id) {
                            pending->stop.request_stop();
                        }
                    }
                    std::string owner;
                    if (!identity_.accessToken.empty()) {
                        owner = debugPrincipal(context_, identity_.accessToken).userId;
                    }
                    co_await closeResources(owner);
                }
                if (first || result.incremental || previous != result.data) {
                    co_await reply(request.id, result.data, stop);
                }
                first = false;
                previous = std::move(result.data);
                if (!subscription || result.topic.empty()) {
                    break;
                }
                if (result.topic != topic) {
                    throw std::logic_error("edge debug subscription topic changed");
                }
                if (result.more) {
                    continue;
                }
                if (topicLost || !watcher->confirmed()) {
                    reconnect = true;
                    break;
                }
                const auto status = co_await topicWake.wait({ .stop_token_ = stop });
                if (status != ruvia::wait_status::value) {
                    break;
                }
                if (topicLost || !watcher->confirmed()) {
                    LOG_DEBUG << "edge debug subscription reconnecting";
                    reconnect = true;
                    break;
                }
            } while (!stop.stop_requested());
        } while (reconnect && !stop.stop_requested());
    } catch (const debug::EventError& error) {
        code = error.code;
        message = error.what();
    } catch (const std::invalid_argument&) {
        code = 10001;
        message = "事件参数校验失败";
    } catch (const service::common::HttpError& error) {
        const auto info = error.view();
        code = service::common::errorCode(info.code(), info.status().value());
        message = info.message();
    } catch (const std::exception& error) {
        LOG_WARN << "edge debug event " << request.event << " failed: " << error.what();
        code = 10004;
        message = "操作失败";
    }
    if (code && !stop.stop_requested() && !closing_) {
        try {
            co_await reject(request.id, code, message, stop);
        } catch (const std::exception& error) {
            LOG_DEBUG << "edge debug rejection was not delivered: " << error.what();
        }
    }
    operations_.erase(request.id);
    operation->completion.close();
}

std::string DebugConnection::subscriptionTopic(const service::message::RedisChannelScope& scope, const debug::Request& request) {
    if (request.event != "edge.terminal.events.subscribe" && request.event != "edge.serial.events.subscribe") {
        throw debug::EventError(10003, "未知调试订阅");
    }
    const auto document = std::move(ruvia::json_value::parse(request.data)).value();
    const auto body = document.get<TerminalSessionInput>();
    if (!body || !ruvia::uuid::try_parse(body->get<"id">().view()) || !ruvia::uuid::try_parse(body->get<"sessionId">().view())) {
        throw debug::EventError(10001, "调试订阅参数无效");
    }
    const auto node = body->get<"id">().view(), id = body->get<"sessionId">().view();
    if (request.event == "edge.terminal.events.subscribe") {
        return service::message::terminal::terminalEventTopic(scope, node, id);
    }
    if (request.event == "edge.serial.events.subscribe") {
        return service::message::serial_debug::eventTopic(scope, node, id);
    }
    throw debug::EventError(10003, "未知调试订阅");
}

ruvia::task<void> DebugConnection::closeResources(std::string_view retainedOwner) {
    std::vector<std::pair<std::string, std::shared_ptr<debug::ConnectionResource>>> closing;
    for (const auto& [id, resource] : resources_) {
        if (resource->owner != retainedOwner || resource->lifetime.stop_requested()) {
            resource->lifetime.request_stop();
            closing.emplace_back(id, resource);
        }
    }
    for (const auto& [id, resource] : closing) {
        const debug::Request request;
        std::any state;
        debug::EventContext event(context_, identity_, request, {}, resources_, state);
        event.userId = resource->owner;
        try {
            co_await resource->close(event);
            resources_.erase(id);
        } catch (const std::exception& error) {
            // Retain the stopped identity for a later cleanup attempt.
            // Collector leases also bound resources after process failure.
            LOG_WARN << "edge debug resource " << id << " close failed: " << error.what();
        }
    }
}

ruvia::task<void> DebugConnection::watchResourceAuthorization(
    service::utils::WorkerWake& wake,
    service::utils::WorkerWake& confirmWake,
    const service::common::LiveHub::ChannelWatcher& watcher
) {
    const auto stop = tasks_.token();
    try {
        while (!stop.stop_requested()) {
            if (!watcher.confirmed()) {
                const ruvia::operation_deadline reconnectDeadline{ std::chrono::seconds(5) };
                while (!watcher.confirmed() && !stop.stop_requested() && !reconnectDeadline.expired()) {
                    const auto status = co_await confirmWake.wait({ .timeout_ = reconnectDeadline.timeout(), .stop_token_ = stop });
                    if (status != ruvia::wait_status::value) {
                        break;
                    }
                }
                if (!watcher.confirmed()) {
                    break;
                }
            } else {
                const auto status = co_await wake.wait({ .stop_token_ = stop });
                if (status != ruvia::wait_status::value || stop.stop_requested()) {
                    break;
                }
                if (!watcher.confirmed()) {
                    continue;
                }
            }
            if (resources_.empty()) {
                continue;
            }
            const auto revision = identity_.revision;
            const debug::Request request;
            std::any state;
            debug::EventContext event(context_, identity_, request, stop_.token(), resources_, state);
            bool denied = false;
            try {
                event.userId = debugPrincipal(context_, identity_.accessToken).userId;
                std::unordered_set<std::string> permissions;
                for (const auto& [id, resource] : resources_) {
                    permissions.insert(resource->permission);
                }
                for (const auto& permission : permissions) {
                    co_await service::middleware::authPort(event).requirePermission(event, event.userId, permission);
                    if (identity_.revision != revision || stop.stop_requested()) {
                        break;
                    }
                }
            } catch (const std::exception& error) {
                LOG_DEBUG << "edge debug authorization rejected: " << error.what();
                // Fail closed: an expired token, revoked permission or failed
                // check releases every resource of the connection.
                denied = true;
            }
            if (denied && identity_.revision == revision) {
                co_await closeResources({});
            } else if (identity_.revision == revision) {
                co_await closeResources(event.userId);
            }
        }
    } catch (const std::exception& error) {
        LOG_WARN << "edge debug authorization subscription failed: " << error.what();
    }
    if (!stop.stop_requested()) {
        co_await closeResources({});
        co_await close({ .code_ = ruvia::websocket_close_status::internal_error, .reason_ = "authorization subscription ended" });
    }
}

ruvia::task<void> DebugConnection::watchTokenExpiry() {
    const auto stop = tasks_.token();
    while (co_await ruvia::sleep_for(context_.worker(), std::chrono::seconds(15), stop) == ruvia::sleep_status::elapsed) {
        if (identity_.accessToken.empty()) {
            continue;
        }
        bool expired = false;
        try {
            expired = debugAuth(context_).verifyUpgradedAccessToken(context_, identity_.accessToken).state != service::middleware::AccessTokenState::valid;
        } catch (const std::exception& error) {
            LOG_DEBUG << "edge debug authorization expired: " << error.what();
            expired = true;
        }
        if (expired) {
            co_await closeResources({});
        }
    }
}

} // namespace service::edge_node
