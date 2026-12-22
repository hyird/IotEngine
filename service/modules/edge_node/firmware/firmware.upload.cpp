#include "service/modules/edge_node/firmware/firmware.upload.h"

#include <stdexcept>
#include <system_error>
#include <utility>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <cerrno>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

#include <ruvia/binary_text_encoding.h>
#include <ruvia/model_scalars.h>

namespace service::edge_node {

struct FirmwareUpload::StagedFileLock::Impl final {
#ifdef _WIN32
    HANDLE handle{ INVALID_HANDLE_VALUE };
    OVERLAPPED overlap{};
#else
    int descriptor{ -1 };
#endif
};

FirmwareUpload::StagedFileLock::StagedFileLock(const std::filesystem::path& path, bool create)
    : path_(path), created_(create), impl_(std::make_unique<Impl>()) {
#ifdef _WIN32
    impl_->handle = CreateFileW(path.c_str(), GENERIC_READ | GENERIC_WRITE, FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr, create ? CREATE_NEW : OPEN_EXISTING, FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
    if (impl_->handle == INVALID_HANDLE_VALUE) {
        const auto error = GetLastError();
        if (!create && (error == ERROR_FILE_NOT_FOUND || error == ERROR_SHARING_VIOLATION || error == ERROR_ACCESS_DENIED)) {
            return;
        }
        throw std::system_error(error, std::system_category(), "open staged upload");
    }
    BY_HANDLE_FILE_INFORMATION info{};
    if (!GetFileInformationByHandle(impl_->handle, &info) || (info.dwFileAttributes & (FILE_ATTRIBUTE_REPARSE_POINT | FILE_ATTRIBUTE_DIRECTORY))) {
        CloseHandle(impl_->handle);
        impl_->handle = INVALID_HANDLE_VALUE;
        return;
    }
    // Reserve a byte beyond all supported upload sizes; regular writes use another handle.
    impl_->overlap.Offset = 0xfffffffe;
    impl_->overlap.OffsetHigh = 0xffffffff;
    locked_ = LockFileEx(impl_->handle, LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &impl_->overlap) != 0;
#else
    impl_->descriptor = ::open(path.c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW | (create ? O_CREAT | O_EXCL : 0), 0600);
    if (impl_->descriptor < 0) {
        if (!create && (errno == ENOENT || errno == ELOOP)) {
            return;
        }
        throw std::system_error(errno, std::generic_category(), "open staged upload");
    }
    struct stat status{};
    locked_ = ::fstat(impl_->descriptor, &status) == 0 && S_ISREG(status.st_mode) && ::flock(impl_->descriptor, LOCK_EX | LOCK_NB) == 0;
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
    if (!impl_) {
        locked_ = false;
        return;
    }
#ifdef _WIN32
    if (impl_->handle != INVALID_HANDLE_VALUE) {
        CloseHandle(impl_->handle);
        impl_->handle = INVALID_HANDLE_VALUE;
    }
#else
    if (impl_->descriptor >= 0) {
        ::close(impl_->descriptor);
        impl_->descriptor = -1;
    }
#endif
    locked_ = false;
}

struct FirmwareUpload::DirectoryLock::Impl final {
#ifdef _WIN32
    HANDLE handle{ INVALID_HANDLE_VALUE };
#else
    int descriptor{ -1 };
#endif
};

FirmwareUpload::DirectoryLock::DirectoryLock(const std::filesystem::path& directory, Mode mode)
    : impl_(std::make_unique<Impl>()) {
    const auto path = directory / ".upload-recovery.lock";
#ifdef _WIN32
    impl_->handle = CreateFileW(path.c_str(), GENERIC_READ | GENERIC_WRITE, FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr, OPEN_ALWAYS, FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
    if (impl_->handle == INVALID_HANDLE_VALUE) {
        throw std::system_error(GetLastError(), std::system_category(), "open upload directory lock");
    }
    BY_HANDLE_FILE_INFORMATION info{};
    if (!GetFileInformationByHandle(impl_->handle, &info) || (info.dwFileAttributes & (FILE_ATTRIBUTE_REPARSE_POINT | FILE_ATTRIBUTE_DIRECTORY))) {
        release();
        throw std::runtime_error("Upload directory lock is not a regular file");
    }
    OVERLAPPED overlap{};
    const DWORD flags = mode == Mode::ExclusiveTry ? LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY : 0;
    if (LockFileEx(impl_->handle, flags, 0, 1, 0, &overlap)) {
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
    impl_->descriptor = ::open(path.c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW | O_CREAT, 0600);
    if (impl_->descriptor < 0) {
        throw std::system_error(errno, std::generic_category(), "open upload directory lock");
    }
    struct stat status{};
    if (::fstat(impl_->descriptor, &status) != 0 || !S_ISREG(status.st_mode)) {
        release();
        throw std::runtime_error("Upload directory lock is not a regular file");
    }
    const int operation = mode == Mode::ExclusiveTry ? LOCK_EX | LOCK_NB : LOCK_SH;
    int result{};
    do {
        result = ::flock(impl_->descriptor, operation);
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
    if (!impl_) {
        return;
    }
#ifdef _WIN32
    if (impl_->handle != INVALID_HANDLE_VALUE) {
        CloseHandle(impl_->handle);
        impl_->handle = INVALID_HANDLE_VALUE;
    }
#else
    if (impl_->descriptor >= 0) {
        ::close(impl_->descriptor);
        impl_->descriptor = -1;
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

} // namespace service::edge_node
