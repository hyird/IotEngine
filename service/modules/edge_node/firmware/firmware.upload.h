#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/crypto.h>

namespace service::edge_node {

// 请求独占的固件暂存文件。业务登记把完成的文件改名为最终文件；其余退出路径删除暂存字节。
class FirmwareUpload final {
    class StagedFileLock final {
      public:
        StagedFileLock(const std::filesystem::path& path, bool create);
        ~StagedFileLock();

        bool locked() const { return locked_; }

        StagedFileLock(const StagedFileLock&) = delete;
        StagedFileLock& operator=(const StagedFileLock&) = delete;

      private:
        struct Impl;
        void release() noexcept;

        std::filesystem::path path_;
        bool created_{};
        bool locked_{};
        std::unique_ptr<Impl> impl_;
    };

  public:
    static constexpr std::size_t kChunkBytes = 16U * 1024U;
    static constexpr std::uint64_t kMaxBytes = 128ULL * 1024ULL * 1024ULL;

    // 上传目录锁（跨线程、跨进程的内核文件锁）：上传在创建暂存文件并加文件锁期间持共享锁（阻塞等待），
    // 恢复扫描持排他锁（不等待，取不到即本轮未执行），避免扫描删除尚未加锁的新暂存文件。
    class DirectoryLock final {
      public:
        enum class Mode { SharedWait,
                          ExclusiveTry };

        DirectoryLock(const std::filesystem::path& directory, Mode mode);
        ~DirectoryLock();

        DirectoryLock(const DirectoryLock&) = delete;
        DirectoryLock& operator=(const DirectoryLock&) = delete;

        bool locked() const { return locked_; }

      private:
        struct Impl;
        void release() noexcept;

        bool locked_{};
        std::unique_ptr<Impl> impl_;
    };

    // 删除中断上传遗留的暂存文件；内核文件锁排除仍在写入的上传（含其他进程），异常退出后锁自动释放。
    // 目录排他锁被占用（并发上传正在创建或另一恢复进行中）时返回 nullopt，表示本轮未执行；重复执行幂等。
    static std::optional<std::size_t> recoverAbandoned(const std::filesystem::path& directory);

    FirmwareUpload(std::string id, std::filesystem::path directory, std::uint64_t size);
    ~FirmwareUpload();

    FirmwareUpload(const FirmwareUpload&) = delete;
    FirmwareUpload& operator=(const FirmwareUpload&) = delete;

    void appendBytes(std::string_view bytes);

    std::string finish();

    const std::string id;
    const std::filesystem::path path;
    const std::uint64_t size;
    std::uint64_t received{};

  private:
    ruvia::sha256 digest_;
    std::unique_ptr<StagedFileLock> fileLock_;
    std::ofstream output_;
    bool finished_{};
    std::string hash_;
};

} // namespace service::edge_node
