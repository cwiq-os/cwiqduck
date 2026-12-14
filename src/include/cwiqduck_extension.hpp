#pragma once

#include "duckdb.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/logging/logger.hpp"

#include <mutex>
#include <vector>

#undef MoveFile
#undef RemoveDirectory
#undef CreateDirectory

namespace duckdb {

// Native DuckDB log type for this extension. Registering it (see LoadInternal) lets users
// scope logging to just our messages via `CALL enable_logging('cwiqduck')`, and surfaces
// them in duckdb_logs with log_type = 'cwiqduck'. Unstructured (VARCHAR message).
class CwiqduckLogType : public LogType {
public:
	static constexpr const char *NAME = "cwiqduck";
	// Floor applied when the type is enabled via enable_logging('cwiqduck'); TRACE => everything.
	static constexpr LogLevel LEVEL = LogLevel::LOG_TRACE;
	CwiqduckLogType() : LogType(NAME, LEVEL) {
	}
};

// Level-specific loggers that keep log_type = "cwiqduck". A LogType carries a single LEVEL,
// so we go through DUCKDB_LOG_INTERNAL directly to vary the level per call site.
#define CWIQ_LOG_INFO(SRC, ...)  DUCKDB_LOG_INTERNAL(SRC, CwiqduckLogType::NAME, LogLevel::LOG_INFO, __VA_ARGS__)
#define CWIQ_LOG_DEBUG(SRC, ...) DUCKDB_LOG_INTERNAL(SRC, CwiqduckLogType::NAME, LogLevel::LOG_DEBUG, __VA_ARGS__)
#define CWIQ_LOG_TRACE(SRC, ...) DUCKDB_LOG_INTERNAL(SRC, CwiqduckLogType::NAME, LogLevel::LOG_TRACE, __VA_ARGS__)

class CwiqduckExtension : public Extension {
public:
	void Load(ExtensionLoader &db) override;
	std::string Name() override;
	std::string Version() const override;
};

struct S3RedirectInfo {
	string s3_url;
	idx_t content_length {0};
	timestamp_t last_modified_time;
};

S3RedirectInfo ConvertLocalPathToS3(const string &local_path);

class S3RedirectFileHandle : public FileHandle {
private:
	string s3_url;
	idx_t known_content_length;
	timestamp_t last_modified_time;
	DatabaseInstance &db_instance;
	// Stored for v1.4.x where pool handles must be opened with an explicit opener.
	// In v1.5.3+ (OpenerFileSystem) this is unused; the db-level opener is injected automatically.
	optional_ptr<FileOpener> file_opener;

	// Primary handle: sequential cursor (Seek / SeekPosition / Read(buf,n)).
	// Never shared between threads.
	unique_ptr<FileHandle> primary_handle;

	// Pool of idle handles for concurrent positional reads.
	// Each borrow gives one thread exclusive ownership of a handle; the lock is
	// held only for the O(1) push/pop, never across any network I/O.
	std::mutex pool_mu;
	std::vector<unique_ptr<FileHandle>> idle_pool;

	// Opens a fresh underlying httpfs handle with FILE_FLAGS_DIRECT_IO so every
	// positional read becomes an independent range GET with no shared rolling buffer.
	unique_ptr<FileHandle> OpenHandle() const;

	// RAII borrow: returns the handle to idle_pool on destruction.
	struct BorrowedHandle {
		S3RedirectFileHandle *owner; // pointer (not ref) so the struct is movable
		unique_ptr<FileHandle> handle;

		BorrowedHandle() : owner(nullptr) {
		}
		BorrowedHandle(S3RedirectFileHandle &o, unique_ptr<FileHandle> h) : owner(&o), handle(std::move(h)) {
		}
		BorrowedHandle(BorrowedHandle &&o) noexcept : owner(o.owner), handle(std::move(o.handle)) {
			o.owner = nullptr;
		}
		BorrowedHandle(const BorrowedHandle &) = delete;
		BorrowedHandle &operator=(const BorrowedHandle &) = delete;
		~BorrowedHandle() {
			if (owner && handle) {
				owner->ReturnHandle(std::move(handle));
			}
		}
		FileHandle &get() {
			return *handle;
		}
	};

	BorrowedHandle BorrowHandle();
	void ReturnHandle(unique_ptr<FileHandle> h);

public:
	S3RedirectFileHandle(FileSystem &fs, DatabaseInstance &db, const string &s3_url, idx_t content_length,
	                     timestamp_t last_modified, optional_ptr<FileOpener> opener);
	~S3RedirectFileHandle() override {};

	void Close() override;

	// Positional read: borrows an exclusive handle from the pool.
	void Read(void *buffer, idx_t nr_bytes, idx_t location);
	// Sequential read: uses the primary handle.
	int64_t Read(void *buffer, idx_t nr_bytes);

	FileHandle &GetPrimaryHandle();
	FileType GetType();
	timestamp_t GetLastModifiedTime();
	idx_t GetFileSize();
	// FileHandle::CanSeek() is virtual only from DuckDB v2.0; marking this `override` would break the
	// v1.4.0 backport build, so suppress the override checks instead.
	bool CanSeek(); // NOLINT(modernize-use-override,clang-diagnostic-inconsistent-missing-override)
	void Sync();
	void Write(void *buffer, idx_t nr_bytes, idx_t location);
	int64_t Write(void *buffer, idx_t nr_bytes);
	void Truncate(int64_t new_size);
};

class S3RedirectProtocolFileSystem : public FileSystem {
private:
	DatabaseInstance &db_instance;
	// Fallback FS for write-flagged opens. Owned for the DB's lifetime so any
	// local handle it produces (which keeps a reference back to it) stays valid.
	LocalFileSystem local_fs;

public:
	explicit S3RedirectProtocolFileSystem(DatabaseInstance &db) : db_instance(db) {};

	unique_ptr<FileHandle> OpenFile(const string &path, FileOpenFlags flags,
	                                optional_ptr<FileOpener> opener = nullptr) override;

	std::string GetName() const override {
		return "s3redirect";
	};
	bool FileExists(const string &filename, optional_ptr<FileOpener> opener = nullptr) override;
	bool CanHandleFile(const string &fpath) override;
	void Read(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override;
	int64_t Read(FileHandle &handle, void *buffer, int64_t nr_bytes) override;
	bool CanSeek() override {
		return true;
	};
	bool OnDiskFile(FileHandle &handle) override {
		return false;
	};
	void Seek(FileHandle &handle, idx_t location) override;
	idx_t SeekPosition(FileHandle &handle) override;
	int64_t GetFileSize(FileHandle &handle) override;
	FileType GetFileType(FileHandle &handle) override;
	void FileSync(FileHandle &handle) override;

	timestamp_t GetLastModifiedTime(FileHandle &handle) override;
	vector<OpenFileInfo> Glob(const string &path, FileOpener *opener = nullptr) override;

	NotImplementedException NotImplemented(const std::string &where) const {
		return NotImplementedException(where + "not supported for s3redirect:// protocol");
	};

	// Handle-based write ops have no local fd to fall back to: write-flagged opens already
	// redirect to local_fs at OpenFile() and return a local handle that bypasses this FS, so
	// these only ever receive the read-only S3 redirect handle. The S3 target is read-only.
	void Write(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override {
		throw NotImplemented(__func__);
	};
	void Truncate(FileHandle &handle, int64_t new_size) override {
		throw NotImplemented(__func__);
	};

	// Path-based directory/file ops fall back to the real on-disk path on the CWIQ FS mount.
	// File *contents* stay read-only (reads redirect to S3), but namespace mutations on the
	// mount are handled by the kernel/local FS.
	void CreateDirectory(const string &directory, optional_ptr<FileOpener> opener = nullptr) override {
		local_fs.CreateDirectory(directory, opener);
	};
	bool DirectoryExists(const string &directory, optional_ptr<FileOpener> opener = nullptr) override {
		return local_fs.DirectoryExists(directory, opener);
	};
	void RemoveDirectory(const string &directory, optional_ptr<FileOpener> opener = nullptr) override {
		local_fs.RemoveDirectory(directory, opener);
	};
	void RemoveFile(const string &filename, optional_ptr<FileOpener> opener = nullptr) override {
		local_fs.RemoveFile(filename, opener);
	};
	void MoveFile(const string &source, const string &target, optional_ptr<FileOpener> opener = nullptr) override {
		local_fs.MoveFile(source, target, opener);
	};
	bool ListFiles(const string &directory, const std::function<void(const string &, bool)> &callback,
	               FileOpener *opener = nullptr) override {
		return local_fs.ListFiles(directory, callback, opener);
	};
};

S3RedirectInfo ConvertLocalPathToS3(const string &local_path);

} // namespace duckdb
