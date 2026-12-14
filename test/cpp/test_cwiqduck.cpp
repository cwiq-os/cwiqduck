// C++ unit tests for cwiqduck internals.
//
// These call the extension's classes/functions directly (ConvertLocalPathToS3,
// S3RedirectProtocolFileSystem) so they can assert on the parts that are awkward to
// reach from SQL: the xattr error-path messages, directory-op delegation, and the
// write/redirect dispatch decisions.
//
// getxattr is mocked via the LD_PRELOAD shim (test/mock/cwiqmock.c); the fake S3 target
// is a real local file addressed with a file:// URL. Both are set up by
// test/run_with_mock.sh, which also passes the fixtures directory in CWIQ_MOCK_DIR.

#define CATCH_CONFIG_MAIN
#include "catch.hpp"

#include "core_functions_extension.hpp"
#include "cwiqduck_extension.hpp"
#include "duckdb.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "parquet_extension.hpp"

#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <sstream>
#include <string>
#include <sys/stat.h>

using namespace duckdb;

// Fixtures dir, provided by the wrapper. All mock.cfg entries are anchored here.
static std::string MockDir() {
	const char *d = std::getenv("CWIQ_MOCK_DIR");
	REQUIRE(d != nullptr); // must be run via test/run_with_mock.sh
	return std::string(d);
}

static std::string P(const std::string &rel) {
	return MockDir() + "/" + rel;
}

static std::string Slurp(const std::string &path) {
	std::ifstream in(path, std::ios::binary);
	REQUIRE(in.good());
	std::ostringstream ss;
	ss << in.rdbuf();
	return ss.str();
}

// Runs `fn` and requires it to throw an exception whose message contains every needle.
template <class FN>
static void RequireThrowsWith(FN fn, std::initializer_list<std::string> needles) {
	bool threw = false;
	try {
		fn();
	} catch (const std::exception &e) {
		threw = true;
		std::string what = e.what();
		INFO("what=" << what);
		for (auto &needle : needles) {
			REQUIRE(what.find(needle) != std::string::npos);
		}
	}
	REQUIRE(threw);
}

// ---------------------------------------------------------------------------
// ConvertLocalPathToS3
// ---------------------------------------------------------------------------

TEST_CASE("ConvertLocalPathToS3 happy path returns mocked url + local inode metadata") {
	auto info = ConvertLocalPathToS3(P("mount/data.csv"));

	REQUIRE(info.s3_url == "file://" + P("target/data.csv"));

	// content_length / mtime come from the local inode, not the remote object.
	struct stat st;
	REQUIRE(::stat(P("mount/data.csv").c_str(), &st) == 0);
	REQUIRE(info.content_length == (idx_t)st.st_size);
	REQUIRE(info.content_length > 0);
}

TEST_CASE("ConvertLocalPathToS3 error paths produce specific messages") {
	auto expect_msg = [](const std::string &path, const std::string &needle) {
		bool threw = false;
		try {
			ConvertLocalPathToS3(path);
		} catch (const std::exception &e) {
			threw = true;
			INFO("path=" << path << " what=" << e.what());
			REQUIRE(std::string(e.what()).find(needle) != std::string::npos);
		}
		REQUIRE(threw);
	};

	SECTION("ENODATA — attribute absent") {
		expect_msg(P("err/enodata"), "attribute does not exist");
	}
	SECTION("ENOENT — file absent") {
		expect_msg(P("err/enoent"), "file does not exist");
	}
	SECTION("EACCES — injected by shim") {
		expect_msg(P("err/eacces"), "permission denied");
	}
	SECTION("ENOTSUP — injected by shim") {
		expect_msg(P("err/enotsup"), "xattrs not supported");
	}
	SECTION("empty xattr value — injected by shim") {
		expect_msg(P("err/empty"), "Empty xattr value");
	}
}

// ---------------------------------------------------------------------------
// S3RedirectProtocolFileSystem dispatch gating
// ---------------------------------------------------------------------------

TEST_CASE("CanHandleFile / FileExists gate on the cwiqfs xattr") {
	DuckDB db(nullptr);
	S3RedirectProtocolFileSystem fs(*db.instance);

	// xattr present -> this FS handles the path.
	REQUIRE(fs.CanHandleFile(P("mount/data.csv")) == true);
	REQUIRE(fs.FileExists(P("mount/data.csv")) == true);

	// Already-a-URL is rejected outright (avoids recursion / double-redirect).
	REQUIRE(fs.CanHandleFile("http://example.com/object") == false);
	REQUIRE(fs.CanHandleFile("https://example.com/object") == false);

	// Real file with no xattr -> not ours.
	REQUIRE(fs.CanHandleFile(P("target/data.csv")) == false);
	REQUIRE(fs.FileExists(P("target/data.csv")) == false);
}

// ---------------------------------------------------------------------------
// OpenFile dispatch: read redirects, write falls back to local
// ---------------------------------------------------------------------------

TEST_CASE("OpenFile read returns an S3 redirect handle that serves the target bytes") {
	DuckDB db(nullptr);
	S3RedirectProtocolFileSystem fs(*db.instance);

	auto handle = fs.OpenFile(P("mount/data.csv"), FileFlags::FILE_FLAGS_READ);
	REQUIRE(handle != nullptr);
	auto *redirect = dynamic_cast<S3RedirectFileHandle *>(handle.get());
	REQUIRE(redirect != nullptr);

	// First bytes must match the (fake) remote target, not the local mount file.
	char buf[7] = {0};
	fs.Read(*handle, buf, 7, 0); // positional read -> borrow-pool path
	REQUIRE(std::string(buf, 7) == "id,name");
}

TEST_CASE("OpenFile for writing falls back to a local handle (not a redirect handle)") {
	DuckDB db(nullptr);
	S3RedirectProtocolFileSystem fs(*db.instance);

	auto flags = FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE;
	auto handle = fs.OpenFile(P("mount/writable.csv"), flags);
	REQUIRE(handle != nullptr);
	// The fallback returns a local_fs handle; it must NOT be our redirect handle.
	REQUIRE(dynamic_cast<S3RedirectFileHandle *>(handle.get()) == nullptr);
}

// ---------------------------------------------------------------------------
// Handle-based writes are unsupported; path-based namespace ops delegate to local FS
// ---------------------------------------------------------------------------

TEST_CASE("Handle-based Write/Truncate throw NotImplementedException") {
	DuckDB db(nullptr);
	S3RedirectProtocolFileSystem fs(*db.instance);

	auto handle = fs.OpenFile(P("mount/data.csv"), FileFlags::FILE_FLAGS_READ);
	char buf[4] = {0};
	REQUIRE_THROWS_AS(fs.Write(*handle, buf, 4, 0), NotImplementedException);
	REQUIRE_THROWS_AS(fs.Truncate(*handle, 0), NotImplementedException);
}

TEST_CASE("Directory / namespace ops delegate to the local filesystem") {
	DuckDB db(nullptr);
	S3RedirectProtocolFileSystem fs(*db.instance);

	auto base = P("dirops");
	auto dir = base + "/sub";
	auto file_a = dir + "/a.txt";
	auto file_b = dir + "/b.txt";

	if (fs.DirectoryExists(base)) {
		fs.RemoveDirectory(base);
	}

	fs.CreateDirectory(base);
	fs.CreateDirectory(dir);
	REQUIRE(fs.DirectoryExists(dir) == true);

	// create a file via the local fallback open, then exercise Move + ListFiles + Remove
	{
		auto h = fs.OpenFile(file_a, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE);
		const char *msg = "hi";
		h->Write((void *)msg, 2);
		h->Close();
	}
	fs.MoveFile(file_a, file_b);

	bool saw_b = false;
	fs.ListFiles(dir, [&](const string &name, bool is_dir) {
		if (name == "b.txt") {
			saw_b = true;
		}
	});
	REQUIRE(saw_b == true);

	fs.RemoveFile(file_b);
	fs.RemoveDirectory(dir);
	fs.RemoveDirectory(base);
	REQUIRE(fs.DirectoryExists(base) == false);
}

// ---------------------------------------------------------------------------
// S3RedirectFileHandle read semantics
// ---------------------------------------------------------------------------

TEST_CASE("Sequential Read / Seek / SeekPosition go through the primary handle") {
	DuckDB db(nullptr);
	S3RedirectProtocolFileSystem fs(*db.instance);
	auto expected = Slurp(P("target/data.csv"));
	auto handle = fs.OpenFile(P("mount/data.csv"), FileFlags::FILE_FLAGS_READ);

	char buf[64] = {0};
	REQUIRE(fs.Read(*handle, buf, 3) == 3);
	REQUIRE(std::string(buf, 3) == expected.substr(0, 3));
	REQUIRE(fs.SeekPosition(*handle) == 3);

	// A second sequential read continues from the cursor.
	REQUIRE(fs.Read(*handle, buf, 5) == 5);
	REQUIRE(std::string(buf, 5) == expected.substr(3, 5));
	REQUIRE(fs.SeekPosition(*handle) == 8);

	fs.Seek(*handle, 10);
	REQUIRE(fs.SeekPosition(*handle) == 10);
	REQUIRE(fs.Read(*handle, buf, 4) == 4);
	REQUIRE(std::string(buf, 4) == expected.substr(10, 4));
}

TEST_CASE("Positional reads at arbitrary offsets and up to EOF serve target bytes") {
	DuckDB db(nullptr);
	S3RedirectProtocolFileSystem fs(*db.instance);
	auto expected = Slurp(P("target/data.csv"));
	auto handle = fs.OpenFile(P("mount/data.csv"), FileFlags::FILE_FLAGS_READ);

	char buf[64] = {0};
	fs.Read(*handle, buf, 5, 8); // mid-file
	REQUIRE(std::string(buf, 5) == expected.substr(8, 5));

	auto tail = expected.size() - 6;
	fs.Read(*handle, buf, 6, tail); // exactly to EOF
	REQUIRE(std::string(buf, 6) == expected.substr(tail, 6));

	// Whole file in one positional read.
	std::string all(expected.size(), '\0');
	fs.Read(*handle, &all[0], NumericCast<int64_t>(all.size()), 0);
	REQUIRE(all == expected);
}

TEST_CASE("Handle metadata comes from the local inode") {
	DuckDB db(nullptr);
	S3RedirectProtocolFileSystem fs(*db.instance);
	auto handle = fs.OpenFile(P("mount/data.csv"), FileFlags::FILE_FLAGS_READ);

	struct stat st;
	REQUIRE(::stat(P("mount/data.csv").c_str(), &st) == 0);
	REQUIRE(fs.GetFileSize(*handle) == (int64_t)st.st_size);
	REQUIRE(fs.GetFileType(*handle) == FileType::FILE_TYPE_REGULAR);
	REQUIRE(fs.OnDiskFile(*handle) == false);

	// run_with_mock.sh pins the mount file's mtime to 2020-01-02 03:04:05 UTC (epoch 1577934245),
	// distinct from the target's, so this proves the value is the local inode's mtime.
	REQUIRE(fs.GetLastModifiedTime(*handle).value == Timestamp::FromEpochSeconds(1577934245).value);
}

TEST_CASE("Close() with a populated pool is safe, and idempotent") {
	DuckDB db(nullptr);
	S3RedirectProtocolFileSystem fs(*db.instance);
	auto handle = fs.OpenFile(P("mount/data.csv"), FileFlags::FILE_FLAGS_READ);

	char buf[4];
	for (idx_t i = 0; i < 4; i++) {
		fs.Read(*handle, buf, 4, i); // each returns its borrowed handle to the idle pool
	}
	REQUIRE_NOTHROW(handle->Close());
	REQUIRE_NOTHROW(handle->Close());
	REQUIRE_NOTHROW(handle.reset());
}

// ---------------------------------------------------------------------------
// Edge / error paths
// ---------------------------------------------------------------------------

TEST_CASE("ConvertLocalPathToS3 unknown errno falls back to strerror") {
	RequireThrowsWith([] { ConvertLocalPathToS3(P("err/eio")); }, {"system.cwiqfs.s3_url", std::strerror(EIO)});
}

TEST_CASE("OpenFile wraps redirect failures as 'Failed to redirect to S3'") {
	DuckDB db(nullptr);
	S3RedirectProtocolFileSystem fs(*db.instance);

	SECTION("xattr lookup fails") {
		REQUIRE_THROWS_AS(fs.OpenFile(P("err/enodata"), FileFlags::FILE_FLAGS_READ), IOException);
		RequireThrowsWith([&] { fs.OpenFile(P("err/enodata"), FileFlags::FILE_FLAGS_READ); },
		                  {"Failed to redirect to S3: ", "attribute does not exist"});
	}
	SECTION("redirect target missing: primary handle is opened eagerly") {
		RequireThrowsWith([&] { fs.OpenFile(P("mount/dangling.csv"), FileFlags::FILE_FLAGS_READ); },
		                  {"Failed to redirect to S3: "});
	}
}

TEST_CASE("CanHandleFile is false for a nonexistent, unmocked path") {
	DuckDB db(nullptr);
	S3RedirectProtocolFileSystem fs(*db.instance);
	REQUIRE(fs.CanHandleFile(P("no/such/file.csv")) == false);
	REQUIRE(fs.FileExists(P("no/such/file.csv")) == false);
}

TEST_CASE("Glob delegates to the local filesystem") {
	DuckDB db(nullptr);
	S3RedirectProtocolFileSystem fs(*db.instance);
	auto matches = fs.Glob(P("target/*.csv"));
	bool saw = false;
	for (auto &m : matches) {
		if (m.path == P("target/data.csv")) {
			saw = true;
		}
	}
	REQUIRE(saw);
}

// ---------------------------------------------------------------------------
// SQL end-to-end: real DuckDB FS dispatch through the registered sub-system
// ---------------------------------------------------------------------------

// A bare DuckDB does not load the statically linked extensions; load the ones the SQL tests
// need. Loading cwiqduck runs the real LoadInternal, which registers the s3redirect sub-system.
static void LoadStaticExtensions(DuckDB &db) {
	db.LoadStaticExtension<CoreFunctionsExtension>();
	db.LoadStaticExtension<ParquetExtension>();
	db.LoadStaticExtension<CwiqduckExtension>();
}

static unique_ptr<QueryResult> Q(Connection &con, const std::string &sql) {
	auto result = con.Query(sql);
	INFO("sql=" << sql << " error=" << (result->HasError() ? result->GetError() : ""));
	REQUIRE(!result->HasError());
	return result;
}

// First cell of the first row, rendered as a string.
static std::string Scalar(Connection &con, const std::string &sql) {
	auto result = Q(con, sql);
	auto chunk = result->FetchRaw();
	REQUIRE(chunk);
	REQUIRE(chunk->size() > 0);
	return chunk->GetValue(0, 0).ToString();
}

TEST_CASE("SQL: read_csv on a mount path reads the redirect target") {
	DuckDB db(nullptr);
	LoadStaticExtensions(db);
	Connection con(db);

	auto names = Scalar(con, "SELECT string_agg(name, ',' ORDER BY id) FROM read_csv('" + P("mount/data.csv") + "')");
	REQUIRE(names == "alice,bob,carol");
}

TEST_CASE("SQL: parquet on a mount path reads the redirect target") {
	DuckDB db(nullptr);
	LoadStaticExtensions(db);
	Connection con(db);

	auto agg = Scalar(con, "SELECT concat_ws('|', count(*), sum(id), max(name)) FROM read_parquet('" +
	                           P("mount/data.parquet") + "')");
	REQUIRE(agg == "10000|49995000|name_9999");
}

TEST_CASE("SQL: COPY TO a mount path falls back to a local write") {
	DuckDB db(nullptr);
	LoadStaticExtensions(db);
	Connection con(db);

	auto out = P("mount/copy_out.csv");
	Q(con, "COPY (SELECT 42 AS x) TO '" + out + "' (HEADER false, USE_TMP_FILE false)");
	REQUIRE(Slurp(out) == "42\n");
}

TEST_CASE("SQL: redirect errors surface the xattr message to the user") {
	DuckDB db(nullptr);
	LoadStaticExtensions(db);
	Connection con(db);

	// err/eacces is listed in the shim, so CanHandleFile is false (getxattr fails) and the path
	// falls through to the local FS, which reports the missing file. Use a mapped-but-broken
	// redirect instead so the error comes from this extension.
	auto result = con.Query("SELECT * FROM read_csv('" + P("mount/dangling.csv") + "')");
	REQUIRE(result->HasError());
	INFO("error=" << result->GetError());
	REQUIRE(result->GetError().find("Failed to redirect to S3") != std::string::npos);
}
