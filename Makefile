PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

# Configuration of extension
EXT_NAME=cwiqduck
EXT_CONFIG=${PROJ_DIR}extension_config.cmake

# Include the Makefile from extension-ci-tools
include extension-ci-tools/makefiles/duckdb_extension.Makefile

# Override the upstream tidy-check: its file regex '$(PROJ_DIR)src/.*/' requires a subdirectory
# under src/, so it skips src/cwiqduck_extension.cpp and checks nothing. Same recipe, with
# 'src/.*' instead. Defined after the include so this recipe wins (make warns about the override).
tidy-check:
	mkdir -p ./build/tidy
	cmake $(GENERATOR) $(BUILD_FLAGS) $(EXT_DEBUG_FLAGS) -DDISABLE_UNITY=1 -DCLANG_TIDY=1 -S $(DUCKDB_SRCDIR) -B build/tidy
	cp duckdb/.clang-tidy build/tidy/.clang-tidy
	cd build/tidy && python3 ../../duckdb/scripts/run-clang-tidy.py '$(PROJ_DIR)src/.*' -header-filter '$(PROJ_DIR)src/.*' -quiet ${TIDY_THREAD_PARAMETER} ${TIDY_BINARY_PARAMETER} ${TIDY_PERFORM_CHECKS}

# Mock-backed tests: exercise the redirect/read/write paths with getxattr + S3 mocked
# (LD_PRELOAD shim + file:// fixtures). Requires a prior `make release`.
.PHONY: test_mock
test_mock:
	BUILD_DIR=build/release ./test/run_with_mock.sh

# Make `make test` run the mock suite too, after the SQLLogicTests (test_release).
# GNU Make merges these prerequisites with the recipe-less `test: test_release`
# defined in extension-ci-tools/makefiles/duckdb_extension.Makefile.
test: test_mock
