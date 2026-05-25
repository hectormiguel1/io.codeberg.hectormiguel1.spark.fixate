ZLIB_DIR=zlib-ng
ZLIB_STATIC=$(ZLIB_DIR)/build/libz.a

DEBUG ?= 0
ifeq ($(DEBUG), 1)
  ODIN_FLAGS=-o:none -debug
  # NATIVE_MICROARCH / NATIVE_LTO stay empty in debug builds.
  NATIVE_MICROARCH=
  NATIVE_LTO=
else
  # -no-bounds-check / -disable-assert: the engine guards every record/field access
  # with explicit length checks (validate_record_bounds, start+length > len(record)),
  # so Odin's automatic per-access bounds checks are pure overhead on the hot path.
  ODIN_FLAGS=-o:speed -no-bounds-check -disable-assert
  # x86-64-v3 (Haswell, 2015+) enables BMI/tzcnt/FMA and unaligned access across the
  # scalar code. Safe for every cloud/EMR CPU. NATIVE-ONLY: applied to the host x64
  # libfixate_core.so / fixate_generator builds, NOT to the arm64/windows/darwin cross
  # targets (those set their own -target and must not inherit an x86 -microarch).
  NATIVE_MICROARCH=-microarch:x86-64-v3
  # ThinLTO via lld (lld's built-in LTO needs no gold plugin; -linker:lld also enables
  # -use-separate-modules so ThinLTO has real cross-module work). NATIVE-ONLY: the .so only,
  # not the build-tool generator or the arm64/win/darwin cross targets. This LTOs only OUR
  # Odin code — zlib-ng stays plain objects (it disables LTO itself; see cmake note below).
  # Note: measured ~neutral/slightly-negative on a Zen4 dev box; kept as default per project
  # decision (correct, EMR-portable, may differ on Intel's smaller uop cache).
  NATIVE_LTO=-lto:thin -linker:lld
endif

.PHONY: all clean test zlib-ng

all: libfixate_core.so fixate_generator

zlib-ng: $(ZLIB_STATIC)

$(ZLIB_STATIC):
	@if [ ! -f "$(ZLIB_DIR)/CMakeLists.txt" ]; then \
		echo "zlib-ng source missing — cloning..."; \
		rm -rf $(ZLIB_DIR); \
		git clone --depth 1 https://github.com/zlib-ng/zlib-ng.git $(ZLIB_DIR); \
	fi
	mkdir -p $(ZLIB_DIR)/build
	# NOTE: zlib-ng manages its own LTO and disables it for the per-file SIMD/arch units
	# (it probes -fno-lto), so CMAKE_INTERPROCEDURAL_OPTIMIZATION is a no-op here and would
	# only risk clobbering inflate_fast_avx512's target attributes — intentionally NOT set.
	cd $(ZLIB_DIR)/build && cmake -DZLIB_COMPAT=ON -DBUILD_TESTING=OFF -DCMAKE_POSITION_INDEPENDENT_CODE=ON -DCMAKE_BUILD_TYPE=Release ..
	cd $(ZLIB_DIR)/build && cmake --build . --config Release

libfixate_core.so: $(ZLIB_STATIC) src/*.odin src/*/*.odin
	odin build src -build-mode:shared -out:libfixate_core.so $(ODIN_FLAGS) $(NATIVE_MICROARCH) $(NATIVE_LTO) -extra-linker-flags:"$(ZLIB_STATIC) -lpthread"

fixate_generator: $(ZLIB_STATIC) src/generator/*.odin src/zlib/*.odin
	odin build src/generator -out:fixate_generator $(ODIN_FLAGS) $(NATIVE_MICROARCH) -extra-linker-flags:"$(ZLIB_STATIC) -lpthread"

libfixate_core_arm64.so: src/*.odin src/*/*.odin
	@if command -v aarch64-linux-gnu-gcc >/dev/null 2>&1; then \
		echo "Found aarch64-linux-gnu-gcc, building ARM64 library..."; \
		if [ ! -d "$(ZLIB_DIR)" ]; then \
			git clone --depth 1 https://github.com/zlib-ng/zlib-ng.git $(ZLIB_DIR); \
		fi; \
		if [ ! -f zlib-ng/build-arm64/libz.a ]; then \
			mkdir -p zlib-ng/build-arm64 && (cd zlib-ng/build-arm64 && cmake -DZLIB_COMPAT=ON -DBUILD_TESTING=OFF -DCMAKE_POSITION_INDEPENDENT_CODE=ON -DCMAKE_SYSTEM_NAME=Linux -DCMAKE_SYSTEM_PROCESSOR=aarch64 -DCMAKE_C_COMPILER=aarch64-linux-gnu-gcc -DCMAKE_BUILD_TYPE=Release .. && make -j$$(nproc)); \
		fi; \
		odin build src -build-mode:obj -target:linux_arm64 -out:fixate_core_arm64.o $(ODIN_FLAGS) && \
		aarch64-linux-gnu-gcc -shared -o libfixate_core_arm64.so fixate_core_arm64.o zlib-ng/build-arm64/libz.a -lpthread; \
	else \
		echo "Skipping ARM64 cross-compile (aarch64-linux-gnu-gcc not found)"; \
	fi

# x86_64 Linux library. When the host is already x86_64, `all` produces it (skip here).
# Otherwise (e.g. building on an arm64 host) cross-compile with x86_64-linux-gnu-gcc.
libfixate_core_amd64.so: src/*.odin src/*/*.odin
	@if [ "$$(uname -m)" = "x86_64" ]; then \
		echo "Host is x86_64 — linux_x64 comes from 'all'; skipping amd64 cross target."; \
	elif command -v x86_64-linux-gnu-gcc >/dev/null 2>&1; then \
		echo "Found x86_64-linux-gnu-gcc, cross-compiling x86_64 library..."; \
		if [ ! -d "$(ZLIB_DIR)" ]; then \
			git clone --depth 1 https://github.com/zlib-ng/zlib-ng.git $(ZLIB_DIR); \
		fi; \
		if [ ! -f zlib-ng/build-amd64/libz.a ]; then \
			rm -rf zlib-ng/build-amd64 && mkdir -p zlib-ng/build-amd64 && (cd zlib-ng/build-amd64 && cmake -DZLIB_COMPAT=ON -DBUILD_TESTING=OFF -DCMAKE_POSITION_INDEPENDENT_CODE=ON -DCMAKE_SYSTEM_NAME=Linux -DCMAKE_SYSTEM_PROCESSOR=x86_64 -DCMAKE_C_COMPILER=x86_64-linux-gnu-gcc -DCMAKE_BUILD_TYPE=Release .. && make -j$$(nproc)); \
		fi; \
		odin build src -build-mode:obj -target:linux_amd64 -out:fixate_core_amd64.o $(ODIN_FLAGS) && \
		x86_64-linux-gnu-gcc -shared -o libfixate_core_amd64.so fixate_core_amd64.o zlib-ng/build-amd64/libz.a -lpthread; \
	else \
		echo "Skipping x86_64 cross-compile (x86_64-linux-gnu-gcc not found)"; \
	fi

fixate_core.dll: src/*.odin src/*/*.odin
	@if command -v x86_64-w64-mingw32-gcc >/dev/null 2>&1; then \
		echo "Found x86_64-w64-mingw32-gcc, building Windows library..."; \
		if [ ! -d "$(ZLIB_DIR)" ]; then \
			git clone --depth 1 https://github.com/zlib-ng/zlib-ng.git $(ZLIB_DIR); \
		fi; \
		if [ ! -f zlib-ng/build-win64/libz.a ]; then \
			rm -rf zlib-ng/build-win64 && mkdir -p zlib-ng/build-win64 && (cd zlib-ng/build-win64 && cmake -DZLIB_COMPAT=ON -DBUILD_TESTING=OFF -DCMAKE_POSITION_INDEPENDENT_CODE=ON -DCMAKE_SYSTEM_NAME=Windows -DCMAKE_C_COMPILER=x86_64-w64-mingw32-gcc -DCMAKE_CXX_COMPILER=x86_64-w64-mingw32-g++ -DCMAKE_BUILD_TYPE=Release .. && make -j$$(nproc)); \
		fi; \
		odin build src -build-mode:obj -target:windows_amd64 -out:fixate_core_win64.o $(ODIN_FLAGS) && \
		x86_64-w64-mingw32-gcc -shared -o fixate_core.dll fixate_core_win64.o zlib-ng/build-win64/libz.a -lbcrypt -lsynchronization -lntdll; \
	else \
		echo "Skipping Windows cross-compile (x86_64-w64-mingw32-gcc not found)"; \
	fi

libfixate_core_darwin_amd64.dylib: src/*.odin src/*/*.odin
	@if command -v x86_64-apple-darwin-clang >/dev/null 2>&1; then \
		echo "Found x86_64-apple-darwin-clang, building macOS x86_64 library..."; \
		odin build src -build-mode:obj -target:darwin_amd64 -out:fixate_core_darwin_amd64.o $(ODIN_FLAGS) && \
		x86_64-apple-darwin-clang -shared -o libfixate_core_darwin_amd64.dylib fixate_core_darwin_amd64.o -lpthread; \
	elif command -v x86_64-apple-darwin20.4-clang >/dev/null 2>&1; then \
		echo "Found x86_64-apple-darwin20.4-clang, building macOS x86_64 library..."; \
		odin build src -build-mode:obj -target:darwin_amd64 -out:fixate_core_darwin_amd64.o $(ODIN_FLAGS) && \
		x86_64-apple-darwin20.4-clang -shared -o libfixate_core_darwin_amd64.dylib fixate_core_darwin_amd64.o -lpthread; \
	else \
		echo "Skipping macOS x86_64 build (Darwin cross-compiler not found)"; \
	fi

libfixate_core_darwin_arm64.dylib: src/*.odin src/*/*.odin
	@if command -v aarch64-apple-darwin-clang >/dev/null 2>&1; then \
		echo "Found aarch64-apple-darwin-clang, building macOS arm64 library..."; \
		odin build src -build-mode:obj -target:darwin_arm64 -out:fixate_core_darwin_arm64.o $(ODIN_FLAGS) && \
		aarch64-apple-darwin-clang -shared -o libfixate_core_darwin_arm64.dylib fixate_core_darwin_arm64.o -lpthread; \
	elif command -v aarch64-apple-darwin20.4-clang >/dev/null 2>&1; then \
		echo "Found aarch64-apple-darwin20.4-clang, building macOS arm64 library..."; \
		odin build src -build-mode:obj -target:darwin_arm64 -out:fixate_core_darwin_arm64.o $(ODIN_FLAGS) && \
		aarch64-apple-darwin20.4-clang -shared -o libfixate_core_darwin_arm64.dylib fixate_core_darwin_arm64.o -lpthread; \
	else \
		echo "Skipping macOS arm64 build (Darwin cross-compiler not found)"; \
	fi

test: $(ZLIB_STATIC)
	odin test src -extra-linker-flags:"$(ZLIB_STATIC) -lpthread"

clean:
	rm -f libfixate_core.so libfixate_core_amd64.so libfixate_core_arm64.so fixate_core.dll libfixate_core_darwin_amd64.dylib libfixate_core_darwin_arm64.dylib fixate_generator *.o
	rm -rf $(ZLIB_DIR)/build zlib-ng/build-arm64 zlib-ng/build-win64
