.PHONY: all build build-native build-scala test test-native test-scala clean benchmark

all: build

build: build-native build-scala

HOST_ARCH := $(shell uname -m)

build-native:
	$(MAKE) -C fixate-core all
	$(MAKE) -C fixate-core libfixate_core_amd64.so
	$(MAKE) -C fixate-core libfixate_core_arm64.so
	$(MAKE) -C fixate-core fixate_core.dll
	$(MAKE) -C fixate-core libfixate_core_darwin_amd64.dylib
	$(MAKE) -C fixate-core libfixate_core_darwin_arm64.dylib
	# The host-native `all` output goes to the dir matching THIS machine's arch (x86_64 host
	# → linux_x64, arm64 host → linux_arm64); the other Linux arch comes from a cross target.
	@if [ "$(HOST_ARCH)" = "aarch64" ] || [ "$(HOST_ARCH)" = "arm64" ]; then \
		mkdir -p fixate-spark/src/main/resources/natives/linux_arm64; \
		cp fixate-core/libfixate_core.so fixate-spark/src/main/resources/natives/linux_arm64/libfixate_core.so; \
	else \
		mkdir -p fixate-spark/src/main/resources/natives/linux_x64; \
		cp fixate-core/libfixate_core.so fixate-spark/src/main/resources/natives/linux_x64/libfixate_core.so; \
	fi
	@if [ -f fixate-core/libfixate_core_amd64.so ]; then \
		mkdir -p fixate-spark/src/main/resources/natives/linux_x64; \
		cp fixate-core/libfixate_core_amd64.so fixate-spark/src/main/resources/natives/linux_x64/libfixate_core.so; \
	fi
	@if [ -f fixate-core/libfixate_core_arm64.so ]; then \
		mkdir -p fixate-spark/src/main/resources/natives/linux_arm64; \
		cp fixate-core/libfixate_core_arm64.so fixate-spark/src/main/resources/natives/linux_arm64/libfixate_core.so; \
	fi
	@if [ -f fixate-core/fixate_core.dll ]; then \
		mkdir -p fixate-spark/src/main/resources/natives/windows_x64; \
		cp fixate-core/fixate_core.dll fixate-spark/src/main/resources/natives/windows_x64/fixate_core.dll; \
	fi
	@if [ -f fixate-core/libfixate_core_darwin_amd64.dylib ]; then \
		mkdir -p fixate-spark/src/main/resources/natives/osx_x64; \
		cp fixate-core/libfixate_core_darwin_amd64.dylib fixate-spark/src/main/resources/natives/osx_x64/libfixate_core.dylib; \
	fi
	@if [ -f fixate-core/libfixate_core_darwin_arm64.dylib ]; then \
		mkdir -p fixate-spark/src/main/resources/natives/osx_arm64; \
		cp fixate-core/libfixate_core_darwin_arm64.dylib fixate-spark/src/main/resources/natives/osx_arm64/libfixate_core.dylib; \
	fi

build-scala: build-native
	cd fixate-spark && JAVA_HOME=/usr/lib/jvm/java-21-openjdk PATH=/usr/lib/jvm/java-21-openjdk/bin:$$PATH mvn compile

test: test-native test-scala

test-native:
	$(MAKE) -C fixate-core test

test-scala: build-native
	cd fixate-spark && JAVA_HOME=/usr/lib/jvm/java-21-openjdk PATH=/usr/lib/jvm/java-21-openjdk/bin:$$PATH mvn test

BENCHMARK_SIZE ?= 0.5
BENCHMARK_FILES ?= 5
BENCHMARK_BASELINE ?= true
BENCHMARK_BASELINE2 ?= false
BENCHMARK_LAYOUT ?= nested

benchmark: build-native
	cd fixate-spark && JAVA_HOME=/usr/lib/jvm/java-21-openjdk PATH=/usr/lib/jvm/java-21-openjdk/bin:$$PATH MAVEN_OPTS="-Dlog4j2.configurationFile=target/test-classes/log4j2-test.xml --enable-preview --enable-native-access=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/sun.nio.cs=ALL-UNNAMED --add-opens=java.base/sun.security.action=ALL-UNNAMED --add-opens=java.base/java.security=ALL-UNNAMED --add-opens=java.base/sun.util.calendar=ALL-UNNAMED" mvn test-compile exec:java -Dexec.mainClass="io.codeberg.hectormiguel.spark.fixate.PerformanceBenchmark" -Dexec.classpathScope=test -Dbenchmark.size.gb=$(BENCHMARK_SIZE) -Dbenchmark.num.files=$(BENCHMARK_FILES) -Dbenchmark.layout=$(BENCHMARK_LAYOUT) -Dbenchmark.run.baseline=$(BENCHMARK_BASELINE) -Dbenchmark.run.baseline2=$(BENCHMARK_BASELINE2)

clean:
	$(MAKE) -C fixate-core clean
	cd fixate-spark && mvn clean
