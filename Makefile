.PHONY: all build build-native build-scala test test-native test-scala clean benchmark

all: build

build: build-native build-scala

build-native:
	$(MAKE) -C fixate-core all
	$(MAKE) -C fixate-core libfixate_core_arm64.so
	$(MAKE) -C fixate-core fixate_core.dll
	mkdir -p fixate-spark/src/main/resources/natives/linux_x64
	cp fixate-core/libfixate_core.so fixate-spark/src/main/resources/natives/linux_x64/libfixate_core.so
	@if [ -f fixate-core/libfixate_core_arm64.so ]; then \
		mkdir -p fixate-spark/src/main/resources/natives/linux_arm64; \
		cp fixate-core/libfixate_core_arm64.so fixate-spark/src/main/resources/natives/linux_arm64/libfixate_core.so; \
	fi
	@if [ -f fixate-core/fixate_core.dll ]; then \
		mkdir -p fixate-spark/src/main/resources/natives/windows_x64; \
		cp fixate-core/fixate_core.dll fixate-spark/src/main/resources/natives/windows_x64/fixate_core.dll; \
	fi

build-scala: build-native
	cd fixate-spark && mvn compile

test: test-native test-scala

test-native:
	$(MAKE) -C fixate-core test

test-scala: build-native
	cd fixate-spark && mvn test

BENCHMARK_SIZE ?= 3
BENCHMARK_BASELINE ?= true

benchmark: build-native
	cd fixate-spark && JAVA_HOME=/usr/lib/jvm/java-21-openjdk PATH=/usr/lib/jvm/java-21-openjdk/bin:$$PATH MAVEN_OPTS="-Dlog4j2.configurationFile=target/test-classes/log4j2-test.xml --enable-preview --enable-native-access=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/sun.nio.cs=ALL-UNNAMED --add-opens=java.base/sun.security.action=ALL-UNNAMED --add-opens=java.security/java.security=ALL-UNNAMED" mvn test-compile exec:java -Dexec.mainClass="io.codeberg.hectormiguel.spark.fixate.PerformanceBenchmark" -Dexec.classpathScope=test -Dbenchmark.size.gb=$(BENCHMARK_SIZE) -Dbenchmark.run.baseline=$(BENCHMARK_BASELINE)

clean:
	$(MAKE) -C fixate-core clean
	cd fixate-spark && mvn clean
