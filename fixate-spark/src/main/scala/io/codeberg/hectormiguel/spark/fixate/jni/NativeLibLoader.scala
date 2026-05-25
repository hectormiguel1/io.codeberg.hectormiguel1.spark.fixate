package io.codeberg.hectormiguel.spark.fixate.jni

import java.io.InputStream
import java.lang.foreign._
import java.lang.invoke.MethodHandle
import java.nio.file.{Files, StandardCopyOption}

import org.slf4j.LoggerFactory

/**
 * Handles off-heap FFI downcalls using the Panama API to interface with the native Odin engine library.
 */
object NativeLibLoader {
  private val logger = LoggerFactory.getLogger(getClass)
  private val linker = Linker.nativeLinker()

  private val (osName, osArch) = {
    val os = System.getProperty("os.name").toLowerCase
    val arch = System.getProperty("os.arch").toLowerCase
    (os, arch)
  }

  private val (platformDir, libName) = {
    if (osName.contains("linux")) {
      val dir = if (osArch.contains("arm") || osArch.contains("aarch64")) "linux_arm64" else "linux_x64"
      (dir, "libfixate_core.so")
    } else if (osName.contains("mac") || osName.contains("darwin")) {
      val dir = if (osArch.contains("arm") || osArch.contains("aarch64")) "osx_arm64" else "osx_x64"
      (dir, "libfixate_core.dylib")
    } else if (osName.contains("windows")) {
      ("windows_x64", "fixate_core.dll")
    } else {
      throw new UnsupportedOperationException(s"Unsupported platform: $osName ($osArch)")
    }
  }

  private val libLookup: SymbolLookup = {
    val resourcePath = s"/natives/$platformDir/$libName"
    val stream: InputStream = getClass.getResourceAsStream(resourcePath)
    
    if (stream == null) {
      throw new UnsatisfiedLinkError(s"Native library $resourcePath not found in JAR resources")
    } else {
      try {
        val tempFile = Files.createTempFile("libfixate_core-", s"-$libName")
        Files.copy(stream, tempFile, StandardCopyOption.REPLACE_EXISTING)
        System.load(tempFile.toAbsolutePath.toString)
        val lookup = SymbolLookup.libraryLookup(tempFile, Arena.global())

        // FIX-012: don't leak the extracted .so. deleteOnExit() never fires on long-lived
        // Spark executors (the JVM doesn't exit between tasks), so each restart accumulated a
        // stale temp library. On POSIX, unlink the file now: System.load has already mapped it
        // and the kernel keeps the mapping valid until the process exits, so the on-disk entry
        // is no longer needed. On Windows the loaded DLL stays locked on disk, so fall back to
        // deleteOnExit there.
        val isWindows = osName.contains("windows")
        if (isWindows) {
          tempFile.toFile.deleteOnExit()
        } else {
          try Files.deleteIfExists(tempFile)
          catch {
            case e: Exception =>
              // Mapping is live regardless; worst case is a single leftover temp file.
              tempFile.toFile.deleteOnExit()
              logger.warn(s"Could not unlink temp native library ${tempFile.toAbsolutePath}; " +
                s"falling back to deleteOnExit", e)
          }
        }
        logger.info(s"Loaded native library $resourcePath from ${tempFile.toAbsolutePath}")
        lookup
      } finally {
        stream.close()
      }
    }
  }

  private def findAddress(name: String): MemorySegment = {
    libLookup.find(name).orElseThrow(() => new UnsatisfiedLinkError(s"Symbol $name not found"))
  }

  /** MethodHandle for native `fixate_get_required_memory_size`. */
  val fixate_get_required_memory_size: MethodHandle = linker.downcallHandle(
    findAddress("fixate_get_required_memory_size"),
    FunctionDescriptor.of(
      ValueLayout.JAVA_LONG,
      ValueLayout.ADDRESS,
      ValueLayout.ADDRESS,
      ValueLayout.ADDRESS,
      ValueLayout.ADDRESS,
      ValueLayout.JAVA_LONG,
      ValueLayout.JAVA_INT,
      ValueLayout.JAVA_INT,
      ValueLayout.ADDRESS,
      ValueLayout.JAVA_LONG
    )
  )

  /** MethodHandle for native `fixate_initialize`. */
  val fixate_initialize: MethodHandle = linker.downcallHandle(
    findAddress("fixate_initialize"),
    FunctionDescriptor.of(
      ValueLayout.ADDRESS,
      ValueLayout.ADDRESS,
      ValueLayout.ADDRESS,
      ValueLayout.ADDRESS,
      ValueLayout.ADDRESS,
      ValueLayout.JAVA_LONG,
      ValueLayout.JAVA_BYTE,
      ValueLayout.ADDRESS,
      ValueLayout.JAVA_LONG,
      ValueLayout.JAVA_INT,
      ValueLayout.JAVA_INT,
      ValueLayout.ADDRESS,
      ValueLayout.JAVA_LONG
    )
  )

  /** MethodHandle for native `fixate_destroy`. */
  val fixate_destroy: MethodHandle = linker.downcallHandle(
    findAddress("fixate_destroy"),
    FunctionDescriptor.ofVoid(
      ValueLayout.ADDRESS
    )
  )

  /** MethodHandle for native `fixate_get_raw_buffer_address`. */
  val fixate_get_raw_buffer_address: MethodHandle = linker.downcallHandle(
    findAddress("fixate_get_raw_buffer_address"),
    FunctionDescriptor.of(
      ValueLayout.ADDRESS,
      ValueLayout.ADDRESS
    )
  )

  /** MethodHandle for native `fixate_notify_pushed`. */
  val fixate_notify_pushed: MethodHandle = linker.downcallHandle(
    findAddress("fixate_notify_pushed"),
    FunctionDescriptor.ofVoid(
      ValueLayout.ADDRESS
    )
  )

  /** MethodHandle for native `fixate_signal_eof`. */
  val fixate_signal_eof: MethodHandle = linker.downcallHandle(
    findAddress("fixate_signal_eof"),
    FunctionDescriptor.ofVoid(
      ValueLayout.ADDRESS
    )
  )

  /** MethodHandle for native `fixate_get_output_buffer_address`. */
  val fixate_get_output_buffer_address: MethodHandle = linker.downcallHandle(
    findAddress("fixate_get_output_buffer_address"),
    FunctionDescriptor.of(
      ValueLayout.ADDRESS,
      ValueLayout.ADDRESS
    )
  )

  /** MethodHandle for native `fixate_next_row`. */
  val fixate_next_row: MethodHandle = linker.downcallHandle(
    findAddress("fixate_next_row"),
    FunctionDescriptor.of(
      ValueLayout.ADDRESS,
      ValueLayout.ADDRESS,
      ValueLayout.ADDRESS
    )
  )

  /** MethodHandle for native `fixate_get_metrics`. */
  val fixate_get_metrics: MethodHandle = linker.downcallHandle(
    findAddress("fixate_get_metrics"),
    FunctionDescriptor.ofVoid(
      ValueLayout.ADDRESS,
      ValueLayout.ADDRESS
    )
  )

  /** MethodHandle for native `fixate_get_column_cycles`. */
  val fixate_get_column_cycles: MethodHandle = linker.downcallHandle(
    findAddress("fixate_get_column_cycles"),
    FunctionDescriptor.ofVoid(
      ValueLayout.ADDRESS,
      ValueLayout.ADDRESS
    )
  )

  /** MethodHandle for native `fixate_get_capabilities` (engine, out: EngineCapabilities*). */
  val fixate_get_capabilities: MethodHandle = linker.downcallHandle(
    findAddress("fixate_get_capabilities"),
    FunctionDescriptor.ofVoid(
      ValueLayout.ADDRESS,
      ValueLayout.ADDRESS
    )
  )

  /** MethodHandle for native `fixate_wait_for_space`. */
  val fixate_wait_for_space: MethodHandle = linker.downcallHandle(
    findAddress("fixate_wait_for_space"),
    FunctionDescriptor.ofVoid(
      ValueLayout.ADDRESS
    )
  )

  /** MethodHandle for native `fixate_next_rows` with critical option. */
  val fixate_next_rows: MethodHandle = linker.downcallHandle(
    findAddress("fixate_next_rows"),
    FunctionDescriptor.of(
      ValueLayout.JAVA_INT,
      ValueLayout.ADDRESS,
      ValueLayout.JAVA_INT,
      ValueLayout.ADDRESS,
      ValueLayout.ADDRESS
    ),
    Linker.Option.isTrivial()
  )

  /** MethodHandle for native `fixate_wait_for_data`. */
  val fixate_wait_for_data: MethodHandle = linker.downcallHandle(
    findAddress("fixate_wait_for_data"),
    FunctionDescriptor.ofVoid(
      ValueLayout.ADDRESS
    )
  )

  /** MethodHandle for native `fixate_set_aggregates` (engine, agg_count, agg_defs ptr). */
  val fixate_set_aggregates: MethodHandle = linker.downcallHandle(
    findAddress("fixate_set_aggregates"),
    FunctionDescriptor.ofVoid(
      ValueLayout.ADDRESS,
      ValueLayout.JAVA_INT,
      ValueLayout.ADDRESS
    )
  )

  /** MethodHandle for native `fixate_set_predicate_nodes` (engine, node_count, nodes ptr).
   *  Installs the V2 predicate tree (AND/OR/NOT over the leaf filters) post-initialize. */
  val fixate_set_predicate_nodes: MethodHandle = linker.downcallHandle(
    findAddress("fixate_set_predicate_nodes"),
    FunctionDescriptor.ofVoid(
      ValueLayout.ADDRESS,
      ValueLayout.JAVA_INT,
      ValueLayout.ADDRESS
    )
  )

  /** MethodHandle for native `fixate_set_sample` (engine, rate:double, seed:long).
   *  Configures pushed TABLESAMPLE (approximate deterministic Bernoulli). */
  val fixate_set_sample: MethodHandle = linker.downcallHandle(
    findAddress("fixate_set_sample"),
    FunctionDescriptor.ofVoid(
      ValueLayout.ADDRESS,
      ValueLayout.JAVA_DOUBLE,
      ValueLayout.JAVA_LONG
    )
  )

  /** MethodHandle for native `fixate_set_partition_short_circuit` (engine, enabled:bool).
   *  Enables first-record file pruning for a declared constant-per-file partition set. */
  val fixate_set_partition_short_circuit: MethodHandle = linker.downcallHandle(
    findAddress("fixate_set_partition_short_circuit"),
    FunctionDescriptor.ofVoid(
      ValueLayout.ADDRESS,
      ValueLayout.JAVA_BOOLEAN
    )
  )
}
