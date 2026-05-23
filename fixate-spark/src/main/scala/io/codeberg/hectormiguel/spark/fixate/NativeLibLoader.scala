package io.codeberg.hectormiguel.spark.fixate

import java.io.InputStream
import java.lang.foreign._
import java.lang.invoke.MethodHandle
import java.nio.file.{Files, Paths, StandardCopyOption}

object NativeLibLoader {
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

  // Load the shared library from the JAR resources or workspace fallback
  private val libLookup: SymbolLookup = {
    val resourcePath = s"/natives/$platformDir/$libName"
    val stream: InputStream = getClass.getResourceAsStream(resourcePath)
    
    if (stream == null) {
      // Fallback for local development/tests
      val cwd = Paths.get("").toAbsolutePath
      val paths = Seq(
        cwd.resolve(libName),
        cwd.resolve(s"fixate-core/$libName"),
        Paths.get("/home/hectorr/Development/fixate-spark/fixate-core").resolve(libName)
      )
      paths.find(p => Files.exists(p)) match {
        case Some(path) =>
          System.load(path.toString)
          SymbolLookup.libraryLookup(path, Arena.global())
        case None =>
          // Fallback to loading from system defaults
          System.loadLibrary("fixate_core")
          SymbolLookup.loaderLookup()
      }
    } else {
      try {
        val tempFile = Files.createTempFile("libfixate_core-", s"-$libName")
        tempFile.toFile.deleteOnExit()
        Files.copy(stream, tempFile, StandardCopyOption.REPLACE_EXISTING)
        System.load(tempFile.toAbsolutePath.toString)
        SymbolLookup.libraryLookup(tempFile, Arena.global())
      } finally {
        stream.close()
      }
    }
  }

  private def findAddress(name: String): MemorySegment = {
    libLookup.find(name).orElseThrow(() => new UnsatisfiedLinkError(s"Symbol $name not found"))
  }

  // downcall handle for fixate_get_required_memory_size
  val fixate_get_required_memory_size: MethodHandle = linker.downcallHandle(
    findAddress("fixate_get_required_memory_size"),
    FunctionDescriptor.of(
      ValueLayout.JAVA_LONG, // returns int
      ValueLayout.ADDRESS,   // blueprint: ^FieldDefinition
      ValueLayout.ADDRESS,   // header_blueprint: ^FieldDefinition
      ValueLayout.ADDRESS,   // trailer_blueprint: ^FieldDefinition
      ValueLayout.ADDRESS,   // config: ^EngineConfig
      ValueLayout.JAVA_INT,  // pool_capacity: i32
      ValueLayout.JAVA_LONG, // rb1_size: int
      ValueLayout.JAVA_LONG, // rb2_slots: int
      ValueLayout.JAVA_INT,  // limit: i32
      ValueLayout.JAVA_INT,  // filter_count: i32
      ValueLayout.ADDRESS    // filters: ^FilterDefinition
    )
  )

  // downcall handle for fixate_initialize
  val fixate_initialize: MethodHandle = linker.downcallHandle(
    findAddress("fixate_initialize"),
    FunctionDescriptor.of(
      ValueLayout.ADDRESS,   // returns rawptr (engine handle)
      ValueLayout.ADDRESS,   // blueprint: ^FieldDefinition
      ValueLayout.ADDRESS,   // header_blueprint: ^FieldDefinition
      ValueLayout.ADDRESS,   // trailer_blueprint: ^FieldDefinition
      ValueLayout.ADDRESS,   // config: ^EngineConfig
      ValueLayout.JAVA_INT,  // pool_capacity: i32
      ValueLayout.JAVA_LONG, // rb1_size: int/i64
      ValueLayout.JAVA_LONG, // rb2_slots: int/i64
      ValueLayout.JAVA_BYTE, // delimiter: u8
      ValueLayout.ADDRESS,   // arena_ptr: rawptr
      ValueLayout.JAVA_LONG, // arena_size: int
      ValueLayout.JAVA_INT,  // limit: i32
      ValueLayout.JAVA_INT,  // filter_count: i32
      ValueLayout.ADDRESS    // filters: ^FilterDefinition
    )
  )

  // downcall handle for fixate_destroy
  val fixate_destroy: MethodHandle = linker.downcallHandle(
    findAddress("fixate_destroy"),
    FunctionDescriptor.ofVoid(
      ValueLayout.ADDRESS // engine: rawptr
    )
  )

  // downcall handle for fixate_get_raw_buffer_address
  val fixate_get_raw_buffer_address: MethodHandle = linker.downcallHandle(
    findAddress("fixate_get_raw_buffer_address"),
    FunctionDescriptor.of(
      ValueLayout.ADDRESS, // returns uintptr (RB1 header address)
      ValueLayout.ADDRESS  // engine: rawptr
    )
  )

  // downcall handle for fixate_notify_pushed
  val fixate_notify_pushed: MethodHandle = linker.downcallHandle(
    findAddress("fixate_notify_pushed"),
    FunctionDescriptor.ofVoid(
      ValueLayout.ADDRESS // engine: rawptr
    )
  )

  // downcall handle for fixate_signal_eof
  val fixate_signal_eof: MethodHandle = linker.downcallHandle(
    findAddress("fixate_signal_eof"),
    FunctionDescriptor.ofVoid(
      ValueLayout.ADDRESS // engine: rawptr
    )
  )

  // downcall handle for fixate_get_output_buffer_address
  val fixate_get_output_buffer_address: MethodHandle = linker.downcallHandle(
    findAddress("fixate_get_output_buffer_address"),
    FunctionDescriptor.of(
      ValueLayout.ADDRESS, // returns uintptr (RB2 header address)
      ValueLayout.ADDRESS  // engine: rawptr
    )
  )

  // downcall handle for fixate_next_row
  val fixate_next_row: MethodHandle = linker.downcallHandle(
    findAddress("fixate_next_row"),
    FunctionDescriptor.of(
      ValueLayout.ADDRESS, // returns row_ptr: rawptr
      ValueLayout.ADDRESS, // engine: rawptr
      ValueLayout.ADDRESS  // out_size: ^i32
    )
  )

  // downcall handle for fixate_get_metrics
  val fixate_get_metrics: MethodHandle = linker.downcallHandle(
    findAddress("fixate_get_metrics"),
    FunctionDescriptor.ofVoid(
      ValueLayout.ADDRESS, // engine: rawptr
      ValueLayout.ADDRESS  // out: ^MetricsStruct
    )
  )

  // downcall handle for fixate_get_column_cycles
  val fixate_get_column_cycles: MethodHandle = linker.downcallHandle(
    findAddress("fixate_get_column_cycles"),
    FunctionDescriptor.ofVoid(
      ValueLayout.ADDRESS, // engine: rawptr
      ValueLayout.ADDRESS  // out_cycles: ^u64
    )
  )
}
