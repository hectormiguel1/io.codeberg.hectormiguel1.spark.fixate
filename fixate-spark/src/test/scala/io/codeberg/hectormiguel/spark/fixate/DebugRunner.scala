package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._
import java.io.{File, FileOutputStream}
import java.util.zip.GZIPOutputStream

object DebugRunner {
  def main(args: Array[String]): Unit = {
    println("=== DebugRunner Starting ===")
    
    val spark = SparkSession.builder()
      .appName("DebugRunner")
      .master("local[1]")
      .getOrCreate()
      
    try {
      val tempDir = new File(System.getProperty("java.io.tmpdir"), "debug-fixate")
      tempDir.mkdirs()
      val file = new File(tempDir, "complex_types.gz")
      
      val fos = new FileOutputStream(file)
      val gzos = new GZIPOutputStream(fos)
      gzos.write("001Alice030040050\n002Bob  025060070\n".getBytes("UTF-8"))
      gzos.close()
      fos.close()
      
      val infoSchema = new StructType()
        .add("name", StringType, false, new MetadataBuilder().putLong("length", 5).build())
        .add("age", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())

      val scoresSchema = ArrayType(IntegerType, false)
      val scoresMetadata = new MetadataBuilder()
        .putLong("array_count", 2)
        .putLong("element_length", 3)
        .build()

      val schema = new StructType()
        .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
        .add("info", infoSchema, false, new MetadataBuilder().putLong("offset", 3).putLong("length", 8).build())
        .add("scores", scoresSchema, false, scoresMetadata)

      println("Reading data with schema:")
      schema.printTreeString()
      
      val df = spark.read
        .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
        .schema(schema)
        .load(file.getAbsolutePath)
        
      val rows = df.collect()
      println(s"Successfully collected ${rows.length} rows:")
      rows.foreach(println)
      
    } catch {
      case e: Throwable =>
        e.printStackTrace()
    } finally {
      spark.stop()
    }
  }
}
