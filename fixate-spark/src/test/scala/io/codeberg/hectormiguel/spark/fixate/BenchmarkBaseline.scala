package io.codeberg.hectormiguel.spark.fixate

import java.io.File
import org.apache.spark.sql.{DataFrame, Encoder, Encoders, Row, SparkSession}
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema
import org.apache.spark.sql.types.StructType

object BenchmarkBaseline {

  /**
   * Constructs the baseline DataFrame by parsing compressed GZIP text lines 
   * using substring slicing on the JVM.
   */
  def buildBaseline(
      spark: SparkSession,
      schema: StructType,
      numFiles: Int,
      benchmarkDir: File
  ): DataFrame = {
    val baselineDfs = (1 to numFiles).map { fileIdx =>
      val path = new File(benchmarkDir, s"benchmark_wide_$fileIdx.gz").getAbsolutePath
      
      implicit val encoder: Encoder[Row] = Encoders.row(schema)
      
      spark.read.text(path).map { row =>
        val line = row.getString(0)
        val values = new Array[Any](200)
        var offset = 0
        
        // 1. 90 String columns (10 chars each)
        var colIdx = 0
        while (colIdx < 90) {
          if (line.length >= offset + 10) {
            values(colIdx) = line.substring(offset, offset + 10).trim
          } else {
            values(colIdx) = ""
          }
          offset += 10
          colIdx += 1
        }
        
        // 2. 90 Integer columns (8 chars each)
        while (colIdx < 180) {
          if (line.length >= offset + 8) {
            val s = line.substring(offset, offset + 8).trim
            values(colIdx) = if (s.isEmpty) 0 else s.toInt
          } else {
            values(colIdx) = 0
          }
          offset += 8
          colIdx += 1
        }
        
        // 3. 5 Struct columns (8 chars each)
        while (colIdx < 185) {
          if (line.length >= offset + 8) {
            val name = line.substring(offset, offset + 5).trim
            val ageStr = line.substring(offset + 5, offset + 8).trim
            val age = if (ageStr.isEmpty) 0 else ageStr.toInt
            values(colIdx) = Row(name, age)
          } else {
            values(colIdx) = Row("", 0)
          }
          offset += 8
          colIdx += 1
        }
        
        // 4. 5 Array columns (8 chars each)
        while (colIdx < 190) {
          val arr = new Array[Int](4)
          var e = 0
          while (e < 4) {
            val off = offset + e * 2
            if (line.length >= off + 2) {
              val s = line.substring(off, off + 2).trim
              arr(e) = if (s.isEmpty) 0 else s.toInt
            } else {
              arr(e) = 0
            }
            e += 1
          }
          values(colIdx) = arr.toSeq
          offset += 8
          colIdx += 1
        }
        
        // 5. 10 Array-of-Structs columns (8 chars each)
        while (colIdx < 200) {
          val arr = new Array[Row](2)
          var e = 0
          while (e < 2) {
            val off = offset + e * 4
            if (line.length >= off + 4) {
              val valStr = line.substring(off, off + 2).trim
              val valInt = if (valStr.isEmpty) 0 else valStr.toInt
              val code = line.substring(off + 2, off + 4).trim
              arr(e) = Row(valInt, code)
            } else {
              arr(e) = Row(0, "")
            }
            e += 1
          }
          values(colIdx) = arr.toSeq
          offset += 8
          colIdx += 1
        }
        
        new GenericRowWithSchema(values, schema).asInstanceOf[Row]
      }
    }
    baselineDfs.reduce(_.union(_))
  }
}
