package io.codeberg.hectormiguel.spark.fixate

import java.util
import org.apache.spark.sql.connector.catalog._
import org.apache.spark.sql.connector.read._
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * Representation of a logical table for Fixate data source.
 *
 * @param schema The explicit table schema.
 * @param properties The configuration properties.
 */
class FixateTable(
    override val schema: StructType, 
    override val properties: util.Map[String, String]
) extends Table with SupportsRead {
  
  /**
   * Returns the name of the table.
   *
   * @return Table name string.
   */
  override def name(): String = "FixateTable"
  
  /**
   * Returns the capabilities of the table.
   *
   * @return A set of supported capabilities.
   */
  override def capabilities(): util.Set[TableCapability] = {
    util.EnumSet.of(TableCapability.BATCH_READ)
  }

  /**
   * Returns a scan builder for reading the table.
   *
   * @param options The case-insensitive scan options.
   * @return A ScanBuilder instance.
   */
  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
    new FixateScanBuilder(schema, options)
  }
}
