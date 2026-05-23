package io.codeberg.hectormiguel.spark.fixate

import java.util
import org.apache.spark.sql.connector.catalog._
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * Entry point for the Fixate fixed-width data source.
 * Hooked into Spark's DataSource V2 API.
 */
class FixateDataSource extends TableProvider {
  
  /**
   * Refuses to infer the schema. Fixate always requires an explicit schema.
   *
   * @param options Input option map.
   * @return Never returns, throws IllegalArgumentException.
   */
  override def inferSchema(options: CaseInsensitiveStringMap): StructType = {
    throw new IllegalArgumentException(
      "Fixate fixed-width data source requires a schema to be explicitly defined via .schema(...)"
    )
  }

  /**
   * Returns a scan table configured with the explicit schema.
   *
   * @param schema User specified table schema.
   * @param partitioning Partition configurations.
   * @param properties Table configuration parameters.
   * @return A FixateTable instance.
   */
  override def getTable(
      schema: StructType,
      partitioning: Array[Transform],
      properties: util.Map[String, String]
  ): Table = {
    new FixateTable(schema, properties)
  }

  /**
   * Tells Spark that this data source supports user-specified schema.
   *
   * @return True.
   */
  override def supportsExternalMetadata(): Boolean = true
}
