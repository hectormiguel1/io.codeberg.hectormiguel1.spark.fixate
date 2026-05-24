package io.codeberg.hectormiguel.spark.fixate.config

import java.util.Map
import org.slf4j.LoggerFactory

/**
 * Helper object for retrieving configuration options with fallback support.
 */
object FixateOptionHelper {
  private val logger = LoggerFactory.getLogger(FixateOptionHelper.getClass)

  /**
   * Retrieves a configuration value checking the canonical key first, then a legacy key,
   * falling back to a default value if neither is present.
   *
   * @param options The map of options.
   * @param canonicalKey The preferred key.
   * @param legacyKey The deprecated fallback key.
   * @param defaultValue The default value.
   * @return The resolved configuration option string.
   */
  def getOption(options: Map[String, String], canonicalKey: String, legacyKey: String, defaultValue: String): String = {
    if (options.containsKey(canonicalKey)) {
      options.get(canonicalKey)
    } else if (options.containsKey(legacyKey)) {
      logger.warn(s"Option '$legacyKey' is deprecated. Please use the canonical snake_case option '$canonicalKey' instead.")
      options.get(legacyKey)
    } else {
      defaultValue
    }
  }
}
