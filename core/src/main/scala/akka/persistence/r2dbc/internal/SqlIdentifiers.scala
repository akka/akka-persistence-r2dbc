/*
 * Copyright (C) 2022 - 2025 Lightbend Inc. <https://akka.io>
 */

package akka.persistence.r2dbc.internal

import akka.annotation.InternalApi

/**
 * INTERNAL API
 */
@InternalApi
private[r2dbc] object SqlIdentifiers {

  /**
   * Quote an identifier, such as a schema or table name, so that the database uses it exactly as given, including its
   * case. The double quote is the standard SQL identifier quote, supported by Postgres, Yugabyte and H2.
   */
  def quote(identifier: String): String =
    "\"" + identifier.replace("\"", "\"\"") + "\""

  /**
   * The quoted name, qualified with the quoted schema if there is one.
   */
  def qualified(schema: Option[String], name: String): String =
    schema.map(quote(_) + ".").getOrElse("") + quote(name)
}
