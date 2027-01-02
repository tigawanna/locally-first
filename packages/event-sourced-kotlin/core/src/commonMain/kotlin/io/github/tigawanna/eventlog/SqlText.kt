package io.github.tigawanna.eventlog

import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonPrimitive

internal fun quoteIdentifier(name: String): String = "\"${name.replace("\"", "\"\"")}\""

internal fun quoteText(text: String): String = "'${text.replace("'", "''")}'"

/** The time in milliseconds. `unixepoch('subsec')` would need SQLite 3.42. */
internal const val NOW_IN_MILLISECONDS: String =
    "CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)"

/** Values per statement. JSON keeps the number of bound parameters at one. */
private const val VALUES_PER_STATEMENT = 500

/**
 * Runs a query once per chunk of `values`, which it reads as the table `wanted`:
 * `SELECT … FROM wanted CROSS JOIN rows ON rows.key = wanted.value`.
 */
internal suspend fun SqlExecutor.selectForMany(
    sql: String,
    values: Collection<JsonElement>,
    vararg params: Any?,
): List<SqlRow> = values.chunked(VALUES_PER_STATEMENT).flatMap { chunk ->
    execute(
        "WITH wanted AS (SELECT value FROM json_each(?)) $sql",
        JsonArray(chunk).toString(),
        *params,
    )
}

/** One item of a JSON parameter, read in SQL as `item.value ->> '$[0]'` and so on. */
internal fun jsonItem(vararg values: Any?): JsonArray = JsonArray(
    values.map { value ->
        when (value) {
            null -> JsonNull
            is RowKey -> value.json
            is Number -> JsonPrimitive(value)
            else -> JsonPrimitive(value.toString())
        }
    },
)
