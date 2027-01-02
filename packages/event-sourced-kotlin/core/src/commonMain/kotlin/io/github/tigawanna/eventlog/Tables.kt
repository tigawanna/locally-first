package io.github.tigawanna.eventlog

/** How a column travels in an event. */
public enum class ColumnKind {
    /** Text and numbers as they are. */
    Plain,

    /** 1 and 0 become `true` and `false`. */
    Boolean,

    /** Text that holds JSON is sent as the value it describes. */
    Json,

    /** Bytes are sent as hex. */
    Blob,
}

public data class ColumnDefinition(
    /** The name of the field in events. Defaults to the column name. */
    val field: String? = null,
    /**
     * Defaults to what the declared type says: `BOOLEAN`, `JSON` and `BLOB` are recognised. Room
     * declares booleans as `INTEGER` and converted values as `TEXT`, so name the kind of those.
     */
    val kind: ColumnKind? = null,
    /** `false` keeps the column on this device. */
    val isSynced: Boolean = true,
)

/** A table to sync. */
public data class TableDefinition(
    /** The name used in events, which is the same on every device. */
    val collectionId: String,
    /** The table in SQLite. */
    val table: String = collectionId,
    /** The column that identifies a row on every device. Defaults to the primary key. */
    val key: String? = null,
    /** Only the columns that need more than their own name. */
    val columns: Map<String, ColumnDefinition> = emptyMap(),
)

internal data class SyncedColumn(val name: String, val field: String, val kind: ColumnKind)

internal enum class KeyType { Text, Number, Any }

internal data class SyncedTable(
    val collectionId: String,
    val table: String,
    val key: String,
    val keyType: KeyType,
    val columns: List<SyncedColumn>,
)

private fun kindOfDeclaredType(declaredType: String): ColumnKind {
    val type = declaredType.uppercase()
    return when {
        type.startsWith("BOOL") -> ColumnKind.Boolean
        type.startsWith("JSON") -> ColumnKind.Json
        type.startsWith("BLOB") -> ColumnKind.Blob
        else -> ColumnKind.Plain
    }
}

/** SQLite's own rules for which values a column keeps. */
private fun keyTypeOf(declaredType: String): KeyType {
    val type = declaredType.uppercase()
    return when {
        "INT" in type -> KeyType.Number
        "CHAR" in type || "CLOB" in type || "TEXT" in type -> KeyType.Text
        type == "" || "BLOB" in type -> KeyType.Any
        else -> KeyType.Number
    }
}

private suspend fun SqlExecutor.hasUniqueIndex(table: String, column: String): Boolean {
    val indexes = execute("PRAGMA index_list(${quoteIdentifier(table)})")
    return indexes.any { index ->
        if (index.long("unique") != 1L || index.long("partial") == 1L) return@any false
        val columns = execute("PRAGMA index_info(${quoteIdentifier(index.text("name"))})")
        columns.size == 1 && columns[0].textOrNull("name") == column
    }
}

/** Reads the columns of a declared table from the database and checks the definition. */
internal suspend fun SqlExecutor.describeTable(definition: TableDefinition): SyncedTable {
    val table = definition.table
    val infos = execute("PRAGMA table_xinfo(${quoteIdentifier(table)})")
    if (infos.isEmpty()) {
        throw TableSetupException(table, "it does not exist. Create it in a migration first.")
    }
    val primaryKeys = infos.filter { it.long("pk") > 0 }.map { it.text("name") }
    val key = definition.key
        ?: primaryKeys.singleOrNull()
        ?: throw TableSetupException(table, "it needs one key column. Add one, or name it with `key`.")
    val keyInfo = infos.find { it.text("name") == key }
        ?: throw TableSetupException(table, "it has no column \"$key\".")
    if (primaryKeys.singleOrNull() != key && !hasUniqueIndex(table, key)) {
        throw TableSetupException(table, "its key \"$key\" needs a unique index of its own.")
    }

    for (name in definition.columns.keys) {
        if (infos.none { it.text("name") == name }) {
            throw TableSetupException(table, "it has no column \"$name\".")
        }
    }
    if (definition.columns[key]?.isSynced == false) {
        throw TableSetupException(table, "its key \"$key\" must be part of its events.")
    }

    val columns = mutableListOf<SyncedColumn>()
    for (info in infos) {
        val name = info.text("name")
        val override = definition.columns[name]
        // SQLite computes generated columns itself.
        if (override?.isSynced == false || info.long("hidden") != 0L) continue
        val field = override?.field ?: name
        if (columns.any { it.field == field }) {
            throw TableSetupException(table, "two columns use the field \"$field\".")
        }
        columns += SyncedColumn(name, field, override?.kind ?: kindOfDeclaredType(info.text("type")))
    }
    return SyncedTable(
        collectionId = definition.collectionId,
        table = table,
        key = key,
        keyType = keyTypeOf(keyInfo.text("type")),
        columns = columns,
    )
}

/** The key as the column stores it, so that `1` and `"1"` name the same row when it does. */
internal fun SyncedTable.storedKey(key: RowKey): RowKey {
    if (keyType == KeyType.Text && !key.isText) return RowKey(key.toString())
    if (keyType != KeyType.Number || !key.isText) return key
    val text = key.toString().trim()
    val long = text.toLongOrNull()
    if (long != null) return RowKey(long)
    val double = text.toDoubleOrNull()
    if (double == null || !double.isFinite()) return key
    return RowKey.fromSql(double)
}

private fun eventValueSql(column: SyncedColumn, source: String): String {
    val value = "$source.${quoteIdentifier(column.name)}"
    return when (column.kind) {
        ColumnKind.Plain -> value
        ColumnKind.Boolean ->
            "json(CASE WHEN $value IS NULL THEN 'null' WHEN $value THEN 'true' ELSE 'false' END)"
        // Text that is not JSON is sent as text. An error here would refuse the app's write.
        ColumnKind.Json -> "json(CASE WHEN json_valid($value) THEN $value ELSE json_quote($value) END)"
        ColumnKind.Blob -> "CASE WHEN $value IS NULL THEN NULL ELSE hex($value) END"
    }
}

/** Older SQLite versions allow 100 arguments per function. */
private const val FIELDS_PER_OBJECT = 48

/** SQL for a whole row as JSON text. `source` is `NEW`, `OLD` or a table alias. */
internal fun SyncedTable.rowAsJsonSql(source: String): String {
    val objects = columns.chunked(FIELDS_PER_OBJECT).map { part ->
        val fields = part.joinToString(", ") { "${quoteText(it.field)}, ${eventValueSql(it, source)}" }
        "json_object($fields)"
    }
    if (objects.size == 1) return objects[0]
    // `{"a":1}` and `{"b":2}` become `{"a":1,"b":2}`.
    val inner = objects.joinToString(" || ',' || ") { "substr($it, 2, length($it) - 2)" }
    return "('{' || $inner || '}')"
}

/** SQL for the stored value of a column, from `item.value`, which holds `{ k, p: payload }`. */
internal fun SyncedColumn.storedValueSql(): String {
    // Inside a quoted path segment SQLite reads JSON escapes.
    val path = quoteText("$.p.${jsonItem(field)[0]}")
    return when (kind) {
        ColumnKind.Json ->
            "CASE json_type(item.value, $path) WHEN 'null' THEN NULL ELSE item.value -> $path END"
        ColumnKind.Blob -> "unhex(json_extract(item.value, $path))"
        else -> "json_extract(item.value, $path)"
    }
}
