package io.github.tigawanna.eventlog

import kotlinx.serialization.KSerializer
import kotlinx.serialization.Serializable
import kotlinx.serialization.descriptors.SerialDescriptor
import kotlinx.serialization.encoding.Decoder
import kotlinx.serialization.encoding.Encoder
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.doubleOrNull
import kotlinx.serialization.json.longOrNull

/** Identifies a row on every device: text or a number, as the key column stores it. */
@Serializable(with = RowKeySerializer::class)
public class RowKey private constructor(internal val json: JsonPrimitive) {
    public constructor(text: String) : this(JsonPrimitive(text))

    public constructor(number: Long) : this(JsonPrimitive(number))

    internal val isText: Boolean get() = json.isString

    /** The key as a parameter of a statement. */
    internal val sqlValue: Any
        get() {
            if (json.isString) return json.content
            return json.longOrNull ?: json.doubleOrNull ?: json.content
        }

    override fun equals(other: Any?): Boolean = other is RowKey && other.json == json

    override fun hashCode(): Int = json.hashCode()

    override fun toString(): String = json.content

    internal companion object {
        /** `1`, `1.0` and `1e0` are one key, as they are for SQLite. */
        fun fromJson(value: JsonPrimitive): RowKey {
            if (value.isString) return RowKey(value)
            val long = value.longOrNull
            if (long != null) return RowKey(long)
            val double = value.doubleOrNull ?: return RowKey(value)
            return fromDouble(double)
        }

        fun fromSql(value: Any?): RowKey = when (value) {
            is String -> RowKey(value)
            is Long -> RowKey(value)
            is Double -> fromDouble(value)
            else -> throw IllegalStateException("A row key must be text or a number.")
        }

        private fun fromDouble(value: Double): RowKey {
            val long = value.toLong()
            if (long.toDouble() == value) return RowKey(long)
            return RowKey(JsonPrimitive(value))
        }
    }
}

internal object RowKeySerializer : KSerializer<RowKey> {
    override val descriptor: SerialDescriptor = JsonPrimitive.serializer().descriptor

    override fun serialize(encoder: Encoder, value: RowKey) {
        encoder.encodeSerializableValue(JsonPrimitive.serializer(), value.json)
    }

    override fun deserialize(decoder: Decoder): RowKey =
        RowKey.fromJson(decoder.decodeSerializableValue(JsonPrimitive.serializer()))
}
