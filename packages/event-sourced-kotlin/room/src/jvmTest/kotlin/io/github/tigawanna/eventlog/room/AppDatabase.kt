package io.github.tigawanna.eventlog.room

import androidx.room3.ColumnTypeConverter
import androidx.room3.ColumnTypeConverters
import androidx.room3.Dao
import androidx.room3.Database
import androidx.room3.Entity
import androidx.room3.ForeignKey
import androidx.room3.Index
import androidx.room3.Insert
import androidx.room3.OnConflictStrategy
import androidx.room3.PrimaryKey
import androidx.room3.Query
import androidx.room3.RoomDatabase
import androidx.room3.Transaction
import androidx.room3.Update
import androidx.room3.Upsert
import io.github.tigawanna.eventlog.ColumnDefinition
import io.github.tigawanna.eventlog.ColumnKind
import io.github.tigawanna.eventlog.TableDefinition
import kotlinx.coroutines.flow.Flow
import kotlinx.serialization.json.Json

@Entity(tableName = "lists")
data class TodoList(@PrimaryKey val id: String, val name: String)

@Entity(
    tableName = "todos",
    foreignKeys = [
        ForeignKey(TodoList::class, ["id"], ["listId"], onDelete = ForeignKey.CASCADE),
    ],
    indices = [Index("listId")],
)
data class Todo(
    @PrimaryKey val id: String,
    val title: String,
    val listId: String? = null,
    val isDone: Boolean = false,
    val tags: List<String> = emptyList(),
)

/** Its foreign key is only checked when the transaction commits. */
@Entity(
    tableName = "notes",
    foreignKeys = [ForeignKey(TodoList::class, ["id"], ["listId"], deferred = true)],
    indices = [Index("listId")],
)
data class Note(@PrimaryKey(autoGenerate = true) val id: Long, val listId: String)

/** What version 1 of the app had: todos with a `priority`. */
@Entity(
    tableName = "todos",
    foreignKeys = [
        ForeignKey(TodoList::class, ["id"], ["listId"], onDelete = ForeignKey.CASCADE),
    ],
    indices = [Index("listId")],
)
data class TodoWithPriority(
    @PrimaryKey val id: String,
    val title: String,
    val listId: String? = null,
    val isDone: Boolean = false,
    val tags: List<String> = emptyList(),
    val priority: Int = 0,
)

class Converters {
    @ColumnTypeConverter
    fun tagsToJson(tags: List<String>): String = Json.encodeToString(tags)

    @ColumnTypeConverter
    fun tagsFromJson(json: String): List<String> = Json.decodeFromString(json)
}

@Dao
interface TodoDao {
    @Insert suspend fun insert(todo: Todo)

    @Insert(onConflict = OnConflictStrategy.REPLACE) suspend fun insertOrReplace(todo: Todo)

    @Upsert suspend fun upsert(todo: Todo)

    @Upsert suspend fun upsertAll(todos: List<Todo>)

    @Update suspend fun update(todo: Todo)

    @Query("DELETE FROM todos WHERE id = :id") suspend fun delete(id: String)

    @Query("SELECT * FROM todos ORDER BY id") suspend fun all(): List<Todo>

    @Query("SELECT * FROM todos ORDER BY id") fun watchAll(): Flow<List<Todo>>

    @Insert suspend fun insertList(list: TodoList)

    @Query("DELETE FROM lists WHERE id = :id") suspend fun deleteList(id: String)

    @Query("SELECT * FROM lists ORDER BY id") suspend fun lists(): List<TodoList>

    @Query("SELECT * FROM notes ORDER BY id") suspend fun notes(): List<Note>

    @Transaction
    suspend fun insertListWithTodo(list: TodoList, todo: Todo) {
        insertList(list)
        insert(todo)
    }
}

@Dao
interface OldTodoDao {
    @Insert suspend fun insert(todo: TodoWithPriority)

    @Insert suspend fun insertList(list: TodoList)
}

const val APP_VERSION = 2

@Database([TodoList::class, Todo::class, Note::class], version = APP_VERSION, exportSchema = false)
@ColumnTypeConverters(Converters::class)
abstract class AppDatabase : RoomDatabase() {
    abstract fun todos(): TodoDao
}

@Database([TodoList::class, TodoWithPriority::class, Note::class], version = 1, exportSchema = false)
@ColumnTypeConverters(Converters::class)
abstract class OldAppDatabase : RoomDatabase() {
    abstract fun todos(): OldTodoDao
}

val appTables = listOf(
    TableDefinition("lists"),
    TableDefinition(
        "todos",
        columns = mapOf(
            "isDone" to ColumnDefinition(kind = ColumnKind.Boolean),
            "tags" to ColumnDefinition(kind = ColumnKind.Json),
        ),
    ),
    TableDefinition("notes"),
)
