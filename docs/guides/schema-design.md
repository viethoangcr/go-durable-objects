# Designing an actor's schema

Every actor has its own SQLite database, so migrations work differently from
one shared database:

| | One shared database | godo |
| --- | --- | --- |
| When a migration runs | Once, at deployment | Per actor, in its next committed write |
| Versions in use | One | Many; an idle actor can stay old for years |
| When it fails | The deployment fails | Only the actors whose data breaks it fail |
| Undoing it | Down script | Append a migration that reverses it |
| Old migrations | Can be squashed | Must stay, since idle actors still need them |

So aim for **few, small migrations**.

## Choose what needs a column

Use columns for what the database must search, sort, join or enforce. Put
details that change often in one JSON column:

```sql
CREATE TABLE orders(
  id     TEXT PRIMARY KEY,
  status TEXT NOT NULL,
  data   TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(data))
);
```

| Use a column for | Use JSON for |
| --- | --- |
| Keys, status, amounts, times | Optional or rarely read details |
| Anything in `WHERE`, `ORDER BY` or a join | Settings, labels, provider-specific fields |
| Values that need `NOT NULL`, `UNIQUE` or a foreign key | Fields still changing between releases |

A new JSON field needs no migration, so every actor can use it at once:

```sql
SELECT coalesce(data->>'gift', 0) FROM orders WHERE id = ?;
UPDATE orders SET data = json_set(data, '$.gift', json('true')) WHERE id = ?;
```

If you read and write the whole state together, one JSON or protobuf value in a
single row is enough.

### Rules for JSON fields

JSON moves the schema into your code; it does not remove it.

- **Handle a missing field.** Old rows do not have it. Give it a default.
- **Keep fields you do not know.** Change single fields with `json_set`. Decoding
  into a Go struct and writing it back drops fields added by a newer build, which
  loses data during a rollout or rollback.
- **Never change what a field means.** Add a new name instead.
- **Validate in the handler.** SQLite checks only that the JSON is valid.
- **Keep values small.** Changing one field rewrites the whole value. Use a table
  for lists that grow.

### Move a field into a column later

When you need to search a JSON field, one migration is enough. A `VIRTUAL` column
is computed when read, so no row is rewritten:

```sql
ALTER TABLE orders ADD COLUMN customer TEXT
  GENERATED ALWAYS AS (data->>'customer') VIRTUAL;
CREATE INDEX orders_by_customer ON orders(customer);
```

## Write safe migrations

- **Append only.** Never edit, reorder or remove a deployed migration. Only
  [some formatting may change](../reference/compatibility.md#sqlite-migrations), so keep
  SQL formatters away from it.
- **Prefer additions:** a table, an index, or a column that is nullable or has a
  default.
- **Expect any existing data.** These work on an empty table but can fail on an
  actor with rows: `ADD COLUMN ... NOT NULL` without a default, `ADD COLUMN ...
  STORED`, and a `UNIQUE` index over duplicates. Test migrations on filled actors.
- **Keep them small and cheap.** They run inside a caller's request, and reads repeat
  them until the actor is written. One that changes more than 8 MiB or runs too long
  [can never be saved](../operations/operations.md#failing-migrations). Backfill large
  tables in later writes.
- **Keep them deterministic.** Do not use the current time or random values.
- **Change the schema only in migrations,** never in a handler. godo cannot see or
  compare those changes.
- **Remove in two releases.** Stop using a column first; drop it once you no longer
  need to roll back.

To undo a migration, see [rollback](../reference/compatibility.md#rollback).

## Long histories

An actor runs only the migrations it is missing, so mainly new actors pay for a
long history, once. In plain in-memory SQLite, 100 small migrations took about
3 ms and 300 took about 16 ms.

godo does not squash migrations: an idle actor may still need the old ones. If the
list gets long, move small changes to JSON and keep the migrations in ordered `.sql`
files. The [hard limit](storage.md#migration-history) is about 800 per namespace, or
about 400 across all namespaces of a clustered server.
