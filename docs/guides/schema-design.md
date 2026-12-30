# Designing an actor's schema

Every actor has its own SQLite database, so migrations work differently from
one shared database:

| | One shared database | godo |
| --- | --- | --- |
| When a migration runs | Once, at deployment | Per actor, in its next committed write |
| Versions in use | One | Many; an idle actor can stay old for years |
| When it fails | The deployment fails | SQL that fails on an empty database stops the app from starting. If it fails only on some data, the app starts and those actors fail on their next request |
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

If you read and write the whole state together, one value in a single row is enough.
Prefer protobuf, which keeps fields added by a newer build.

### Rules for JSON fields

JSON moves the schema into your code; it does not remove it.

- **Handle a missing field.** Old rows do not have it. Give it a default.
- **Keep fields you do not know.** Change single fields with `json_set`. Decoding
  into a Go struct and writing it back drops fields added by a newer build, which
  loses data during a rollout or rollback. Wrap objects, arrays and booleans in
  `json(?)`, or `json_set` stores them as strings or numbers.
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

Keep each migration in its own SQL file, in the
[actor's package](embedding.md#lay-out-an-actor-package).

- **Append only.** Never edit, reorder or remove a deployed migration. Only
  [some formatting may change](../reference/compatibility.md#sqlite-migrations), so keep
  SQL formatters away from it.
- **Prefer additions:** a table, an index, or a column that is nullable or has a
  constant default.
- **Expect any existing data.** The [startup dry run](../reference/compatibility.md#sqlite-migrations)
  uses an empty database, so [test with old rows](testing.md#test-your-own-actors),
  including duplicates and `NULL`s. These work on an empty table but can fail on an
  actor with rows: `ADD COLUMN` with `NOT NULL` and no default, with a computed default
  such as `CURRENT_TIMESTAMP`, with `REFERENCES` and a non-null default, with a
  `CHECK` that the default breaks, or with `STORED`; and a `UNIQUE` index over duplicates.
- **Test on filled actors.** Write with the old list, open the same `godotest.Store`
  with the new one, then read and write: some failures appear only on the write.
- **Keep them small and cheap.** They run inside a caller's request, and reads repeat
  them until the actor is written. An actor runs all its missing migrations in one
  transaction, so splitting a large change does not help. If together they change more
  than 8 MiB or run too long, [they can never be saved](../operations/operations.md#failing-migrations).
  An index counts too. For large tables, create a new table with its indexes and copy
  the rows in later writes.
- **Do not drop a table that others reference.** That can
  [delete their rows](#change-a-constraint-or-type), without an error.
- **Keep them deterministic.** Do not use the current time or random values.
- **Change the schema only in migrations,** never in a handler. godo cannot see or
  compare those changes.
- **Remove in two releases.** Stop using a column first; drop it once you no longer
  need to roll back. `DROP COLUMN` rewrites every row, so on a large table leave the
  unused column in place.

To undo a migration, see [rollback](../reference/compatibility.md#rollback).

### Change a constraint or type

These need no copy of the table, but fail if an existing row breaks the new rule:

```sql
ALTER TABLE orders ADD CONSTRAINT status_set CHECK(status <> '');
ALTER TABLE orders ALTER COLUMN status SET NOT NULL;
```

`DROP CONSTRAINT status_set` and `ALTER COLUMN status DROP NOT NULL` undo them. For
`UNIQUE`, create a unique index.

Other changes, such as a type, a primary key or a foreign key, need a new table. Avoid
that for a table that others reference. Foreign keys are always on, and a migration
cannot turn them off, so dropping the old table deletes `ON DELETE CASCADE` rows and
clears `ON DELETE SET NULL` references, without an error.

If you must, copy **every** table that references it, and every table that references
those. Each copy must reference the **new** table, or its rows are lost too. List every
column, since one you leave out is lost. Drop views on these tables first. Here, only
`items` references `orders`:

```sql
CREATE TABLE new_orders(
  id     TEXT PRIMARY KEY,
  status TEXT NOT NULL,
  data   TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(data))
) STRICT;
INSERT INTO new_orders(id, status, data) SELECT id, status, data FROM orders;
CREATE TABLE new_items(
  id       TEXT PRIMARY KEY,
  order_id TEXT NOT NULL REFERENCES new_orders(id) ON DELETE CASCADE
);
INSERT INTO new_items(id, order_id) SELECT id, order_id FROM items;
DROP TABLE items;
DROP TABLE orders;
ALTER TABLE new_orders RENAME TO orders; -- also updates the reference in new_items
ALTER TABLE new_items RENAME TO items;
```

Then create their indexes, triggers and views again. In a test, compare the rows of
every table before and after.

## Long histories

An actor runs only the migrations it is missing. A new actor needs them all, and
repeats them on every read until its first write.

godo does not squash migrations: an idle actor may still need the old ones. Leave
deployed migrations where they are. If you move one to a file, copy it byte for byte:
many editors add a final newline, which
[can stop the app from starting](../reference/compatibility.md#sqlite-migrations).

The [hard limit](storage.md#migration-history) is about 800 per namespace, and also about
800 across all namespaces of a clustered server.
