# Migration Guide

## Upgrading from 1.4.2 or earlier

### Schema and table names are quoted

The configured schema and table names are now quoted in all queries, so that names with for example upper case letters,
spaces, hyphens or reserved words can be used. This is a **potentially breaking change**. The database now uses the
names exactly as configured, including their case.

It applies to `akka.persistence.r2dbc.schema`, `journal.table`, `snapshot.table`, `state.table`,
`journal.custom-table` and `state.custom-table`.

Postgres and Yugabyte fold unquoted names to lower case. If a configured name contains upper case letters, for example
`table = "EventJournal"`, the existing table is named `eventjournal` and will no longer be found. Change the
configuration to use lower case, `table = "eventjournal"`.

H2 folds unquoted names to **upper** case. **Existing H2 file databases are affected even with the default
configuration**, because their tables are named `EVENT_JOURNAL`, `SNAPSHOT` and `DURABLE_STATE`. The tables are not
found, and new empty tables are created with lower case names. To keep using the existing data, configure the names in
upper case, including `schema` and custom tables if used:

```
akka.persistence.r2dbc {
  journal.table = "EVENT_JOURNAL"
  snapshot.table = "SNAPSHOT"
  state.table = "DURABLE_STATE"
}
```

In SQL that you write yourself, such as the H2 `additional-init` setting, unquoted references to the tables that H2 now
creates with lower case names must be quoted, for example `alter table "event_journal" ...`.

Also check that the configuration doesn't:

* include the quotes, for example `table = "\"EventJournal\""`. Remove them.
* include the schema in a table name, for example `table = "myschema.event_journal"`. Use the `schema` setting,
  which applies to all tables.

## 1.3.17 to 1.3.18

### SQL Server support removed
The SQL Server dialect has been removed, because the underlying R2DBC driver never became stable.

The `akka.persistence.r2dbc.sqlserver` configuration block no longer exists. A configuration that refers to it,
for example `akka.persistence.r2dbc.connection-factory = ${akka.persistence.r2dbc.sqlserver}`, will fail to load,
and `dialect = "sqlserver"` is rejected as an unknown dialect. Stay on 1.3.17 if you need SQL Server.

### Netty 4.2 and Reactor Core 3.8
The Postgres driver's networking stack has been updated to pick up Netty security fixes. Akka Persistence R2DBC
now depends on Netty 4.2, Reactor Netty 1.3, Reactor Core 3.8 and reactor-pool 1.2 (previously Netty 4.1,
Reactor Netty 1.2, Reactor Core 3.7 and reactor-pool 1.0). If your application uses any of these libraries directly, or through
another dependency, it will be moved to these versions as well.

Netty 4.2 changes the default buffer allocator from the pooled allocator to the new adaptive allocator. This can
change the direct memory usage of your application. To keep the allocator used by Netty 4.1, start the JVM with:

```
-Dio.netty.allocator.type=pooled
```

This setting applies to all Netty usage in the JVM.

## 1.2.x to 1.3.0

### Durable State table schema change (optional)
The existing primary key for the Durable State table was containing an unnecessary column.

Please run the following query to update the table constraint:

Postgres / Yugabyte:
: ```sql
ALTER TABLE "durable_state"
DROP CONSTRAINT durable_state_pkey,
ADD PRIMARY KEY(persistence_id);
```

Same goes for the (optional) index `durable_state_slice_idx` used for slice base queries. To remove the column from the index, use:

Postgres / Yugabyte:
: ```sql
DROP INDEX IF EXISTS durable_state_slice_idx;
CREATE INDEX IF NOT EXISTS durable_state_slice_idx ON durable_state(slice, entity_type, db_timestamp);
```

As mentioned above, this is optional. Changes to the database schema like this one can have an impact on the availability of the database under certain conditions.

Make sure to test them on a copy of your database to learn more about the potential impact.

If you are using @ref[data partitioning](./data-partition.md), please make sure to apply the change to all tables.

## 1.1.x to 1.2.0

### Configuration file changes
The configuration file structure has changed in an incompatible way (to make room for the H2 dialect), 
an existing project using Postgres or Yugabyte will need the following changes to its config:

Remove `akka.persistence.r2dbc.dialect` from the config if present

Choose dialect by configuring the `connection-factory` block:

Postgres:
: ```hocon
akka.persistence.r2dbc.connection-factory = ${akka.persistence.r2dbc.postgres}
akka.persistence.r2dbc.connection-factory {
  # only overrides from the default values needs to be defined
  database = "my-postgres-database"
  database = ${?DB_NAME}
}
```

Yugabyte:
: ```hocon
akka.persistence.r2dbc.connection-factory = ${akka.persistence.r2dbc.yugabyte}
akka.persistence.r2dbc.connection-factory {
  # only overrides from the default values needs to be defined
  database = "my-yugabyte-database"
  database = ${?DB_NAME}
}
```

### API changes
Some accessors on the @apidoc[R2dbcSettings] class has been removed, the `ConnectionFactorySettings` and `Dialect` classes has been removed. A public API for looking at what dialect is used is now provided through `R2dbcSettings.dialectName`.

<a id="eventsBySlicesStartingFromSnapshots"></a>

### Optional changes for eventsBySlicesStartingFromSnapshots

These changes are only needed if you use the @ref:[new feature of using snapshots as starting points](query.md#eventsbyslicesstartingfromsnapshots)
for `eventsBySlices` queries.

The `snapshot` table must be altered to add two new columns:

Postgres:
: ```sql
ALTER TABLE snapshot ADD COLUMN IF NOT EXISTS db_timestamp timestamp with time zone;
ALTER TABLE snapshot ADD COLUMN IF NOT EXISTS tags TEXT ARRAY;
```

Yugabyte:
: ```sql
ALTER TABLE snapshot ADD COLUMN IF NOT EXISTS db_timestamp timestamp with time zone;
ALTER TABLE snapshot ADD COLUMN IF NOT EXISTS tags TEXT ARRAY;
```

Populate the two new columns in the `snapshot` table from corresponding events in the `event_journal` table.

Postgres:
: ```sql
UPDATE snapshot s SET db_timestamp = e.db_timestamp, tags = e.tags FROM event_journal e WHERE s.persistence_id = e.persistence_id and s.seq_nr = e.seq_nr;
```

Yugabyte:
: ```sql
UPDATE snapshot s SET db_timestamp = e.db_timestamp, tags = e.tags FROM event_journal e WHERE s.persistence_id = e.persistence_id and s.seq_nr = e.seq_nr;
```

The feature must be enabled with configuration:

```hocon
akka.persistence.r2dbc.query.start-from-snapshot.enabled = true
```

These changes can be made in a rolling update process.

1. While running the old version, alter tables to add the two columns.
2. Enable configuration and roll out new version. Don't use `eventsBySlicesStartingFromSnapshots` yet.
3. Populate the columns with the update statement.
4. Roll out another version where you can use `eventsBySlicesStartingFromSnapshots`.
