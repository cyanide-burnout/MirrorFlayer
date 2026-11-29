# MirrorFlayer

A Tarantool module that replicates MySQL, MariaDB and PostgreSQL tables into
Tarantool spaces over their replication protocols: the binlog of MySQL and
MariaDB, logical replication with pgoutput of PostgreSQL. It runs inside
Tarantool itself, in fibers: no separate process, no YAML, no client library.

The goal of the project is to replace
[tarantool/mysql-tarantool-replication](https://github.com/tarantool/mysql-tarantool-replication)
— `replicatord`, a separate C++ daemon built on libslave and the MySQL client
library, configured in YAML and writing into Tarantool over the network —
with a replicator that lives inside Tarantool, where every value gets its
Tarantool type.

MariaDB, MySQL and PostgreSQL, with or without TLS; `mysql_native_password`,
`caching_sha2_password`, `sha256_password`, `client_ed25519`, `parsec`,
`mysql_clear_password` and `dialog` (PAM of MariaDB, the password answers
its password questions), `SCRAM-SHA-256`, over TLS `SCRAM-SHA-256-PLUS`
(the password bound to the TLS session), `md5` and GSSAPI (Kerberos: the
process logs in as its principal, from the credential cache or the client
keytab of `KRB5_CLIENT_KTNAME`, to `postgres@host`). With
MySQL and MariaDB the traffic is compressed (the compressed protocol, zstd
where MySQL has it, zlib otherwise), and compressed binlogs are read: events
of MariaDB (`log_bin_compress`) and transactions of MySQL
(`binlog_transaction_compression`).
Internals and OpenSSL findings are in
[Documentation/Design.md](Documentation/Design.md).

Requires Tarantool 3.x and

* MySQL or MariaDB with `log_bin` and `binlog_format=ROW`. The position is
  a GTID state: always there in MariaDB, `gtid_mode=ON` in MySQL; MySQL
  without GTIDs gives a binlog file and offset of its server
  (`file:<server_uuid>:<file>:<offset>`), which another host of `hosts` does
  not have: switching to it means a full load. Tagged GTIDs of MySQL 8.3 and
  XA transactions are followed: a prepared one waits for its decision in the
  space named after `position` with `XA` (`ReplicatorPositionsXA`, made with
  the first one). Any `binlog_row_image` (`FULL`,
  `MINIMAL`, `NOBLOB`, `FULL_NODUP` of MariaDB) and the partial JSON updates
  of MySQL (`binlog_row_value_options=PARTIAL_JSON`) are read: a column a row
  image lacks keeps the value the target space has, a JSON diff is applied to
  the old document; a function target gets `NULL` for what it cannot know.
  A JSON diff whose old document the image lacks (`MINIMAL`, `NOBLOB`) is not
  applied: the document is read whole from the source by the primary key of
  its row, one query per table and transaction over a second connection, so
  a repeat of the stream over a newer load gives the right document; the
  other columns come from the event;
* or PostgreSQL 12 or later with `wal_level=logical`, free replication slots
  and WAL senders, and a publication of the mapped tables.

What is tested on which versions is in *Compatibility*.

## 3.2.1

* Percona Server tells the GTID set of a consistent snapshot
  (`Binlog_snapshot_gtid_executed`): a load alone and a full load have an
  exact boundary there, as on MariaDB, without the bounds of Oracle MySQL
  and their loads again. A server without the variable is bounded as before.
* A transaction whose apply failed no longer moves the position: before, a
  transaction without changes for the mapped tables right before it left
  the position to be written, and `stop()` stored it past rows never
  applied, so the next start went on without them. The position of a
  transaction with changes is taken only once it is applied.
* An `XA COMMIT` whose transaction was prepared before the position (a full
  load came in between) asks for a full load: the snapshot did not see its
  rows and the stream has only the commit. Before, it logged a warning and
  the rows stayed missing. An XA of tables nobody maps costs one load.

## 3.2

* A JSON diff of MySQL without its old document reads the document from the
  source instead of patching the stored one (see the requirements above); a table
  with such diffs needs a primary key of integers, decimals, strings or
  bytes.
* A table loaded alone has a boundary: the position its snapshot stands at
  (a consistent snapshot of MariaDB, a temporary slot of PostgreSQL; MySQL
  bounds it by the GTID sets before the snapshot and after the load, and a
  change between them that meets a duplicate on a unique key loads the table
  alone again, which converges or shows the conflict as an error). The stream does not apply to the
  table what the snapshot has: a repeat of old rows can no longer hold on a
  unique key, nor be decoded by a layout the table has since. Without GTIDs
  (MySQL file positions) there is none, as before: such a repeat may hold on
  a unique key, and columns of one type swapped while away are not seen.
* A full load with GTIDs reads every table in one consistent snapshot:
  MariaDB streams from its exact position, MySQL bounds every table as for
  a load alone; a repeat over the snapshot no longer meets a unique key.
* The layout of a MySQL table (names and types in order) is kept with the
  position, as the OID of PostgreSQL: a table changed while the replicator
  was away, two columns of one type swapped included, is loaded alone. In
  the stream such a swap is seen only when the stream is not behind the DDL
  (the binlog has no names).
* A `reconnect(tables)` not done yet is kept with the position by the next
  heartbeat and by `stop()`.
* Names of DDL statements of MySQL: comments are taken out only outside
  quotes and backticks, `db . table` with spaces is a qualified name.
* The Runner keeps a second connection for the session when the documents of
  JSON diffs are read; describing a table again or an unmapped one takes it
  when it is there, otherwise one of its own as before.

## 3.0

3.0 breaks with 2.2 where a host or a build meets it:

* `MirrorFlayer.TLS` (`TLS.so`) is `MirrorFlayer.Support` (`Support.so`), and
  `TLS=0` of the Makefile is `SUPPORT=0`. Remove an installed `TLS.so`.
* `Support.so` links zlib, zstd, libsodium and GSSAPI besides OpenSSL: a host
  needs their libraries, `libsodium23` above all (see *Libraries*), or the
  module does not load, and TLS with it.
* `compress = true` by default: connections to MySQL and MariaDB are
  compressed when the server has it.
* An XA transaction is applied at its `XA COMMIT`, not before; prepared ones
  wait in a space of their own, `<position>XA`.
* Row images that are not `FULL`, partial JSON updates, compressed binlogs,
  tagged GTIDs, MySQL without GTIDs and XA no longer stop the replicator.

## 2.0

2.0 breaks with the first release in what applications read:

* Values have their Tarantool types:
  * `DATETIME`, `TIMESTAMP` and `DATE` are `datetime` in UTC; with
    `datetime = 'number'` they are seconds since the Unix epoch.
  * `TIME` is `interval`; with `datetime = 'number'` it is a duration in
    seconds.
  * JSON is MsgPack maps and arrays; `json = 'string'` keeps the text.
  * UUID is `uuid`; `uuid = 'binary' | 'string'` gives 16 bytes or the text.

  Code that parsed dates from strings reads them directly: `value.timestamp`
  instead of `datetime.parse(value, ...)`, and a space format may type the
  field as `datetime`.
* Sources are drivers: `type = 'mysql'` (the default) or `'postgresql'`. The
  MySQL modules moved to `MirrorFlayer.MySQL.*` in the `MySQL/` subdirectory;
  remove an installed `MirrorFlayer/MySQL.lua` of the first release, it would
  win `require('MirrorFlayer.MySQL')`.
* The position of `replicatord` is not read any more: a replicator without a
  position of its own starts with a full load, written over the spaces.

## Usage

```lua
local MirrorFlayer = require('MirrorFlayer')

local replica = MirrorFlayer.new({
  hosts = { 'db1.example.com:3306', 'db2.example.com:3306' },
  user = 'replica', password = '...', server = 1001,
  tls = false, position = 'ReplicatorPositions'
})
replica:map('Registry', 'Locations', 'GlobalLocations', { 'ID', 'Node', 'Kind', 'Link', 'Slot', 'Modified' })
replica:start()

replica:stat()   -- status, host, position, lag, event time, tls, compressed, counters (transactions, rows, loads, fills, split, aborts), last error
replica:reload() -- restart with a full load over the spaces
replica:reload(true) -- the same, each space emptied right before its table is loaded
replica:unmap('Registry', 'Users', 'GlobalProfiles') -- one target of the table, or all of them without the last argument
replica:reconnect({ 'Registry.Users' }) -- a new session at once, Registry.Users loaded alone before the stream
replica:stop()
```

PostgreSQL, with a slot and a publication of its own:

```lua
local replica = MirrorFlayer.new({
  type = 'postgresql', hosts = { 'pg.example.com' },
  user = 'replica', password = '...', database = 'registry',
  slot = 'mirrorflayer', publication = 'mirrorflayer'
})
replica:map('public', 'locations', 'GlobalLocations')
replica:start()
```

Configuration is Lua only.

| Option      | Default        | Meaning |
|-------------|----------------|---------|
| `type`      | `'mysql'`      | Source: `'mysql'` (MySQL and MariaDB) or `'postgresql'` |
| `hosts`     | —              | `'host[:port]'` list, port 3306 or 5432 by default; the next one is tried after a failure (Galera nodes) |
| `user`, `password` | —       | MySQL: `REPLICATION SLAVE`, `BINLOG MONITOR` (`REPLICATION CLIENT`), `SELECT` on the mapped tables. PostgreSQL: a role with `REPLICATION`, `USAGE` on the schemas and `SELECT` on the tables |
| `server`    | —              | MySQL: server id of this replica, unique among the replicas of the source |
| `database`  | `user`         | PostgreSQL: the database |
| `slot`      | `'mirrorflayer'` | PostgreSQL: the logical replication slot, one per replicator |
| `publication` | `'mirrorflayer'` | PostgreSQL: the publication of the mapped tables (`CREATE PUBLICATION mirrorflayer FOR TABLE ...`); with `handlers.discover` one of all tables (`FOR ALL TABLES`) or of schemas (`FOR TABLES IN SCHEMA ...`, PostgreSQL 15 and later), since a table outside the publication never arrives (see *Handlers*) |
| `tls`       | `false`        | `true` for TLS without verification, or `{ verify = 'none' \| 'ca' \| 'identity', ca = 'ca.pem', cert = 'client.pem', key = 'client.key' }`; with `ca` verification defaults to `'ca'`, without it to `'none'`; `'ca'` and `'identity'` without `ca` use the system store. Needs `MirrorFlayer.Support` |
| `compress`  | `true`         | MySQL and MariaDB: the compressed protocol when the server has it and `MirrorFlayer.Support` is there, zstd of MySQL 8.0.18 and later, zlib otherwise; the server compresses, the replicator inflates. PostgreSQL has no compression in its protocol |
| `public_key` | —             | PEM public key of the source for `caching_sha2_password`/`sha256_password` without TLS; without it the key is asked from the server (open to a man in the middle) |
| `position`  | `'ReplicatorPositions'` | Space that keeps the position, created when missing with a key of the type of `key`; the tuple is `{ key, position, event time, type of the source }`, a position of another type under the same key is not taken (a full load follows) |
| `key`       | `server`, `slot` | Key of the position in that space: a stable number or string of this replicator, the replica server id of MySQL or the slot of PostgreSQL by default; two replicators of an instance with the same `position` and `key` are refused by `start()`, so replicators of different sources with the same server id or slot need a `key` of their own |
| `datetime`  | `'datetime'`   | Dates and times: `'datetime'` (`datetime` and `interval` of Tarantool) or `'number'` (seconds), see *Values* |
| `json`      | `'map'`        | JSON: `'map'` (MsgPack maps and arrays) or `'string'` (the text the server prints), see *Values* |
| `uuid`      | `'uuid'`       | UUID: `'uuid'` (`uuid` of Tarantool), `'binary'` (16 bytes in network byte order, `varbinary`) or `'string'` (canonical text, lowercase) |
| `name`      | `'MirrorFlayer'` | Name in logs, the label of metrics and the name of the replicator in its thread: unique among the replicators of an instance, `start()` refuses a second one |
| `heartbeat` | `10`           | Seconds between heartbeats of an idle source; no data for three periods reconnects |
| `check`     | `30`           | Galera: seconds between checks that the node is ready (`wsrep_ready`, primary component); a node that is not is left for the next host, on connect as well |
| `timeout`   | `30`           | Connect and query timeout, seconds |
| `batch`     | `100`          | Statements per transaction during a full load; the fiber yields after each |
| `retry`     | `5`            | Seconds between connection attempts |
| `thread`    | —              | Name of a group of application threads (Tarantool 3.9 or later, `box.cfg{ app_threads = N }` makes the group `app`): the source side runs in a thread of it, TX only applies; see *Threads* |
| `thread_id` | `1`            | Which thread of that group |

### Mapping

`replica:map(database, table, target, columns)` — before `start()`, or on a
running replicator, where it takes effect at the next connection
(`replica:reconnect()`).

`replica:unmap(database, table, target)` takes a mapping away: that target
of the table, or all of its targets without `target`; a table or target that
is not mapped is refused. The spaces keep their tuples. On a running
replicator it takes effect at the next connection too; a table left without
targets is then unmapped and comes to `handlers.discover`. A mapping is
replaced with `unmap()` and `map()`, a table mapped again is loaded with
`reconnect({ id })`.
For PostgreSQL `database` is the schema; schema, table and column names are
the ones of the catalogue, case-sensitive.
Targets are looked up by the replication fiber, so `start()` may come before
the spaces are made; a missing space is retried with the connection, other
mapping errors stop the replicator (`stat().error`); so does a mapped column
dropped from the source, unless `handlers.alter` maps the table anew.

* `target` is a space name, or a function `function(operation, old, new)`.
* `columns` are the source column names in tuple order. Without them the field
  names of `space:format()` are used (spaces without a format need the list).
* The key is the primary index of the space; there is no `key_fields`.
* One table may go to several targets (call `map` several times).
* A table whose spaces are all empty while the position is there (a space
  made anew, emptied by hand) is loaded alone before the stream, without a
  full load of the others (`stat().fills`); the stream from the stored
  position converges over it. `replica:reload()` reloads everything over
  the spaces, which never go empty: rows gone from the source are deleted
  afterwards. `replica:reload(true)` empties the spaces of each table
  (`truncate`, which fires no `on_replace` triggers) right before it is
  loaded. The stored position goes when a full load begins and comes back
  when it is done, so a load cut short (the process stopped) is done again
  from the start. Tables to be loaded alone are kept with the position too:
  a process that stops before loading them loads them at the next start.
* Spaces are written with ordinary `replace`/`delete`, so `on_replace`
  triggers keep working. A full load writes only rows that differ from the
  stored tuples, at most `batch` per transaction, and yields after each, so
  triggers that put to channels do not find them full. If a trigger yields
  anyway, Tarantool aborts the transaction; MirrorFlayer repeats it in smaller
  pieces after a pause and slows down for a minute (`stat().aborts`). A
  binlog transaction split that way is no longer atomic (`stat().split`);
  applying is idempotent, so a crash in between only repeats statements.

A function target receives `'insert' | 'update' | 'delete'` with the old and
new tuples (Lua arrays in `columns` order, `nil` where absent), and `'reset'`
with no tuples before a full reload, followed by `'insert'` for every row of
the snapshot. It is called **inside the box transaction**: it must not yield
(no network, no `fiber.sleep`, no waiting on channels), or the transaction
is aborted.

### Handlers

`MirrorFlayer.new(config, handlers)` takes the functions of the application
apart from the configuration, which stays plain data (a JSON file of a
plug-in goes in as it is). `handlers` is optional; an unknown key is
refused. The functions stay in TX, a replicator with `thread` calls them
there.

```lua
local replica = MirrorFlayer.new(json.decode(settings), {
  discover = function (replica, database, table, columns)
    if database ~= 'accounting' then
      return false                  -- ignored until stop()
    end
    if table ~= nil then
      fiber.create(function ()      -- learn what the table is, then
        replica:map(database, table, function (operation, old, new) ... end, names)
        replica:reconnect({ database .. '.' .. table })
      end)
    end
    return true                     -- handled
  end,
  alter = function (replica, database, table, columns, previous)
    replica:unmap(database, table)  -- map it anew with its new columns
    replica:map(database, table, function (operation, old, new) ... end, names(columns))
    replica:reconnect({ database .. '.' .. table })
  end,
  fail = function (replica, problem)
    alarm(problem.host, problem.message) -- the connection is lost, the server refused...
  end
})
```

`discover(replica, database, table, columns)` is called for what the stream
brings and nothing maps:

* a database (the schema of PostgreSQL) none of whose tables is mapped, once,
  with `table` and `columns` `nil`: anything but `true` ignores it with all
  its tables, which are not asked about;
* a table, once, with its columns `{ name, type }` (the type as the source
  names it, `int`, `varchar`, `int4`; `nil` when the table could not be
  described, dropped meanwhile).

`true` means the application handles it: it is not asked about again in this
session, and again after the next connection while it is still not mapped.
Anything else ignores it until `stop()`. Rows of a table that is not mapped
are skipped either way. A table is described over a connection of its own,
with the user of the replicator, which needs `SELECT` on it (`USAGE` on its
schema in PostgreSQL).

`discover` runs in the replication fiber, outside of a box transaction: it
may yield, but the stream waits for it. `map()` and `reconnect()` may be
called right there, both only record; work with the network belongs in a
fiber of its own.

`alter(replica, database, table, columns, previous)` is called when the
columns of a mapped table change (`ALTER TABLE`), with the new and the
previous ones as `{ name, type }`: in the stream with the first change of the
table after the DDL, or at the start of a session when it changed while the
replicator was away. `columns` is `nil` when the table is gone (dropped,
renamed, moved to another schema), found when a session starts: MySQL and
MariaDB start one right after the `DROP` or `RENAME`, PostgreSQL, which has
no DDL in its stream, at the next one. Without a reconnect from `alter` the
session fails on it (`'table ... does not exist'`) and the next one tries
again. A renamed table comes to `discover` under its new name with its first
change; in PostgreSQL mapping it there and reconnecting brings the old name
to `alter`. A DDL that leaves the columns as they were, or changes only a
length (`VARCHAR(20)` to `VARCHAR(40)`), does not call it; neither
does the first description after `new()`, which has nothing to compare with.
`reconnect()` from `alter` ends the session as soon as the tables described
together with that one are done (each changed one goes to `alter`, so many
tables changed while the replicator was away cost one reconnect), before the
targets are bound to the new columns: the change of the stream is applied in
the next session, which binds the targets `unmap()` and `map()` left and loads
the listed tables alone. Without it the targets are bound as they are: an
added column is not mapped, a mapped column that is gone stops the
replicator, as without the handler. It runs like `discover`.

`truncate(replica, database, table)` is called when a mapped table is
truncated in the source, at the transaction of the `TRUNCATE`. Either way,
with the handler or without it, the table is loaded alone in a new session
after that transaction, not everything: function targets get `'reset'` and
then `'insert'` for every row, spaces lose what the table no longer has,
with their triggers; they are never emptied. It may be called again for a
transaction repeated after a failed session.

The same load alone, without a handler, follows when a mapped table is
replaced under its name (`DROP TABLE`, `RENAME TABLE`, `CREATE OR REPLACE
TABLE`, `ALTER TABLE ... RENAME`, `DROP DATABASE` of MySQL and MariaDB; in
PostgreSQL a table with another OID under the name, met with its first change
or at the start of a session): the rows of the old table are gone without
deletes in the stream. The new session describes
the table again: other columns go to `alter`, a table that is gone goes to
`alter` with `nil`, which in MySQL comes right after the `DROP` or `RENAME`.
It also follows rows of the stream older than the definition of their table,
when a DDL came after the stored position (made while the replicator was
away): they are skipped, the table is loaded alone. None of these is a full
load any longer.

`fail(replica, problem)` is called for every failed session: a connection
lost or refused, an error of the server, a stream that ended. `problem` is
`{ message, code, host, port, fatal, reload }`: `code` is the error of the
source when known, `fatal` means the replicator has stopped (`stat().status`
is `'failed'`), otherwise it connects again after `retry`, to the next host;
`reload` means a full load follows. `stop()`, a cancel from outside and
`reconnect()` are not failures. It runs in TX like `discover`, and the
loop waits for it.

MySQL and MariaDB bring every database of the server unless the server
filters its binlog (`binlog-do-db`). PostgreSQL brings the tables of the
publication of the database of `config.database` only: the publication has
to be of all tables or of schemas, which its administrator makes;
MirrorFlayer does not change it.

### Reconnect

`replica:reconnect(tables)` ends the session after the current source
transaction (at the next heartbeat when the source is idle) and connects
again at once, without the pause of `retry` and without an error in
`stat()`. The new session describes the tables again, takes the ones
`map()` added since and loads the tables listed by their `'database.table'`
ids alone before the stream (`stat().fills`), function targets included
(`'reset'`, then `'insert'` for every row); each of them has to be mapped.
The stream then comes from the stored position over the loaded rows and
converges, as for a space emptied by hand: for a moment between the load
and the stored position a trigger may see an older version of a row, and a
function target has to be idempotent.

### Threads

With `thread`, the source side of a replicator runs in an application thread:
the socket, TLS, the protocol, the binlog or pgoutput and the conversion of
values. The spaces stay in TX, which only applies the rows of a full load
and the transactions of the stream, with their positions, as in TX alone:
same triggers, same pace, same `stat()`. A full load and a busy stream then
take no CPU of TX beyond the writes.

```lua
box.cfg({ app_threads = 1 })
local replica = MirrorFlayer.new({ hosts = { 'db1:3306' }, user = 'replica', password = '...',
  server = 1001, thread = 'app' })
```

`threads.eval()` runs code in every thread of a group, so each thread starts
the replicator only when it is the one asked for (`thread_id`); one thread
can run several replicators of different names. The thread calls the
replicator in TX through one exported function, `mirrorflayer.call`.

## Values

One conversion table per driver (`MirrorFlayer.MySQL.Column`,
`MirrorFlayer.PostgreSQL.Column`, both over `MirrorFlayer.Column`) serves the
snapshot of the full load and the changes of the stream, so a row gives the
same tuple either way. Every value gets its Tarantool type.

### MySQL and MariaDB

| Source type | Tarantool value |
|-------------|-----------------|
| `TINYINT` … `BIGINT`, signed or unsigned, `TINYINT(1)` and `BOOLEAN` included | number; `int64_t`/`uint64_t` cdata beyond 2^53 |
| `FLOAT` | number, rounded to single precision on both paths |
| `DOUBLE`, `REAL` | number |
| `DECIMAL`, `NUMERIC` | `decimal` |
| `DATETIME`, `TIMESTAMP` | `datetime` in UTC with fractions; `'number'`: seconds since the Unix epoch with fractions |
| `DATE` | `datetime` at midnight UTC; `'number'`: seconds since the Unix epoch |
| `TIME` | `interval`, negative for a negative time; `'number'`: seconds |
| `YEAR` | number |
| zero dates (`0000-00-00`) | `box.NULL` |
| `CHAR`, `VARCHAR`, `TEXT` | string |
| `BINARY`, `VARBINARY`, `BLOB` | `varbinary` (MP_BIN) |
| `JSON` | MsgPack map or array, JSON `null` as `box.NULL`; `'string'`: the text the server prints |
| `UUID` (MariaDB) | `uuid`; `'binary'`: 16 bytes in network byte order; `'string'`: canonical text |
| `ENUM` | member string |
| `SET` | members joined by commas |
| `BIT` | number |
| `NULL` | `box.NULL` |

`TIMESTAMP` is read in UTC: the session time zone is `+00:00`, and the binlog
keeps UTC epoch seconds. In the `'string'` JSON mode the binary JSON of MySQL
is printed the way MySQL prints it (`{"a": [1, 2.5, true]}`, keys in the
stored order); MariaDB keeps JSON as text, a `LONGTEXT` with a `json_valid()`
check, which is how the driver knows these columns. Values of `DECIMAL` or
date types inside MySQL JSON stop the replicator.

Binlog row images carry no names, signedness or member lists; they come from
`information_schema.COLUMNS` on every connection and again after DDL. Types
not listed (`INET4`, `INET6`, geometry) are refused when mapped.

### PostgreSQL

| Source type | Tarantool value |
|-------------|-----------------|
| `smallint`, `integer`, `bigint`, `oid` | number; `int64_t` cdata beyond 2^53 |
| `real` | number, rounded to single precision |
| `double precision` | number; `NaN` and `±Infinity` as they are |
| `numeric` | `decimal`; `NaN` and `±Infinity` as `box.NULL` |
| `boolean` | boolean |
| `timestamp`, `timestamptz` | `datetime` in UTC with fractions; `'number'`: seconds since the Unix epoch |
| `date` | `datetime` at midnight UTC; `'number'`: seconds since the Unix epoch |
| `±infinity` dates | `box.NULL` |
| `time` | `interval`; `'number'`: seconds |
| `interval` | `interval` with years, months, days and time; `'number'`: seconds, a month counted as 30 days and a year as 365.25 days, as `EXTRACT(EPOCH)` does |
| `char`, `varchar`, `text`, `name`, `citext` and other string types, `inet`, `cidr`, `macaddr`, `xml` | string (`char(n)` padded as PostgreSQL prints it) |
| enums | member string |
| `bytea` | `varbinary` (MP_BIN) |
| `json`, `jsonb` | MsgPack map or array, JSON `null` as `box.NULL`; `'string'`: the text the server prints |
| `uuid` | `uuid`; `'binary'`: 16 bytes in network byte order; `'string'`: canonical text |
| domains | as their base type |
| `NULL` | `box.NULL` |

The session prints dates in ISO with `TimeZone=UTC`, so `timestamptz` comes
in UTC. Arrays, `timetz`, ranges, geometry and dates BC are refused when
mapped or met.

The full load creates the slot anew with an exported snapshot and reads the
tables in that snapshot over a second connection: the load and the stream
meet exactly. The stream confirms the LSN of every applied transaction, so
the server frees the WAL before it; a slot keeps WAL while the replicator is
away, drop it with `pg_drop_replication_slot()` when the replicator is gone
for good. A slot that is gone means a full load.

`UPDATE` and `DELETE` carry the old key of the `REPLICA IDENTITY` (the
primary key by default): the primary key of a target space has to be among
its columns, or the table needs `REPLICA IDENTITY FULL`; a function target
gets the other old values as `NULL`. A TOAST value an update did not touch
is not sent: the target keeps the one it has. `TRUNCATE` of a mapped table
loads it alone (see *Handlers*).

PostgreSQL 14 and later streams a transaction larger than
`logical_decoding_work_mem` while it runs (`streaming 'on'` of pgoutput 2):
its changes are kept until its commit, a rolled back savepoint drops its own,
and the position stays before it until then. PostgreSQL 12 and 13 send it
whole at its commit.

## Build and install

`Source/` holds the engine and the shared Lua modules, `Source/MySQL/` the
driver of MySQL and MariaDB, `Source/PostgreSQL/` the driver of PostgreSQL;
they are installed as `$(PREFIX)/share/tarantool/MirrorFlayer/` with the
`MySQL/` and `PostgreSQL/` subdirectories, which is what
`require('MirrorFlayer')` finds. Only `init.lua` is lowercase: that is the
file Lua looks for in a package directory. `Source/Support.c` is
`MirrorFlayer.Support`, installed as
`$(PREFIX)/lib/<triplet>/tarantool/MirrorFlayer/Support.so`. Up to 2.2 it was
`MirrorFlayer.TLS` (`TLS.so`).

```
make                                       # Source/Support.so, stripped (STRIP=true keeps it as built)
make install [PREFIX=/usr] [DESTDIR=...]   # Lua modules and Support.so
make check                                 # syntax check with tarantool
make test                                  # Docker test, see Tests/
```

`SUPPORT=0` builds and installs no `Support.so`. Then only plain uncompressed
connections work, compressed binlog events stop the replicator, and
`caching_sha2_password` works only while the server has the password cached
(it needs RSA for the full authentication without TLS).

With LuaRocks of Tarantool (`tt rocks`), the same headers are needed (see *Libraries*):

```
tt rocks install https://raw.githubusercontent.com/cyanide-burnout/MirrorFlayer/3.0.0/mirrorflayer-3.0.0-1.rockspec
tt rocks install https://raw.githubusercontent.com/cyanide-burnout/MirrorFlayer/main/mirrorflayer-scm-1.rockspec   # main
tt rocks make mirrorflayer-scm-1.rockspec   # from a checkout
```

### Libraries

`Support.so` links these system libraries; the Lua modules need none.
Building needs their headers, a host that runs it needs the libraries
themselves, all of them, or the module does not load at all (and TLS,
compression and the authentication below go with it). `libsodium23` in
particular is not in every image, the official ones of Tarantool lack it.
The rockspec cannot install them: they come from the system.

| Library | Debian, Ubuntu: run | Build | What for |
|---|---|---|---|
| OpenSSL | `libssl3t64` (`libssl3` before Debian 13) | `libssl-dev` | TLS, RSA of `caching_sha2_password` and `sha256_password`, PBKDF2 and Ed25519 of `parsec`, SCRAM-SHA-256-PLUS |
| zlib | `zlib1g` | `zlib1g-dev` | the compressed protocol, compressed binlog events of MariaDB, CRC32 of binlog events |
| zstd | `libzstd1` | `libzstd-dev` | the compressed protocol with zstd and compressed transactions of MySQL |
| libsodium | `libsodium23` | `libsodium-dev` | `client_ed25519` of MariaDB |
| GSSAPI of MIT Kerberos | `libgssapi-krb5-2` | `libkrb5-dev` | GSSAPI (Kerberos) of PostgreSQL |
| Tarantool | — | `tarantool-dev` (3.x) | `module.h` and the Lua API |

```
apt-get install libssl3t64 zlib1g libzstd1 libsodium23 libgssapi-krb5-2                                   # run
apt-get install build-essential tarantool-dev libssl-dev zlib1g-dev libzstd-dev libsodium-dev libkrb5-dev  # build
```


## Compatibility

The versions and modes below are the ones the test matrix runs on every
release (`Tests/MatrixTest.sh`, see *Tests*). Other versions within the
requirements above (PostgreSQL 12 to 16, for one) speak the same protocols
but are not run.

| Source | Tested | Position | Boundary of a snapshot | Read besides rows |
|--------|--------|----------|------------------------|-------------------|
| MariaDB | 11.8 | GTID (`domain-server-sequence`) | exact: `binlog_snapshot_file` and `_position` of the snapshot through `BINLOG_GTID_POS()` | row images `FULL`, `MINIMAL`, `NOBLOB`, `FULL_NODUP`; compressed events; XA; users of `ed25519`, `parsec`, PAM |
| MariaDB Galera | 11.8, a cluster of one node | GTID | exact, as MariaDB | the state of the node (`wsrep_ready`, `wsrep_cluster_status`, `wsrep_local_state_comment`): a node out of its cluster is left; no XA |
| MySQL | 8.4 | GTID set, tags of 8.3 and later; without GTIDs a binlog file and offset | GTID: bounded by the sets before the snapshot and after the load, a duplicate on a unique key between them loads the table again; file and offset: none | partial JSON updates; compressed transactions; XA |
| Percona Server | 8.0, 8.4 | GTID set (tags with 8.4) | exact: `Binlog_snapshot_gtid_executed` of the snapshot | as MySQL |
| PostgreSQL | 17 | LSN of a logical slot | exact: a temporary slot with an exported snapshot | `TRUNCATE`; transactions streamed while they run (14 and later) |

Tarantool 3 (`tarantool/tarantool:3`, the latest 3.x) runs everything;
`thread = 'app'` needs 3.9 or later and is run on `tarantool/tarantool:3.9.0`.

The boundary decides what a repeat of the stream over a load does: under an
exact one nothing the snapshot has is applied again; with the bounds of
Oracle MySQL a change between them is applied and may load the table again;
without one (MySQL file positions) a repeat may hold on a unique key, and
two columns of one type swapped while away are not seen.

### Test matrix

Each run is one `Tests/DockerTest.sh` with the variables given, all phases
(`load`, `resume`, `purge`, `late`, `discover`, and `documents` for MySQL and
Percona Server):

| Run | Variables | What it covers |
|-----|-----------|----------------|
| `mariadb` | `SERVER=mariadb` | MariaDB GTIDs, the exact boundary, every type, XA, the authentication plugins of MariaDB |
| `mysql` | `SERVER=mysql` | MySQL GTIDs with tags, the bounds of a snapshot and the load again on a duplicate between them, XA |
| `postgresql` | `SERVER=postgresql` | pgoutput, slots, the exported snapshot, streamed transactions, `TRUNCATE`, TOAST |
| `galera` | `SERVER=galera` | the state checks of a Galera node, a node that leaves its cluster and comes back |
| `mariadb-thread`, `mysql-thread`, `postgresql-thread` | `THREAD=1`, Tarantool 3.9.0 | the source side in an application thread: its own protocol stack, changes handed over to TX |
| `mysql-pj-full` | `SERVER=mysql PARTIAL_JSON=1 ROW_IMAGE=FULL` | JSON diffs applied to the old document of the image |
| `mysql-pj-minimal` | `SERVER=mysql PARTIAL_JSON=1 ROW_IMAGE=MINIMAL` | JSON diffs without their old document: the document read from the source; columns an image lacks kept |
| `mysql-pj-noblob` | `SERVER=mysql PARTIAL_JSON=1 ROW_IMAGE=NOBLOB` | the same with `NOBLOB` |
| `mysql-pj-minimal-thread` | `mysql-pj-minimal` with `THREAD=1` | the documents read from the source with the source side in a thread |
| `mariadb-nodup` | `SERVER=mariadb ROW_IMAGE=FULL_NODUP` | the after image of MariaDB without the unchanged columns |
| `mysql-files` | `SERVER=mysql GTID=0` | positions of a binlog file and offset, loads without a boundary |
| `percona84`, `percona80` | `SERVER=mysql SERVER_IMAGE=percona/percona-server:8.4` and `:8.0` | the exact boundary of Percona Server; 8.0 without tagged GTIDs |
| `percona84-pj-minimal-thread` | Percona 8.4 with `PARTIAL_JSON=1 ROW_IMAGE=MINIMAL THREAD=1` | documents read from the source under the exact boundary, in a thread |

`TLS=on|ca`, `COMPRESS=0`, `BINLOG_COMPRESS=1`, `CLEARTEXT=1` and `GSS=1`
are run when the code they cover changes, not on every release.

## Tests

`Tests/DockerTest.sh` builds `Support.so`, runs MariaDB or MySQL with a row-based
binlog, or PostgreSQL with `wal_level=logical`, and Tarantool 3 in Docker and
drives `Tests/MirrorFlayerTest.lua` or `Tests/PostgreSQLTest.lua` through
phases. `SERVER=mariadb|galera|mysql|postgresql` picks the source
(`mariadb:11.8`, the same as a Galera cluster of one node, `mysql:8.4`,
`postgres:17`, `SERVER_IMAGE` overrides: `SERVER=mysql
SERVER_IMAGE=percona/percona-server:8.4` runs Percona Server), `TLS=off|on|ca` the
connection of the replicator (`ca` verifies against the CA of the server).
MySQL users authenticate with `caching_sha2_password`, so a run without TLS
goes through RSA first and the server cache later; PostgreSQL users with
`SCRAM-SHA-256`.
`THREAD=1` runs every replicator of the test in an application thread; it
needs Tarantool 3.9 or later, `TARANTOOL_IMAGE=tarantool/tarantool:3.9.0`.
MySQL and MariaDB connections are compressed, `COMPRESS=0` turns that off;
`BINLOG_COMPRESS=1` makes MariaDB compress its binlog events and MySQL its
transactions. MariaDB gets
users of `ed25519`, `parsec` and `pam` (over `pam_unix`), the test logs in
with each; `CLEARTEXT=1` makes PAM use `mysql_clear_password` instead of
`dialog`. `GSS=1` with PostgreSQL starts a KDC of its own and logs in with
Kerberos. `ROW_IMAGE=MINIMAL|NOBLOB|FULL_NODUP` sets `binlog_row_image`,
`PARTIAL_JSON=1` makes MySQL log JSON updates as diffs, `GTID=0` runs MySQL
without GTIDs (the position is a binlog file and offset).

1. `load` — tables with data exist before the start: full load, values of all
   types, then INSERT/UPDATE/DELETE over the stream, a key change, a
   multi-table transaction, `on_replace` triggers, a trigger that yields and a
   function target; two more replicators check `datetime = 'number'`,
   `json = 'string'`, `uuid = 'string'` and `uuid = 'binary'` over the load
   and the stream. PostgreSQL also keeps a TOAST value an update did not
   send. A Galera node that leaves its cluster is left and taken again when
   it is back.
2. `resume` — changes made while Tarantool is down; restart continues from the
   stored position without a full load, and a space emptied meanwhile gets
   its table loaded alone.
3. `purge` — changes and a lost position while down (a purge of the binlog,
   error 1236; a dropped slot): full load that also deletes rows gone from
   the source.
4. `late` — a fresh instance started before its space exists retries, loads
   everything once the space is made, and stops quietly when its fiber is
   cancelled from outside.
5. `failed` — the apply of a row fails (a trigger raises) right after a
   transaction without changes for the mapped tables: `stop()` stores the
   position before it, and the next start applies the row without a full
   load.
6. `xaload` (MySQL and MariaDB) — an XA transaction prepared before a full
   load is not in it; its `XA COMMIT` after the load brings a full load that
   has its rows.
7. `discover` — `handlers.discover` while streaming: a new database ignored
   is asked about once and its tables never, a new table mapped by the
   handler with `reconnect()` arrives with the rows written before, a table
   handled without a mapping is asked about again after the reconnect, an
   ignored one is not; `map()` at run time with `reconnect()` of an idle
   source; `unmap()` at run time, the table comes to `discover` and is loaded
   alone when mapped again; `handlers.alter` for a column added and a mapped
   column dropped, the table mapped anew and loaded alone, not for a DDL that
   leaves the columns; a renamed table to `discover` under its new name and to
   `alter` with `nil` columns under the old one; `TRUNCATE` to
   `handlers.truncate` and a load alone; a table swapped under its name with
   the same columns loaded alone, not an alter; a change made while the
   replicator was stopped: `alter` at the start, rows from before the DDL
   skipped, the table loaded alone, no full load; `handlers.fail` for a host
   that is not there.
8. `documents` (MySQL) — JSON diffs without their old document (run with
   `PARTIAL_JSON=1 ROW_IMAGE=MINIMAL`): a diff repeated over a load alone that
   has it, a unique column moved while stopped, a nested path of a row deleted
   later with a load alone that saw the delete, a key changed with a diff and
   then deleted, streamed diffs, a table without a primary key; the same checks
   hold under `FULL`.

`Tests/RemoteTest.sh host` copies the tree to a Docker host over ssh and
runs the test there with the same variables:

```
SERVER=postgresql TLS=ca Tests/RemoteTest.sh docker-host
```

`Tests/MatrixTest.sh host` runs the matrix of *Compatibility* on it, one run
after another, a log per run in `.work/matrix`; runs named after the host run
alone:

```
Tests/MatrixTest.sh docker-host percona84 mysql-files
```


## License

MIT, see [LICENSE](LICENSE).
