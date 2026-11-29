-- MirrorFlayer.MySQL: the source driver of MySQL and MariaDB. Tables are read
-- with COM_QUERY, changes come from the binlog (binlog_format=ROW,
-- binlog_row_image=FULL), the position is a GTID state: d-s-n,d-s-n of
-- MariaDB or a GTID set uuid:1-100 of MySQL.
--
-- A driver gives the engine (MirrorFlayer) a session on one host:
--   session:describe(sources)         columns of the tables, { [source] = columns }
--   session:position()                the current position of the source
--   session:load(sources, each, done) the rows of the tables in one query, values
--                                     converted: each(source, row), done(source)
--   session:stream(state, sources, handler)
--                                     changes after the position, until an error:
--                                     handler:started(), handler:commit(changes,
--                                     position, event_time), handler:heartbeat(),
--                                     handler:refresh(source), handler:unmapped(
--                                     database, table) for a table not mapped,
--                                     handler:truncated(source), handler:replaced(
--                                     source) after DDL, handler:predates(source)
--                                     for rows older than its definition,
--                                     handler:read(source, primary, indexes, keys)
--                                     for the documents of JSON diffs
--   session:read(source, primary, indexes, keys)
--                                     columns of rows by their primary keys
--   session:boundary(), session:release()
--                                     the snapshot of a load alone and its bounds;
--                                     release() after any load ends the snapshot
--   session:close()
-- A change is { source, operation, old, new }; operation is 'insert',
-- 'update' or 'delete', old and new are rows in the order of source.columns.

local fiber = require('fiber')

local protocol = require('MirrorFlayer.MySQL.Protocol')
local column   = require('MirrorFlayer.MySQL.Column')
local binlog   = require('MirrorFlayer.MySQL.BinLog')
local mariadb  = require('MirrorFlayer.MySQL.MariaDB')
local gtid     = require('MirrorFlayer.MySQL.GTID')
local file     = require('MirrorFlayer.MySQL.File')
local errors   = require('MirrorFlayer.Failure')
local convert  = require('MirrorFlayer.Column')
local msgpack  = require('msgpack')
local ffi      = require('ffi')

local E = binlog.E

local NULL      = box.NULL
local UNCHANGED = convert.UNCHANGED

local failure = errors.failure

-- The binlog no longer has the position asked for
local LOST_POSITION = 1236

local Session   = {}
Session.__index = Session

-- Checks the settings of the driver; returns a message when they are wrong
local function check(config)
  if type(config.server) ~= 'number' or config.server <= 0 then
    return 'config.server must be a positive number'
  end
end

-- The key of the position by default: the replica server id
local function key(config)
  return config.server
end

-- A node of Galera is used only while it is ready and in the primary
-- component: a node that is not answers its clients with error 1047 or has a
-- stale binlog. Takes the rows of SHOW GLOBAL VARIABLES LIKE 'wsrep_on' and of
-- SHOW GLOBAL STATUS of wsrep; returns true for a node of Galera, raises for one
-- not ready; a server without wsrep (MySQL, MariaDB alone) has nothing to check
local function ready(variables, rows)
  if #variables == 0 or string.upper(tostring(variables[1][2])) ~= 'ON' then
    return false
  end
  local status = {}
  for _, row in ipairs(rows) do
    status[string.lower(row[1])] = tostring(row[2])
  end
  if status.wsrep_ready ~= 'ON' or status.wsrep_cluster_status ~= 'Primary' then
    error(failure(string.format('the Galera node is not ready: wsrep_ready %s, cluster %s, state %s',
      tostring(status.wsrep_ready), tostring(status.wsrep_cluster_status),
      tostring(status.wsrep_local_state_comment))), 0)
  end
  return true
end

-- Connects to one host. config: user, password, timeout, tls, public_key,
-- compress, server, heartbeat, check, datetime, json, uuid
local function connect(config, host, port)
  local connection = protocol.connect({
    host       = host,
    port       = port,
    user       = config.user,
    password   = config.password,
    timeout    = config.timeout,
    tls        = config.tls,
    public_key = config.public_key,
    compress   = config.compress
  })
  -- The time zone, the state of Galera and gtid_mode of MySQL in one round trip
  local status, galera, mode = pcall(function ()
    local results = connection:results("SET time_zone = '+00:00'; SHOW GLOBAL VARIABLES LIKE 'wsrep_on'; " ..
      "SHOW GLOBAL STATUS WHERE Variable_name IN ('wsrep_ready', 'wsrep_cluster_status', 'wsrep_local_state_comment')" ..
      (connection.mariadb and '' or '; SELECT @@GLOBAL.gtid_mode'))
    local cluster = ready(results[2], results[3])
    if connection.mariadb then
      return cluster
    end
    return cluster, string.upper(tostring(results[4][1][1]))
  end)
  if not status then
    connection:close()
    error(galera, 0)
  end
  return setmetatable({
    config     = config,
    host       = host,
    port       = port,
    galera     = galera,
    connection = connection,
    version    = connection.version .. (galera and ', Galera' or ''),
    secure     = connection.secure == true,
    compressed = connection.compressed == true,
    algorithm  = connection.algorithm,
    -- GTIDs of MariaDB, of MySQL with gtid_mode=ON, binlog files and offsets otherwise
    dialect    = connection.mariadb and mariadb or (mode == 'ON' and gtid or file)
  }, Session)
end

function Session:close()
  self.connection:close()
end

-- Reads the columns of the source tables from information_schema in one round
-- trip (with the checks of MariaDB), { [source] = columns }; a table that
-- does not exist or is not visible has none
function Session:describe(sources)
  local connection = self.connection
  local schemas, tables = {}, {}
  for index, source in ipairs(sources) do
    schemas[index] = protocol.literal(source.database)
    tables[index]  = protocol.literal(source.table)
  end
  schemas, tables = table.concat(schemas, ', '), table.concat(tables, ', ')
  local sql = string.format(
    'SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, COLUMN_KEY FROM information_schema.COLUMNS ' ..
    'WHERE TABLE_SCHEMA IN (%s) AND TABLE_NAME IN (%s) ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION',
    schemas, tables)
  -- JSON of MariaDB is LONGTEXT with a json_valid() check
  if connection.mariadb then
    sql = sql .. string.format('; SELECT CONSTRAINT_SCHEMA, TABLE_NAME, CHECK_CLAUSE FROM ' ..
      'information_schema.CHECK_CONSTRAINTS WHERE CONSTRAINT_SCHEMA IN (%s) AND TABLE_NAME IN (%s)', schemas, tables)
  end
  local results = connection:results(sql)
  local rows    = results[1]
  local json    = {}
  for _, row in ipairs(results[2] or {}) do
    local name = string.match(row[3], '^json_valid%(`(.-)`%)$')
    if name then
      json[row[1] .. '\0' .. row[2] .. '\0' .. name] = true
    end
  end
  -- Columns by schema and table as the server gives them and in lower case
  -- (lower_case_table_names, case-insensitive file systems)
  local described = {}
  for _, row in ipairs(rows) do
    local key = row[1] .. '\0' .. row[2]
    if not described[key] then
      described[key] = {}
      described[string.lower(key)] = described[string.lower(key)] or described[key]
    end
    local item = column.describe(row[3], row[4], row[5], self.config)
    item.primary    = row[6] == 'PRI'
    item.definition = row[5]
    if json[key .. '\0' .. item.name] and item.kind == 'string' then
      item.kind = 'json'
    end
    table.insert(described[key], item)
  end
  -- The identity of a table is its layout, names and types in order: the
  -- binlog has no names (binlog_row_metadata=MINIMAL), so a layout changed
  -- while the replicator was away, two columns of one type swapped above
  -- all, is told only by it
  local result = {}
  for _, source in ipairs(sources) do
    local key = source.database .. '\0' .. source.table
    result[source] = described[key] or described[string.lower(key)]
    if result[source] ~= nil then
      local layout = {}
      for index, item in ipairs(result[source]) do
        layout[index] = item.name .. ' ' .. item.definition
      end
      source.identity = table.concat(layout, ',')
    end
  end
  return result
end

-- A key value as an SQL literal: strings as hex, so any bytes and the
-- collation of the column do not matter
local function literal(value)
  if type(value) == 'number' then
    if value == math.floor(value) and math.abs(value) < 2^53 then
      return string.format('%d', value)
    end
    return string.format('%.17g', value)
  end
  if type(value) == 'cdata' and (ffi.istype('int64_t', value) or ffi.istype('uint64_t', value)) then
    return (string.gsub(tostring(value), 'U?LL$', ''))
  end
  if type(value) == 'string' then
    return value == '' and "''" or "X'" .. string.gsub(value, '.', function (char)
      return string.format('%02X', string.byte(char))
    end) .. "'"
  end
  -- decimal prints its number, varbinary its bytes
  local text = tostring(value)
  if type(value) == 'cdata' and string.match(text, '^%-?%d+%.?%d*$') then
    return text
  end
  return literal(text)
end

-- Kinds of primary key columns a row can be read by
local KEYS = { integer = true, decimal = true, string = true, bytes = true, year = true, enum = true }

-- Reads columns (indexes) of rows of a table by their primary keys, keys
-- being lists of key values in the order of the primary key columns; returns
-- { [msgpack of the key] = { [index] = value } }, values converted as in a load
function Session:read(source, primary, indexes, keys)
  local names, wanted = {}, {}
  for _, index in ipairs(primary) do
    table.insert(names, protocol.identifier(source.columns[index].name))
  end
  for _, index in ipairs(indexes) do
    table.insert(names, protocol.identifier(source.columns[index].name))
  end
  for _, key in ipairs(keys) do
    local values = {}
    for position, value in ipairs(key) do
      values[position] = literal(value)
    end
    table.insert(wanted, #values == 1 and values[1] or '(' .. table.concat(values, ', ') .. ')')
  end
  local target = {}
  for position, index in ipairs(primary) do
    target[position] = protocol.identifier(source.columns[index].name)
  end
  local sql = string.format('SELECT %s FROM %s.%s WHERE %s IN (%s)', table.concat(names, ', '),
    protocol.identifier(source.database), protocol.identifier(source.table),
    #target == 1 and target[1] or '(' .. table.concat(target, ', ') .. ')', table.concat(wanted, ', '))
  local result = {}
  for _, raw in ipairs(self.connection:results(sql)[1] or {}) do
    local key = {}
    for position, index in ipairs(primary) do
      key[position] = column.text(source.columns[index], raw[position])
    end
    local values = {}
    for position, index in ipairs(indexes) do
      values[index] = column.text(source.columns[index], raw[#primary + position])
    end
    result[msgpack.encode(key)] = values
  end
  return result
end

-- The position a full load starts the stream at. With GTIDs the tables are
-- read in one consistent snapshot (boundary()): MariaDB and Percona Server
-- tell its position exactly, the stream starts there and repeats nothing;
-- Oracle MySQL the set before it, the stream starts there and the second
-- value bounds the tables by it and by the set after the load. Without GTIDs the binlog position before
-- the load, the tables read one by one, the stream repeating over them
function Session:position()
  if self.dialect == mariadb then
    local exact = self:boundary()
    if exact == nil then
      self.snapshot = nil
      self.connection:query('COMMIT')
      error(failure('the binlog position of the snapshot is not known'), 0)
    end
    return exact
  elseif self.dialect == gtid then
    local bounds = self:boundary()
    if type(bounds) == 'string' then
      return bounds
    end
    return bounds.lower, bounds
  end
  return self.dialect.position(self.connection)
end

-- Reads the tables in one query, a SELECT of each, values converted:
-- each(source, row) for every row, done(source) at the end of a table
function Session:load(sources, each, done)
  local statements = {}
  for index, source in ipairs(sources) do
    local names = {}
    for position, item in ipairs(source.columns) do
      names[position] = protocol.identifier(item.name)
    end
    statements[index] = string.format('SELECT %s FROM %s.%s', table.concat(names, ', '),
      protocol.identifier(source.database), protocol.identifier(source.table))
  end
  local current = 1
  self.connection:query(table.concat(statements, '; '), function (raw)
    local source = sources[current]
    local row    = {}
    for index, item in ipairs(source.columns) do
      row[index] = column.text(item, raw[index])
    end
    each(source, row)
  end, function (index)
    current = index + 1
    done(sources[index])
  end)
end

-- After a load, whatever it read, nothing included: the snapshot of
-- boundary() ends, and MySQL reads the upper bound of its tables
function Session:release()
  if self.snapshot then
    self.snapshot = nil
    self.connection:query('COMMIT')
  end
  if self.bounding then
    self.bounding.upper = self.connection:value('SELECT @@GLOBAL.gtid_executed')
    self.bounding       = nil
  end
end

-- Where the snapshot of a load alone stands, before the load: the stream
-- does not apply to the table the transactions the snapshot has (a repeat of
-- them over it could hold on a unique key or decode old rows by a new
-- layout). MariaDB and Percona Server tell the position of a consistent
-- snapshot exactly; MySQL marks a GTID executed after the commit in the engine, so
-- the set read before the snapshot is in it, a lower bound that is never
-- ahead of the snapshot. Without GTIDs there is no boundary: the position
-- before a snapshot may be ahead of it
function Session:boundary()
  local connection = self.connection
  if self.dialect == mariadb then
    local results = connection:results("START TRANSACTION WITH CONSISTENT SNAPSHOT; " ..
      "SHOW STATUS LIKE 'binlog_snapshot_file'; SHOW STATUS LIKE 'binlog_snapshot_position'")
    self.snapshot = true
    local file, offset = results[2][1], results[3][1]
    if file == nil or offset == nil then
      return nil
    end
    local value = connection:value(string.format('SELECT BINLOG_GTID_POS(%s, %d)', protocol.literal(file[2]),
      tonumber(offset[2])))
    return type(value) == 'string' and value or nil
  elseif self.dialect == gtid then
    -- Percona Server tells the set of a consistent snapshot exactly
    -- (Binlog_snapshot_gtid_executed). Oracle MySQL does not: the set before
    -- the snapshot, a lower bound, is all in it. A transaction committed in
    -- the engine but not yet in the set may be in it too; the set read after
    -- the load, an upper bound, has every transaction the snapshot has
    -- (load() reads it). Between the two a transaction may or may not be there
    local results = connection:results('SELECT @@GLOBAL.gtid_executed; START TRANSACTION WITH CONSISTENT SNAPSHOT; ' ..
      "SHOW STATUS LIKE 'Binlog_snapshot_gtid_executed'")
    self.snapshot = true
    local exact = results[3][1]
    if exact then
      return exact[2]
    end
    self.bounding = { lower = results[1][1][1] }
    return self.bounding
  end
  return nil
end

-- The bounds of the snapshot of a table loaded alone: an exact position, or
-- { lower, upper } of MySQL
function Session:bounds(source)
  local boundary = source.boundary
  if boundary == nil or self.transaction == nil or self.dialect.covers == nil then
    return nil
  end
  if source.bounds == nil then
    if type(boundary) == 'table' then
      source.bounds = { lower = self.dialect.parse(boundary.lower),
        upper = boundary.upper ~= nil and self.dialect.parse(boundary.upper) or nil }
    else
      source.bounds = { lower = self.dialect.parse(boundary) }
    end
  end
  return source.bounds
end

-- Whether the current transaction is in the snapshot of a table loaded
-- alone: it is under the lower bound
function Session:covered(source)
  local bounds = self:bounds(source)
  return bounds ~= nil and self.dialect.covers(bounds.lower, self.transaction)
end

-- Whether the snapshot may or may not have the current transaction: between
-- the bounds of MySQL. Its changes are applied; a duplicate on a unique key
-- loads the table alone again (the replicator decides)
function Session:uncertain(source)
  local bounds = self:bounds(source)
  return bounds ~= nil and bounds.upper ~= nil and self.dialect.covers(bounds.upper, self.transaction) and
    not self.dialect.covers(bounds.lower, self.transaction)
end

-- Binlog stream --------------------------------------------------------------

local function statement(text)
  return string.upper(string.match(text, '^%s*(.-)%s*;?%s*$'))
end

-- Words of DDL around the names of tables in the statements below
local KEYWORDS = { TABLE = true, TABLES = true, IF = true, EXISTS = true, TO = true, AS = true, RESTRICT = true,
  CASCADE = true, WAIT = true, NOWAIT = true, FORCE = true }

-- An identifier at position, spaces before it allowed: quoted with
-- backticks (a doubled one is a backtick of the name) or bare; its name, the
-- position after it and whether it was quoted, or nil
local function identifier(text, position)
  local start = string.match(text, '^%s*()`', position)
  if start ~= nil then
    local index, parts = start + 1, {}
    while true do
      local stop = string.find(text, '`', index, true)
      if stop == nil then
        return nil
      end
      table.insert(parts, string.sub(text, index, stop - 1))
      if string.sub(text, stop + 1, stop + 1) ~= '`' then
        return table.concat(parts, '`'), stop + 1, true
      end
      index = stop + 2
    end
  end
  local _, stop, word = string.find(text, '^%s*([%w_$]+)', position)
  if word ~= nil then
    return word, stop + 1, false
  end
  return nil
end

-- The text without its comments (/* */, -- and # to the end of a line),
-- which stay inside quotes and backticks as they are
local function uncomment(text)
  local parts, index, quote = {}, 1, nil
  local start = 1
  while index <= #text do
    local char = string.sub(text, index, index)
    if quote ~= nil then
      if char == quote then
        if string.sub(text, index + 1, index + 1) == quote then
          index = index + 1
        else
          quote = nil
        end
      elseif char == '\\' and quote ~= '`' then
        index = index + 1
      end
      index = index + 1
    elseif char == '`' or char == "'" or char == '"' then
      quote = char
      index = index + 1
    else
      local stop
      if string.sub(text, index, index + 1) == '/*' then
        stop = select(2, string.find(text, '*/', index + 2, true)) or #text
      elseif string.sub(text, index, index + 1) == '--' and string.match(string.sub(text, index + 2, index + 2), '^[%s]?$') or
          char == '#' then
        stop = string.find(text, '\n', index, true) or #text
      end
      if stop ~= nil then
        table.insert(parts, string.sub(text, start, index - 1))
        table.insert(parts, ' ')
        index = stop + 1
        start = index
      else
        index = index + 1
      end
    end
  end
  table.insert(parts, string.sub(text, start))
  return table.concat(parts)
end

-- The qualified names of tables in text (upper case, comments taken out) as
-- { database, table }, database nil when not given; with first only the first
local function names(text, first)
  local result   = {}
  local position = 1
  while true do
    local name, after, quoted = identifier(text, position)
    if name == nil then
      local _, stop = string.find(text, '^%s*[^%w_$`]+', position)
      if stop == nil then
        return result
      end
      position = stop + 1
    else
      position = after
      local second, finish
      local dot = string.match(text, '^%s*()%.', position)
      if dot ~= nil then
        second, finish = identifier(text, dot + 1)
      end
      if second ~= nil then
        position = finish
        table.insert(result, { name, second })
      elseif quoted or (not KEYWORDS[name] and not string.match(name, '^%d+$')) then
        table.insert(result, { nil, name })
      end
      if first and #result > 0 then
        return result
      end
    end
  end
end

-- What a DDL statement does to tables: 'truncate' or 'replace' (dropped,
-- renamed either way, made anew), with the qualified names of the tables; a
-- database dropped is { database } for all of its tables
local function ddl(text)
  text = uncomment(text)
  text = string.match(text, '^%s*(.-)%s*$')
  local rest = string.match(text, '^DROP%s+DATABASE%s+(.*)$') or string.match(text, '^DROP%s+SCHEMA%s+(.*)$')
  if rest then
    local list = names(rest, true)
    return 'replace', list[1] and { { list[1][2] } } or {}
  end
  rest = string.match(text, '^TRUNCATE%s+(.*)$')
  if rest then
    return 'truncate', names(rest, true)
  end
  rest = string.match(text, '^DROP%s+TABLES?%s+(.*)$')
  if rest then
    return 'replace', names(rest)
  end
  rest = string.match(text, '^RENAME%s+TABLES?%s+(.*)$')
  if rest then
    return 'replace', names(rest)
  end
  rest = string.match(text, '^CREATE%s+OR%s+REPLACE%s+TABLE%s+(.*)$')
  if rest then
    return 'replace', names(rest, true)
  end
  rest = string.match(text, '^ALTER%s+.-TABLE%s+(.*)$')
  if rest then
    local list  = names(rest, true)
    local after = string.match(rest, '%sRENAME%s+(.*)$')
    local word  = after and string.match(after, '^([%w_]+)')
    if after and word ~= 'COLUMN' and word ~= 'INDEX' and word ~= 'KEY' and word ~= 'CONSTRAINT' then
      for _, item in ipairs(names(after, true)) do
        table.insert(list, item)
      end
      return 'replace', list
    end
  end
  return nil
end

-- Tells the handler of the mapped tables a DDL statement truncates or
-- replaces; schema is the default database of the statement
function Session:changes(text, schema)
  local kind, list = ddl(text)
  if kind == nil then
    return
  end
  local told = {}
  for _, item in ipairs(list) do
    local database = string.upper(item[1] or schema)
    local name     = item[2] and string.upper(item[2])
    for _, source in pairs(self.sources) do
      if not told[source] and string.upper(source.database) == database and
          (name == nil or string.upper(source.table) == name) and not self:covered(source) then
        told[source] = true
        if kind == 'truncate' then
          self.handler:truncated(source)
        else
          self.handler:replaced(source)
        end
      end
    end
  end
end

-- JSON diffs a row image could not apply, having no old document (MINIMAL,
-- NOBLOB), are never applied to the stored document, which a load or a
-- repeat of the stream may have changed already: the documents are read
-- whole from the source by the keys of their rows, one query per table, and
-- the other columns stay as the event has them, in the order of the stream.
-- A row the source no longer has keeps its stored document: a later event
-- deletes or rewrites it
function Session:documents(changes)
  local tables, order = {}, {}
  for _, change in ipairs(changes) do
    local source, old, new = change[1], change[3], change[4]
    local indexes
    if new ~= nil then
      for index = 1, #source.columns do
        if convert.patched(new[index]) then
          indexes = indexes or {}
          table.insert(indexes, index)
        end
      end
    end
    if indexes ~= nil then
      local item = tables[source]
      if item == nil then
        local primary = {}
        for index, described in ipairs(source.columns) do
          if described.primary then
            if not KEYS[described.kind] then
              errors.fatal('%s: a JSON diff without its old document, and a primary key column %s of kind %s to ' ..
                'read the document by', source.id, described.name, described.kind)
            end
            table.insert(primary, index)
          end
        end
        if #primary == 0 then
          errors.fatal('%s: a JSON diff without its old document, and no primary key to read the document by', source.id)
        end
        item = { primary = primary, indexes = {}, seen = {}, keys = {}, rows = {}, known = {} }
        tables[source] = item
        table.insert(order, source)
      end
      local key = {}
      for position, index in ipairs(item.primary) do
        local value = new[index]
        if value == nil or rawequal(value, UNCHANGED) then
          value = old ~= nil and old[index] or nil
        end
        if value == nil or rawequal(value, UNCHANGED) or convert.patched(value) then
          errors.fatal('%s: a JSON diff without its old document, and its row without its key', source.id)
        end
        key[position] = value
      end
      local encoded = msgpack.encode(key)
      if not item.known[encoded] then
        item.known[encoded] = true
        table.insert(item.keys, key)
      end
      for _, index in ipairs(indexes) do
        if not item.seen[index] then
          item.seen[index] = true
          table.insert(item.indexes, index)
        end
      end
      table.insert(item.rows, { new, encoded, indexes })
    end
  end
  for _, source in ipairs(order) do
    local item  = tables[source]
    local found = self.handler:read(source, item.primary, item.indexes, item.keys)
    for _, entry in ipairs(item.rows) do
      local new, values = entry[1], found[entry[2]]
      for _, index in ipairs(entry[3]) do
        if values ~= nil then
          local value = values[index]
          new[index] = value == nil and NULL or value
        else
          new[index] = UNCHANGED
        end
      end
    end
  end
end

-- Hands a finished transaction to the engine with its position; xid tells
-- the prepared XA transaction it decides
function Session:commit(header, xid)
  local transaction = self.transaction
  self.transaction  = nil
  if transaction == nil then
    return
  end
  self:documents(transaction.changes)
  self.dialect.add(self.state, transaction, header)
  self.handler:commit(transaction.changes, self.dialect.format(self.state), header.timestamp, xid)
end

-- XA PREPARE: the transaction is not applied, its events wait in the engine
-- for XA COMMIT or XA ROLLBACK, the position moves on
function Session:prepare(header, xid)
  local transaction = self.transaction
  self.transaction  = nil
  if transaction == nil then
    return
  end
  self.dialect.add(self.state, transaction, header)
  self.handler:prepare(xid, transaction.packets, self.dialect.format(self.state), header.timestamp)
end

-- XA COMMIT and XA ROLLBACK, in a transaction of their own: COMMIT applies the
-- events of the prepared transaction as they came, both drop it
function Session:resolve(header, decision, xid)
  local transaction = self.transaction
  if transaction == nil then
    return
  end
  transaction.standalone = false
  if decision == 'COMMIT' then
    local packets = self.handler:prepared(xid)
    if packets == nil then
      -- Prepared before the position, as when a full load came in between: the snapshot of the load did not
      -- see its rows and the stream has no events of it, so only a load taken after this commit has them.
      -- An XA of tables nobody maps reloads once for nothing, which is the lesser of the two
      errors.reload('XA COMMIT %s without its prepared transaction: it was prepared before the position, ' ..
        'a full load takes its changes', xid)
    else
      for _, item in ipairs(packets) do
        self:event(item[1], item[2])
      end
    end
  end
  self:commit(header, xid)
end

-- An event of the stream; inside is an event of a compressed transaction of
-- MySQL, without a checksum of its own
function Session:event(packet, inside)
  local header = binlog.event(packet, self.checksum and not inside)
  local type   = header.type

  -- The events of the changes, kept with the transaction for XA PREPARE
  if self.transaction ~= nil and (type == E.TABLE_MAP or binlog.ROWS[type] ~= nil) then
    table.insert(self.transaction.packets, { packet, inside == true })
  end

  if type == E.FORMAT_DESCRIPTION then
    self.checksum = header.checksum == 1
  elseif type == E.HEARTBEAT or type == E.HEARTBEAT_V2 then
    self.handler:heartbeat()
  elseif type == E.ROTATE then
    -- The next binlog file: the position of the dialect of files
    if self.dialect.rotate ~= nil then
      self.dialect.rotate(self.state, binlog.rotate(header))
    end
  elseif type == E.GTID or type == E.GTID_MYSQL or type == E.GTID_TAGGED or type == E.ANONYMOUS_GTID then
    local transaction = self.dialect.gtid(header)
    if self.transaction ~= nil then
      self.handler:say('warn', 'transaction %s has no end, dropped', self.transaction.gtid)
    end
    transaction.changes = {}
    transaction.packets = {}
    self.transaction    = transaction
  elseif type == E.TABLE_MAP then
    local map    = binlog.table_map(header)
    local source = self.sources[map.schema .. '.' .. map.table]
    if source == nil then
      self.maps[map.id] = false
      self.handler:unmapped(map.schema, map.table)
      return
    end
    if self:covered(source) then
      -- The snapshot of the table has this transaction, maybe in a layout
      -- the table no longer has
      self.maps[map.id] = false
      return
    end
    if source.stale or #map.types ~= #source.columns then
      self.handler:refresh(source)
    end
    if #map.types ~= #source.columns then
      -- The binlog predates the current table definition: its rows are
      -- skipped, the table is loaded alone
      self.handler:predates(source)
      self.maps[map.id] = false
      return
    end
    map.source        = source
    self.maps[map.id] = map
  elseif binlog.ROWS[type] ~= nil then
    local map = self.maps[binlog.rows_table(header)]
    if map == nil then
      error(failure('rows event without a table map'), 0)
    end
    if map == false then
      return
    end
    if self.transaction == nil then
      error(failure('rows event outside of a transaction'), 0)
    end
    local operation, rows = binlog.rows(header, map, map.source.columns)
    local uncertain = self:uncertain(map.source) or nil
    local changes = self.transaction.changes
    for _, row in ipairs(rows) do
      table.insert(changes, { map.source, operation, row[1], row[2], uncertain })
    end
  elseif type == E.TRANSACTION_PAYLOAD then
    -- The events of a compressed transaction of MySQL, after its GTID
    for _, packet in ipairs(binlog.payload(header)) do
      self:event(packet, true)
    end
  elseif type == E.XA_PREPARE then
    local one_phase, xid = binlog.xa_prepare(header)
    if one_phase then
      self:commit(header)
    else
      self:prepare(header, xid)
    end
  elseif type == E.XID then
    self:commit(header)
  elseif type == E.QUERY or type == E.QUERY_COMPRESSED then
    local query = binlog.query(header)
    local text  = statement(query.query)
    -- XA START and XA END frame the changes of an XA transaction; XA COMMIT
    -- and XA ROLLBACK X'gtrid',X'bqual',format decide a prepared one
    if string.match(text, '^XA%s+START') or string.match(text, '^XA%s+END') then
      if self.transaction ~= nil then
        self.transaction.standalone = false
      end
      return
    end
    local decision, xid = string.match(text, '^XA%s+(COMMIT)%s+(.-)$')
    if decision == nil then
      decision, xid = string.match(text, '^XA%s+(ROLLBACK)%s+(.-)$')
    end
    if decision ~= nil then
      self:resolve(header, decision, (string.gsub(xid, '%s', '')))
      return
    end
    if text == 'BEGIN' then
      if self.transaction ~= nil then
        self.transaction.standalone = false
      end
      return
    end
    if text == 'COMMIT' then
      self:commit(header)
      return
    end
    if text == 'ROLLBACK' then
      if self.transaction ~= nil then
        self.transaction.changes = {}
      end
      self:commit(header)
      return
    end
    -- DDL that truncates or replaces tables, CREATE OR REPLACE ... SELECT of
    -- MariaDB inside a transaction with its rows too
    self:changes(text, query.schema)
    if self.transaction ~= nil and self.transaction.standalone then
      -- DDL and other statements outside transactions
      for _, source in pairs(self.sources) do
        source.stale = true
      end
      self:commit(header)
    end
  end
  -- STOP, GTID_LIST, BINLOG_CHECKPOINT, ANNOTATE_ROWS, ROWS_QUERY,
  -- PREVIOUS_GTIDS, TRANSACTION_CONTEXT, VIEW_CHANGE need nothing
end

-- Streams the binlog after the GTID state. sources maps 'database.table' to
-- the mapped sources; handler gets the transactions. Returns only by an error;
-- a position the binlog no longer has asks for a full load
function Session:stream(state, sources, handler)
  local connection = self.connection
  self.sources     = sources
  self.handler     = handler
  self.state       = self.dialect.parse(state)
  self.maps        = {}
  self.transaction = nil
  self.checksum    = self.dialect.request(connection, {
    state     = state,
    server    = self.config.server,
    heartbeat = self.config.heartbeat
  })
  handler:started()

  -- A node of Galera is asked again whether it is ready, over a connection of
  -- its own in a fiber of its own, the stream is read meanwhile: one that left
  -- the primary component goes silent, it does not break the stream. Its
  -- failure ends the stream at the next packet (a heartbeat at the latest)
  local watch = { cond = fiber.cond() }
  if self.galera then
    fiber.create(function ()
      while not watch.stopped do
        watch.cond:wait(self.config.check)
        if watch.stopped then
          return
        end
        local status, problem = pcall(function ()
          connect(self.config, self.host, self.port):close()
        end)
        if not status then
          watch.problem = problem
          return
        end
      end
    end)
  end

  -- The stream ends only with an error; the watcher stops with it
  local timeout = self.config.heartbeat * 3
  local _, problem = pcall(function ()
    while not watch.problem do
      local packet = connection:read_packet(timeout)
      local first  = string.byte(packet, 1)
      if first == 0xff then
        local refused = protocol.server_error(packet)
        if refused.code == LOST_POSITION then
          refused.reload = true
        end
        error(refused, 0)
      end
      if first == 0xfe and #packet < 9 then
        error(failure('binlog stream ended by the server'), 0)
      end
      if first ~= 0x00 then
        error(failure(string.format('unexpected packet 0x%02x in the binlog stream', first)), 0)
      end
      self:event(string.sub(packet, 2))
    end
    error(watch.problem, 0)
  end)
  watch.stopped = true
  watch.cond:signal()
  error(problem, 0)
end

return {
  PORT    = 3306,
  check   = check,
  key     = key,
  connect = connect,
  -- for the tests: what a DDL statement does to tables
  ddl     = function (text)
    return ddl(statement(text))
  end
}
