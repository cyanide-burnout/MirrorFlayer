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
--                                     for rows older than its definition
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

local E = binlog.E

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
    'SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, DATA_TYPE, COLUMN_TYPE FROM information_schema.COLUMNS ' ..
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
    if json[key .. '\0' .. item.name] and item.kind == 'string' then
      item.kind = 'json'
    end
    table.insert(described[key], item)
  end
  local result = {}
  for _, source in ipairs(sources) do
    local key = source.database .. '\0' .. source.table
    result[source] = described[key] or described[string.lower(key)]
  end
  return result
end

-- The GTID state of the server. The full load takes it first: changes made
-- while the tables are read come again from the binlog, and applying them is
-- idempotent
function Session:position()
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
      if string.sub(text, position, position) == '.' then
        second, finish = identifier(text, position + 1)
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
  text = string.gsub(text, '/%*.-%*/', ' ')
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
          (name == nil or string.upper(source.table) == name) then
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

-- Hands a finished transaction to the engine with its position; xid tells
-- the prepared XA transaction it decides
function Session:commit(header, xid)
  local transaction = self.transaction
  self.transaction  = nil
  if transaction == nil then
    return
  end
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
      self.handler:say('warn', 'XA COMMIT %s without its prepared transaction: it was prepared before the ' ..
        'position (a full load in between), its changes were not seen', xid)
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
    local changes = self.transaction.changes
    for _, row in ipairs(rows) do
      table.insert(changes, { map.source, operation, row[1], row[2] })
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
  connect = connect
}
