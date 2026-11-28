-- MirrorFlayer.PostgreSQL: the source driver of PostgreSQL over logical
-- replication with pgoutput. The position is the slot and the LSN, 'slot/X/Y'.
--
-- The full load creates the replication slot anew with an exported snapshot
-- and reads the tables in that snapshot over a second connection, so the
-- load and the stream meet exactly. The stream confirms the LSN of every
-- applied transaction to the server, which then frees the WAL before it.
--
-- The server needs wal_level=logical, a publication of the mapped tables (of
-- all tables or of their schemas for handlers.discover, which sees only what
-- the publication has) and a role with REPLICATION (or a superuser). UPDATE and DELETE send the old
-- key of the REPLICA IDENTITY (the primary key by default): the primary key
-- of a target space has to be among its columns, or the table needs REPLICA
-- IDENTITY FULL. The slot keeps WAL while the replicator is away; drop it
-- with pg_drop_replication_slot() when the replicator is gone for good.
--
-- map(schema, table, ...) names the schema and the table as they are in the
-- catalogue (case-sensitive), the database is config.database.

local clock = require('clock')

local protocol = require('MirrorFlayer.PostgreSQL.Protocol')
local column   = require('MirrorFlayer.PostgreSQL.Column')
local output   = require('MirrorFlayer.PostgreSQL.Output')
local errors   = require('MirrorFlayer.Failure')
local convert  = require('MirrorFlayer.Column')

local failure = errors.failure

local NULL      = box.NULL
local UNCHANGED = convert.UNCHANGED

local SLOT        = 'mirrorflayer'
local PUBLICATION = 'mirrorflayer'

-- SQLSTATE of an object that does not exist (a slot among others)
local UNDEFINED_OBJECT = '42704'

local Session   = {}
Session.__index = Session

local function slot(config)
  return config.slot or SLOT
end

-- Checks the settings of the driver; returns a message when they are wrong
local function check(config)
  local name = slot(config)
  if type(name) ~= 'string' or string.match(name, '^[a-z0-9_]+$') == nil or #name > 63 then
    return 'config.slot must be a name of lowercase letters, digits and underscores, at most 63'
  end
  if config.publication ~= nil and (type(config.publication) ~= 'string' or config.publication == '') then
    return 'config.publication must be a name'
  end
  if config.database ~= nil and type(config.database) ~= 'string' then
    return 'config.database must be a string'
  end
end

-- The key of the position by default: the name of the slot
local function key(config)
  return slot(config)
end

local function open(config, host, port, replication)
  return protocol.connect({
    host        = host,
    port        = port,
    user        = config.user,
    password    = config.password,
    database    = config.database,
    timeout     = config.timeout,
    tls         = config.tls,
    replication = replication
  })
end

-- Connects to one host. config: user, password, database, slot, publication,
-- timeout, tls, heartbeat, datetime, json, uuid
local function connect(config, host, port)
  local connection = open(config, host, port, true)
  return setmetatable({
    config      = config,
    host        = host,
    port        = port,
    connection  = connection,
    version     = connection.version,
    secure      = connection.secure == true,
    slot        = slot(config),
    publication = config.publication or PUBLICATION
  }, Session)
end

function Session:close()
  if self.loader ~= nil then
    self.loader:close()
    self.loader = nil
  end
  self.connection:close()
end

-- Reads the columns of the source tables from the catalogue in one query:
-- without dropped and generated columns, in the order pgoutput sends them,
-- { [source] = columns }; a table that does not exist or is not visible has
-- none. source.identity is the OID of the table, which a table made anew
-- under the same name does not keep
function Session:describe(sources)
  local schemas, tables = {}, {}
  for index, source in ipairs(sources) do
    schemas[index] = protocol.literal(source.database)
    tables[index]  = protocol.literal(source.table)
  end
  local _, rows = self.connection:query(string.format([[
SELECT n.nspname, c.relname, a.attname, a.atttypid, b.oid, b.typname, b.typtype, b.typcategory, c.oid
  FROM pg_catalog.pg_attribute a
  JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
  JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
  JOIN pg_catalog.pg_type b ON b.oid = CASE WHEN t.typtype = 'd' THEN t.typbasetype ELSE t.oid END
 WHERE n.nspname IN (%s) AND c.relname IN (%s) AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = ''
 ORDER BY n.nspname, c.relname, a.attnum]], table.concat(schemas, ', '), table.concat(tables, ', ')))
  local described, relations = {}, {}
  for _, row in ipairs(rows) do
    local key = row[1] .. '\0' .. row[2]
    described[key] = described[key] or {}
    relations[key] = tonumber(row[9])
    table.insert(described[key], column.describe(row[3], row[4], row[5], row[6], row[7], row[8], self.config))
  end
  local result = {}
  for _, source in ipairs(sources) do
    local key       = source.database .. '\0' .. source.table
    result[source]  = described[key]
    source.identity = relations[key] or source.identity
  end
  return result
end

-- Creates the slot anew with an exported snapshot and opens a transaction in
-- that snapshot over a second connection for load(); the position is where
-- the slot begins. The replication connection must stay idle until stream()
function Session:position()
  local connection = self.connection
  local status, problem = pcall(connection.query, connection,
    'DROP_REPLICATION_SLOT ' .. protocol.identifier(self.slot) .. ' WAIT')
  if not status and not (type(problem) == 'table' and problem.code == UNDEFINED_OBJECT) then
    error(problem, 0)
  end
  local _, rows = connection:query('CREATE_REPLICATION_SLOT ' .. protocol.identifier(self.slot) ..
    ' LOGICAL pgoutput EXPORT_SNAPSHOT')
  local start, snapshot = rows[1][2], rows[1][3]
  self.loader = open(self.config, self.host, self.port, false)
  self.loader:query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET TRANSACTION SNAPSHOT ' ..
    protocol.literal(snapshot))
  return self.slot .. '/' .. start
end

-- Where the snapshot of a load alone stands, before the load: a temporary
-- slot made with an exported snapshot gives its consistent point exactly;
-- the loader takes the snapshot and the slot goes at once, so it holds no
-- WAL. The stream does not apply to the table the transactions committed
-- before that point: the snapshot has them
function Session:boundary()
  local connection = self.connection
  local name       = self.slot .. '_fill'
  local _, rows = connection:query('CREATE_REPLICATION_SLOT ' .. protocol.identifier(name) ..
    ' TEMPORARY LOGICAL pgoutput EXPORT_SNAPSHOT')
  local point, snapshot = rows[1][2], rows[1][3]
  if self.loader ~= nil then
    self.loader:close()
  end
  self.loader = open(self.config, self.host, self.port, false)
  self.loader:query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET TRANSACTION SNAPSHOT ' ..
    protocol.literal(snapshot))
  connection:query('DROP_REPLICATION_SLOT ' .. protocol.identifier(name))
  return point
end

-- Whether a transaction is in the snapshot of a table loaded alone in this
-- session: it commits (lsn, the current transaction's by default) before
-- the consistent point. A streamed transaction tells its commit only at the
-- end
function Session:covered(source, lsn)
  if source.boundary == nil then
    return false
  end
  lsn = lsn or (self.transaction ~= nil and self.transaction.lsn or nil)
  if lsn == nil then
    return false
  end
  source.bound = source.bound or output.lsn(source.boundary)
  return lsn < source.bound
end

-- Reads the tables in one query, a SELECT of each, values converted:
-- each(source, row) for every row, done(source) at the end of a table. In the
-- snapshot of the slot after position(), else in a snapshot of its own (tables
-- loaded alone, the stream from the stored position converges over them)
function Session:load(sources, each, done)
  if self.loader == nil then
    self.loader = open(self.config, self.host, self.port, false)
    self.loader:query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY')
  end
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
  self.loader:query(table.concat(statements, '; '), function (raw)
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

-- Stream -------------------------------------------------------------------------

-- Standby status update: the LSN applied, written and flushed is the one
-- confirmed; reply asks the server for a keepalive at once
function Session:feedback(reply)
  local now = clock.time()
  self.connection:send('d', 'r' .. protocol.u64(self.confirmed) .. protocol.u64(self.confirmed) ..
    protocol.u64(self.confirmed) .. protocol.i64(math.floor((now - output.EPOCH) * 1e6)) .. (reply and '\1' or '\0'))
  self.reported = now
end

-- Binds a relation to its source: positions of its columns among the
-- columns of the source. The table is described again when they or the OID
-- differ. A relation that still differs predates the table: its changes are
-- skipped and the table is loaded alone; one whose OID is the new one of the
-- table is a table made anew under the name, loaded alone too
function Session:relation(message)
  local source                     = self.sources[message.namespace .. '.' .. message.name]
  self.relations[message.relation] = message
  message.unbound                  = nil
  if source == nil then
    self.handler:unmapped(message.namespace, message.name)
    return
  end
  local function bind()
    local positions = {}
    for index, item in ipairs(source.columns) do
      positions[item.name] = index
    end
    local result = {}
    for index, item in ipairs(message.columns) do
      local position = positions[item.name]
      if position == nil or source.columns[position].oid ~= item.oid then
        return nil
      end
      result[index] = position
    end
    if #message.columns ~= #source.columns then
      return nil
    end
    return result
  end
  local positions = source.identity == message.relation and bind() or nil
  if positions == nil and (self:covered(source) or (self.streaming ~= nil and source.boundary ~= nil)) then
    -- A relation the snapshot of the table has passed, or one of a streamed
    -- transaction whose commit is not known yet: nothing of it is applied
    -- now, it is bound again with the first change outside the snapshot
    message.unbound = true
    return
  end
  if positions == nil then
    local before = source.identity
    self.handler:refresh(source)
    positions = source.identity == message.relation and bind() or nil
    if positions == nil then
      self.handler:predates(source)
      return
    end
    if before ~= message.relation then
      self.handler:replaced(source)
    end
  end
  message.source    = source
  message.positions = positions
end

-- A row of the source from a tuple of the relation
local function row(relation, values)
  if values == nil then
    return nil
  end
  local columns = relation.source.columns
  local result  = {}
  for index = 1, #columns do
    result[index] = NULL
  end
  for index, value in ipairs(values) do
    local position = relation.positions[index]
    if value == NULL or rawequal(value, UNCHANGED) then
      result[position] = value
    else
      result[position] = column.text(columns[position], value)
    end
  end
  return result
end

function Session:change(message)
  local relation = self.relations[message.relation]
  if relation == nil then
    errors.fatal('pgoutput: change of relation %d before its description', message.relation)
  end
  -- A change of a streamed transaction goes to it with the xid of its
  -- subtransaction, which a Stream Abort may drop
  local changes, subxids
  if self.streaming ~= nil then
    local stream = self.streams[self.streaming]
    changes, subxids = stream.changes, stream.subxids
  elseif self.transaction ~= nil then
    changes = self.transaction.changes
  else
    error(failure('pgoutput: change outside of a transaction'), 0)
  end
  local function add(item)
    table.insert(changes, item)
    if subxids ~= nil then
      table.insert(subxids, message.xid)
    end
  end
  if self.streaming ~= nil then
    -- Whether the snapshot of a table has it is known at the Stream Commit:
    -- the changes of an unbound relation wait for it as messages
    if relation.unbound then
      if self.sources[relation.namespace .. '.' .. relation.name] ~= nil then
        add({ deferred = message, relation = relation })
      end
    elseif relation.source ~= nil then
      add(self:entry(relation, message))
    end
    return
  end
  if relation.unbound then
    local source = self.sources[relation.namespace .. '.' .. relation.name]
    if source == nil or self:covered(source) then
      return
    end
    self:relation(relation)
  end
  if relation.source == nil or relation.unbound or self:covered(relation.source) then
    return
  end
  add(self:entry(relation, message))
end

-- The change of a message of a bound relation: { source, operation, old, new }
function Session:entry(relation, message)
  if message.kind == 'I' then
    return { relation.source, 'insert', nil, row(relation, message.new) }
  elseif message.kind == 'U' then
    local new = row(relation, message.new)
    local old = row(relation, message.old)
    if old == nil then
      -- The key did not change, the new row has it
      old = new
    elseif message.full then
      for index, value in ipairs(new) do
        if rawequal(value, UNCHANGED) then
          new[index] = old[index]
        end
      end
    end
    return { relation.source, 'update', old, new }
  end
  return { relation.source, 'delete', row(relation, message.old), nil }
end

-- The changes of a streamed transaction at its commit (lsn): what the
-- snapshot of a table loaded alone has goes, waiting messages are decoded
function Session:settle(items, lsn)
  local changes = {}
  for _, item in ipairs(items) do
    if item.truncated ~= nil then
      if not self:covered(item.truncated, lsn) then
        self.handler:truncated(item.truncated)
      end
    elseif item.deferred ~= nil then
      local relation = item.relation
      local source   = self.sources[relation.namespace .. '.' .. relation.name]
      if source ~= nil and not self:covered(source, lsn) then
        if relation.unbound then
          self:relation(relation)
        end
        if relation.source ~= nil and not relation.unbound then
          table.insert(changes, self:entry(relation, item.deferred))
        end
      end
    elseif not self:covered(item[1], lsn) then
      table.insert(changes, item)
    end
  end
  return changes
end

-- Stream Abort: the whole transaction, or the changes of a subtransaction
function Session:abort(message)
  local stream = self.streams[message.xid]
  if stream == nil then
    return
  end
  if message.subxid == message.xid then
    self.streams[message.xid] = nil
    return
  end
  local changes, subxids = {}, {}
  for index, change in ipairs(stream.changes) do
    if stream.subxids[index] ~= message.subxid then
      table.insert(changes, change)
      table.insert(subxids, stream.subxids[index])
    end
  end
  stream.changes, stream.subxids = changes, subxids
end

function Session:message(payload)
  local message = output.decode(payload, self.streaming ~= nil)
  local kind    = message.kind
  if kind == 'S' then
    self.streaming = message.xid
    self.streams[message.xid] = self.streams[message.xid] or { changes = {}, subxids = {} }
  elseif kind == 'E' then
    self.streaming = nil
  elseif kind == 'c' then
    local stream = self.streams[message.xid]
    self.streams[message.xid] = nil
    self.handler:commit(self:settle(stream and stream.changes or {}, message.lsn),
      self.slot .. '/' .. output.format(message.finish), message.time)
    self.confirmed = message.finish
    if clock.time() - self.reported >= 1 then
      self:feedback(false)
    end
  elseif kind == 'A' then
    self:abort(message)
  elseif kind == 'B' then
    -- lsn: where the transaction commits, to compare with a boundary
    self.transaction = { changes = {}, lsn = message.lsn }
  elseif kind == 'C' then
    local transaction = self.transaction
    self.transaction  = nil
    if transaction == nil then
      return
    end
    self.handler:commit(transaction.changes, self.slot .. '/' .. output.format(message.finish), message.time)
    self.confirmed = message.finish
    if clock.time() - self.reported >= 1 then
      self:feedback(false)
    end
  elseif kind == 'R' then
    self:relation(message)
  elseif kind == 'I' or kind == 'U' or kind == 'D' then
    self:change(message)
  elseif kind == 'T' then
    -- In a streamed transaction it waits for the Stream Commit: an abort
    -- drops it with the rest
    local stream = self.streaming ~= nil and self.streams[self.streaming] or nil
    for _, id in ipairs(message.relations) do
      local relation = self.relations[id]
      if relation ~= nil and relation.source ~= nil then
        if stream ~= nil then
          table.insert(stream.changes, { truncated = relation.source })
          table.insert(stream.subxids, message.xid)
        elseif not self:covered(relation.source) then
          self.handler:truncated(relation.source)
        end
      end
    end
  end
end

-- A keepalive: everything before its LSN has been sent, so outside of a
-- transaction the position moves there
function Session:keepalive(payload)
  local data = protocol.reader(payload)
  local stop = data:u64()
  data:i64()
  local reply = data:u8() == 1
  -- A streamed transaction still open has sent changes before stop: the
  -- position stays before it, so a restart gets it again from its beginning
  if self.transaction == nil and next(self.streams) == nil and stop > self.confirmed then
    self.confirmed = stop
    self.handler:advance(self.slot .. '/' .. output.format(stop))
  end
  self.handler:heartbeat()
  if reply or clock.time() - self.reported >= 1 then
    self:feedback(false)
  end
end

-- Streams the changes after the position. sources maps 'schema.table' to
-- the mapped sources; handler gets the transactions. Returns only by an
-- error; a slot that does not exist asks for a full load
function Session:stream(state, sources, handler)
  local connection = self.connection
  if self.loader ~= nil then
    self.loader:query('COMMIT')
    self.loader:close()
    self.loader = nil
  end
  local name, start = string.match(state, '^([^/]+)/(%x+/%x+)$')
  if name == nil then
    errors.reload('position %q is not one of PostgreSQL; reloading', state)
  end
  if name ~= self.slot then
    errors.reload('the position belongs to slot %s, not %s; reloading', name, self.slot)
  end
  self.sources     = sources
  self.handler     = handler
  self.relations   = {}
  self.transaction = nil
  self.streams     = {}
  self.streaming   = nil
  self.confirmed   = output.lsn(start)
  self.reported    = 0

  -- PostgreSQL 14 and later streams large transactions while they run
  local major   = tonumber(string.match(tostring(connection.parameters.server_version), '^(%d+)')) or 0
  local options = major >= 14 and "proto_version '2', streaming 'on'" or "proto_version '1'"
  local status, problem, _, _, copy = pcall(connection.query, connection, string.format(
    "START_REPLICATION SLOT %s LOGICAL %s (%s, publication_names %s)",
    protocol.identifier(self.slot), start, options, protocol.literal(protocol.identifier(self.publication))))
  if not status then
    if type(problem) == 'table' and problem.code == UNDEFINED_OBJECT and
       string.find(problem.message, 'replication slot', 1, true) ~= nil then
      problem.reload = true
    end
    error(problem, 0)
  end
  if not copy then
    error(failure('START_REPLICATION did not start a copy'), 0)
  end
  handler:started()

  local heartbeat = self.config.heartbeat
  local received  = clock.time()
  while true do
    if connection:wait(heartbeat) then
      local kind, payload = connection:receive()
      received = clock.time()
      if kind == 'd' then
        local tag = string.sub(payload, 1, 1)
        if tag == 'w' then
          -- XLogData: start, end of WAL, send time, then the message
          self:message(string.sub(payload, 26))
        elseif tag == 'k' then
          self:keepalive(string.sub(payload, 2))
        end
      elseif kind == 'E' then
        local problem = protocol.server_error(payload)
        if problem.code == UNDEFINED_OBJECT and string.find(problem.message, 'replication slot', 1, true) ~= nil then
          problem.reload = true
        end
        error(problem, 0)
      elseif kind == 'c' then
        error(failure('replication stream ended by the server'), 0)
      end
      -- NoticeResponse, ParameterStatus
    else
      if clock.time() - received > heartbeat * 3 then
        error(failure(string.format('no data from the server for %d s', heartbeat * 3)), 0)
      end
      -- Asks for a keepalive, which tells that the server is there
      self:feedback(true)
    end
  end
end

return {
  PORT    = 5432,
  check   = check,
  key     = key,
  connect = connect
}
