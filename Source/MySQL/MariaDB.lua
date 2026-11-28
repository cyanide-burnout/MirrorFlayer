-- MariaDB dialect: GTID format domain-server-sequence, GTID_EVENT and the
-- stream request (@slave_connect_state and COM_BINLOG_DUMP)

local bit = require('bit')

local protocol = require('MirrorFlayer.MySQL.Protocol')

local COM_BINLOG_DUMP = 0x12

local MARIA_SLAVE_CAPABILITY_GTID = 4

local FL_STANDALONE = 1

-- Current binlog position of the server as a GTID state string
local function position(connection)
  local value = connection:value('SELECT @@GLOBAL.gtid_binlog_pos')
  if value == box.NULL or value == nil then
    return ''
  end
  return value
end

-- Parses a GTID state 'd-s-n,d-s-n' into { [domain] = 'd-s-n' }
local function parse(state)
  local result = {}
  for item in string.gmatch(state or '', '[^,%s]+') do
    local domain = string.match(item, '^(%d+)%-%d+%-%d+$')
    if domain == nil then
      protocol.fatal('bad GTID %q', item)
    end
    result[tonumber(domain)] = item
  end
  return result
end

-- Formats { [domain] = 'd-s-n' } as 'd-s-n,d-s-n' ordered by domain
local function format(state)
  local domains = {}
  for domain in pairs(state) do
    table.insert(domains, domain)
  end
  table.sort(domains)
  local items = {}
  for index, domain in ipairs(domains) do
    items[index] = state[domain]
  end
  return table.concat(items, ',')
end

local function digits(value)
  if type(value) == 'number' then
    return string.format('%.0f', value)
  end
  return (string.gsub(tostring(value), 'U?LL$', ''))
end

-- Puts the GTID of a finished transaction into the state
local function add(state, transaction)
  state[transaction.domain] = transaction.gtid
end

-- Whether a transaction is in a state: its domain is there with a sequence
-- number not below its own (the sequence of a domain only grows)
local function covers(state, transaction)
  local item = state[transaction.domain]
  if item == nil then
    return false
  end
  local function sequence(value)
    return tonumber64(string.match(value, '%-(%d+)$'))
  end
  return sequence(transaction.gtid) <= sequence(item)
end

-- GTID_EVENT: { domain, gtid, standalone }
local function gtid(header)
  local data     = header.data
  local sequence = data:u64()
  local domain   = data:u32()
  local flags    = data:u8()
  return {
    domain     = domain,
    gtid       = string.format('%d-%d-%s', domain, header.server, digits(sequence)),
    standalone = bit.band(flags, FL_STANDALONE) ~= 0
  }
end

-- Asks the server to stream the binlog after the GTID state.
-- options: state, server, heartbeat (seconds)
-- Returns true when events carry CRC32.
local function request(connection, options)
  -- The variables of a replica and the checksum of the binlog in one round trip
  local checksum = connection:value(string.format('SET @master_binlog_checksum = @@GLOBAL.binlog_checksum, ' ..
    '@mariadb_slave_capability = %d, @slave_connect_state = %s, @slave_gtid_strict_mode = 0, ' ..
    '@slave_gtid_ignore_duplicates = 0, @master_heartbeat_period = %d; SELECT @@GLOBAL.binlog_checksum',
    MARIA_SLAVE_CAPABILITY_GTID, protocol.literal(options.state), math.floor(options.heartbeat * 1e9)))
  connection:command(string.char(COM_BINLOG_DUMP) .. protocol.u32(4) .. protocol.u16(0) .. protocol.u32(options.server))
  return string.upper(tostring(checksum)) == 'CRC32'
end

return {
  add      = add,
  covers   = covers,
  position = position,
  parse    = parse,
  format   = format,
  gtid     = gtid,
  request  = request
}
