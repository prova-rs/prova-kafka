-- prova-kafka — a Kafka stream/topics plugin via docker-exec over the console tools (zero native
-- code). The "stream" container shape, and the one that stresses the pattern most: the console
-- **producer reads stdin** (piped via a shell `printf`), and the tools live in `/opt/kafka/bin/` (not
-- on PATH). Re-expresses a bundled native client to see the surface cover streams too.
--
--   local kafka = require("kafka")
--   local stream = kafka.container(ctx)          -- { client, url, container }
--   stream.client:create_topic("orders")
--   stream.client:produce("orders", "a", "b")
--   stream.client:consume("orders", { max = 2 })  -- { "a", "b" }
--
-- LIMIT (documented): the exec client connects to the broker at localhost:9092 *inside* the
-- container, so its own produce/consume work with a random host port. Driving an *external* app under
-- test against this broker needs a fixed host port matching the advertised listener — a case
-- prova.containerized doesn't yet cover (it publishes to random host ports). See the SDK notes.

local TOPICS = "/opt/kafka/bin/kafka-topics.sh"
local PRODUCER = "/opt/kafka/bin/kafka-console-producer.sh"
local CONSUMER = "/opt/kafka/bin/kafka-console-consumer.sh"
local BOOTSTRAP = { "--bootstrap-server", "localhost:9092" }

-- Append the elements of `b` onto `a` (argv assembly).
local function concat(a, b)
  local out = {}
  for _, v in ipairs(a) do out[#out + 1] = v end
  for _, v in ipairs(b) do out[#out + 1] = v end
  return out
end

-- Split newline-delimited output into a trimmed list, dropping blanks.
local function lines(out)
  local result = {}
  for line in out:gmatch("[^\n]+") do
    if line ~= "" then result[#result + 1] = line end
  end
  return result
end

local function make_client(container)
  local client = {}

  function client:create_topic(name, opts)
    opts = opts or {}
    container:run(concat({ TOPICS, "--create", "--if-not-exists", "--topic", name,
      "--partitions", tostring(opts.partitions or 1), "--replication-factor", "1" }, BOOTSTRAP))
    return self
  end

  -- Produce one or more messages. The console producer reads messages from stdin (one per line) — fed
  -- via `container:run`'s `stdin` option, so there is no shell pipe and no quoting (the stdin stress,
  -- handled by the SDK primitive rather than a hand-rolled `printf | …`).
  function client:produce(topic, ...)
    local payload = table.concat({ ... }, "\n") .. "\n"
    container:run(concat({ PRODUCER, "--topic", topic }, BOOTSTRAP), { stdin = payload })
    return self
  end

  -- Consume up to `max` messages from the beginning, exiting after `timeout` idle. Returns the message
  -- payloads (stdout is one message per line; the "Processed N messages" summary goes to stderr).
  function client:consume(topic, opts)
    opts = opts or {}
    local out = container:run(concat({ CONSUMER, "--topic", topic, "--from-beginning",
      "--max-messages", tostring(opts.max or 1),
      "--timeout-ms", tostring(opts.timeout_ms or 10000) }, BOOTSTRAP))
    return lines(out)
  end

  function client:list_topics()
    return lines(container:run(concat({ TOPICS, "--list" }, BOOTSTRAP)))
  end

  function client:close() end

  return client
end

local kafka = prova.containerized{
  name = "kafka", image = "apache/kafka", tag = "3.9.0", timeout = "90s",
  -- Fixed host port 9092 (a `{ container, host }` ports entry): the advertised listener embeds the
  -- port, so an *external* app under test must reach the broker at the same 9092 the broker advertises.
  -- (The exec client itself uses the container-internal localhost:9092 and wouldn't need this.)
  port = 9092,
  ports = { { container = 9092, host = 9092 } },
  env = function()
    return {
      KAFKA_NODE_ID = "1",
      KAFKA_PROCESS_ROLES = "broker,controller",
      KAFKA_LISTENERS = "PLAINTEXT://:9092,CONTROLLER://:9093",
      KAFKA_ADVERTISED_LISTENERS = "PLAINTEXT://localhost:9092",
      KAFKA_CONTROLLER_QUORUM_VOTERS = "1@localhost:9093",
      KAFKA_CONTROLLER_LISTENER_NAMES = "CONTROLLER",
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP = "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
      KAFKA_INTER_BROKER_LISTENER_NAME = "PLAINTEXT",
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR = "1",
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS = "0",
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR = "1",
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR = "1",
    }
  end,
  url = function(hp) return "127.0.0.1:" .. hp end,
  -- The factory execs into the container; `kafka-topics.sh --list` is the readiness gate (raises
  -- until the broker answers → prova.retry loops through the broker's slow KRaft startup).
  client = function(_url, _opts, container)
    local client = make_client(container)
    client:list_topics()
    return client
  end,
}

return kafka
