---@meta kafka
--- prova-kafka — Kafka streams via docker-exec over the console tools, zero native code: the
--- client shells into the broker container and drives `/opt/kafka/bin/kafka-*.sh`.
---
--- Editor-only type stub for `require("kafka")`: it gives consumers completion and signatures and
--- ships nothing at runtime. Keep it in sync with init.lua's public API.

local kafka = {}

--- Options for `kafka.Client:create_topic`.
---@class kafka.CreateTopicOpts
---@field partitions? integer  # partition count (default 1; replication factor is always 1)

--- Options for `kafka.Client:consume`.
---@class kafka.ConsumeOpts
---@field max? integer         # maximum messages to read (default 1)
---@field timeout_ms? integer  # idle timeout before the consumer exits (default 10000)

--- The docker-exec Kafka client: every method execs the console tools inside the broker container
--- against the container-internal listener (localhost:9092).
---@class kafka.Client
local Client = {}

--- Create `name` if it does not already exist (`--if-not-exists`); returns self for chaining.
---@param name string
---@param opts? kafka.CreateTopicOpts
---@return kafka.Client
function Client:create_topic(name, opts) end

--- Produce one or more messages to `topic` (the console producer reads them from stdin, one per
--- line); returns self for chaining.
---@param topic string
---@param ... string  # message payloads
---@return kafka.Client
function Client:produce(topic, ...) end

--- Consume up to `opts.max` messages from the beginning of `topic`, exiting after `opts.timeout_ms`
--- idle. Returns the message payloads, one per element.
---@param topic string
---@param opts? kafka.ConsumeOpts
---@return string[]
function Client:consume(topic, opts) end

--- List all topic names on the broker.
---@return string[]
function Client:list_topics() end

--- No-op (the exec client holds no connection); present so the resource shape is uniform.
function Client:close() end

--- The provisioned broker resource (the standard containerized shape).
---@class kafka.Resource
---@field client kafka.Client            # the attached docker-exec client
---@field url string                     # host-vantage broker address ("127.0.0.1:<mapped port>")
---@field host string                    # "127.0.0.1"
---@field port integer                   # the mapped host port
---@field container any                  # the docker Container handle (`:run`, `:host_port`, …)
---@field network? prova.NetworkVantage  # present when provisioned on a topology network

--- Provision an ephemeral single-node KRaft broker (apache/kafka), wait until it answers
--- `kafka-topics.sh --list`, tie teardown to `ctx`, and return the resource. The advertised
--- listener is fixed at host port 9092 so an external app under test can reach the broker at the
--- same address it advertises; the exec client itself uses the container-internal listener.
--- `opts` overrides the recipe at call time (`image`, `tag`, `timeout`, `env`, and
--- `network`/`alias` inside a topology).
---@param ctx prova.Context
---@param opts? table
---@return kafka.Resource
function kafka.container(ctx, opts) end

--- The raw client factory (the recipe's `client` facet): execs into an already-running broker
--- container and probes readiness with `kafka-topics.sh --list`. `url`/`opts` are unused — the
--- docker-exec client needs only the container. Prefer `kafka.container`, which wires this up.
---@param url string
---@param opts table
---@param container any  # the broker's docker Container handle
---@return kafka.Client
function kafka.client(url, opts, container) end

return kafka
