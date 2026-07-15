---@meta kafka
--- LuaCATS annotations for the `kafka` Prova plugin — the consumer-facing contract for
--- `local kafka = require("kafka")`. prova syncs this into a project's `annotations/` so
--- `require("kafka")` resolves by module name. Keep in step with `../kafka.lua`.

---A docker-exec Kafka client (drives the console tools inside the container).
---@class kafka.Client
local Client = {}

---Create a topic (idempotent).
---@param name string
---@param opts { partitions?: integer }?
---@return kafka.Client self
function Client:create_topic(name, opts) end

---Produce one or more messages (one per argument) to a topic.
---@param topic string
---@param ... string message payloads
---@return kafka.Client self
function Client:produce(topic, ...) end

---Consume up to `max` messages from the beginning, exiting after an idle timeout. Returns payloads.
---@param topic string
---@param opts { max?: integer, timeout_ms?: integer }?
---@return string[] messages
function Client:consume(topic, opts) end

---@return string[] topic names
function Client:list_topics() end

---No-op; the container teardown reaps everything.
function Client:close() end

---The provisioned Kafka: `{ client, url, container }`.
---@class kafka.Resource
---@field client kafka.Client the client to drive Kafka
---@field url string the bootstrap endpoint for the app under test
---@field container prova.Container the raw container (host_port, logs, run, exec, stop)

---@class kafka
local kafka = {}

---Provision an ephemeral Kafka broker and return the resource. Teardown is tied to `ctx`.
---@param ctx prova.Context
---@param opts table? image/tag/port overrides
---@return kafka.Resource
function kafka.container(ctx, opts) end

return kafka
