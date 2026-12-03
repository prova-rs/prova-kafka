-- Self-test for prova-kafka: each claim in docs/design/contract.md, proven against a real Kafka
-- broker through the docker-exec console tools (the producer reads stdin), the way a consumer uses
-- it. Requires docker; skips otherwise.
--
-- Each proof names the claims it proves with `covers`, so `prova attest` can check that every claim
-- was proven and `prova specs backfill` that every proof is backed by a claim.

local C = "docs/design/contract.md#"
local DOCKER = { "docker" }

local stream = prova.fixture("kafka", Scope.File, function(ctx)
  return require("kafka").container(ctx)
end)

-- Run one of the broker's own tools, for asserting what the client wrapper doesn't expose.
local function tool(r, name, ...)
  local argv = { "/opt/kafka/bin/" .. name, "--bootstrap-server", "localhost:9092", ... }
  return r.container:run(argv)
end

prova.test("container returns a client, a url and the container, ready to answer", {
  requires = DOCKER,
  covers = { C .. "provisions-a-resource", C .. "ready-when-returned" },
}, function(t)
  local r = t:use(stream)
  t:expect(type(r.client)):equals("table")
  t:expect(type(r.url)):equals("string")
  t:expect(r.container):never():is_nil()
  -- The first call after container() returns, with no wait or retry of our own.
  t:expect(type(r.client:list_topics())):equals("table")
  -- The image the contract names.
  t:expect(r.container:run({ "/opt/kafka/bin/kafka-topics.sh", "--version" })):contains("3.9.0")
end)

prova.test("the broker is on the host's port 9092 and advertises localhost:9092", {
  requires = { "docker", "nc" },
  covers = { C .. "fixed-host-port" },
}, function(t)
  local r = t:use(stream)
  t:expect(r.url):equals("127.0.0.1:9092")
  t:expect(tonumber(r.container:host_port(9092))):equals(9092)
  t:expect(shell.run({ "nc", "-z", "-w", "5", "127.0.0.1", "9092" }):ok(), "the host reaches 9092"):is_true()
  -- The address the broker hands its clients.
  t:expect(tool(r, "kafka-broker-api-versions.sh")):contains("localhost:9092")
end)

prova.test("create_topic makes a topic with the asked partitions, and again is a no-op", {
  requires = DOCKER,
  covers = { C .. "create-topic", C .. "list-topics" },
}, function(t)
  local r = t:use(stream)
  local c = r.client
  c:create_topic("single")
  c:create_topic("wide", { partitions = 3 })
  local ok = pcall(function() c:create_topic("wide", { partitions = 3 }) end)
  t:expect(ok, "creating an existing topic does not raise"):is_true()

  local topics = c:list_topics()
  t:expect(topics):contains("single")
  t:expect(topics):contains("wide")

  t:expect(tool(r, "kafka-topics.sh", "--describe", "--topic", "single")):contains("PartitionCount: 1")
  local wide = tool(r, "kafka-topics.sh", "--describe", "--topic", "wide")
  t:expect(wide):contains("PartitionCount: 3")
  t:expect(wide):contains("ReplicationFactor: 1")
end)

prova.test("produce sends each argument as a message, and consume reads them in order", {
  requires = DOCKER,
  covers = { C .. "produce", C .. "consume" },
}, function(t)
  local c = t:use(stream).client
  c:create_topic("orders")
  c:produce("orders", "alpha", "beta with spaces", "gamma ✓")

  local msgs = c:consume("orders", { max = 3, timeout_ms = 15000 })
  t:expect(msgs):equals({ "alpha", "beta with spaces", "gamma ✓" })

  -- max bounds the read, from the beginning.
  t:expect(c:consume("orders", { max = 2, timeout_ms = 15000 })):equals({ "alpha", "beta with spaces" })
  -- Without opts, one message: the first.
  t:expect(c:consume("orders")):equals({ "alpha" })
end)

prova.test("consume returns what it found when the topic holds fewer than max", {
  requires = DOCKER,
  covers = { C .. "consume-timeout" },
}, function(t)
  local c = t:use(stream).client
  c:create_topic("sparse")
  c:produce("sparse", "only")
  t:expect(c:consume("sparse", { max = 5, timeout_ms = 3000 })):equals({ "only" })
end)
