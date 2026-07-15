-- Self-test for prova-kafka: provision Kafka, then create/produce/consume a round-trip through the
-- docker-exec console tools (the producer reads stdin). Requires docker; skips otherwise.

local stream = prova.fixture("kafka", Scope.File, function(ctx)
  return require("kafka").container(ctx)
end)

prova.group("kafka", { requires = { "docker" } }, function(g)
  g:test("create/produce/consume round-trips messages", function(t)
    local c = t:use(stream).client
    c:create_topic("orders")
    c:produce("orders", "alpha", "beta")

    local msgs = c:consume("orders", { max = 2, timeout_ms = 15000 })
    t:expect(#msgs):equals(2)
    t:expect(msgs[1]):equals("alpha")
    t:expect(msgs[2]):equals("beta")
  end)
end)
