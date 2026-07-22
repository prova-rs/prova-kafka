# prova-kafka

A stream resource plugin for [Prova](https://github.com/prova-rs/prova) — Kafka streams — docker-exec over the console tools, zero native code.

A **docker-exec** plugin: zero native code. It provisions an ephemeral `apache/kafka` container, waits
for readiness, and drives the CLI already in the image (`kafka`) — all through Prova's
`prova.containerized` + `container:run` SDK.

## Use it

Declare the plugin in your `prova.toml`:

```toml
[plugins]
kafka = "prova-rs/prova-kafka@v1"   # org/repo shorthand (fetched, pinned, cached)
```

Then in a test:

```lua
local kafka = require("kafka")

local resource = prova.fixture("kafka", Scope.File, function(ctx)
  return kafka.container(ctx)          -- provisions, waits, attaches a client, ties teardown
end)

prova.group("example", { requires = { "docker" } }, function(g)
  g:test("does the thing", function(t)
    local r = t:use(resource)
    -- r.client:...   -- drive it
    t:expect(r.url):matches("^kafka://")
  end)
end)
```

Hand `r.url` (a `kafka://…` endpoint) to the app under test via its env, and assert the effect
either through the app's API (black-box) or directly with the client here.

## API

`kafka.container(ctx, opts?)` → `{ client, url, container }`

- `url` — `kafka://127.0.0.1:<port>`, the endpoint for the app under test.
- `container` — the Docker handle (`:host_port`, `:run`, `:logs`, …).
- `client` — the docker-exec client (implemented in `init.lua`; typed in `library/kafka.lua`).

`opts`: `image`, `tag` (default `3.9.0`), `timeout` — the `prova.containerized` options.

## Requirements

Docker at test time. Gate tests with `requires = { "docker" }` so they skip cleanly where the daemon
is absent.

## Develop

```bash
prova                       # runs proofs/ against ./init.lua (needs Docker)
prova plugin lint init.lua
```

MIT licensed.
