# prova-kafka

A Kafka package for [Prova](https://github.com/prova-rs/prova): it provisions a single-node Kafka
broker for a test and drives it over Kafka's console tools, with no native code.

A **docker-exec** package. It provisions an ephemeral `apache/kafka` container, waits for readiness,
and drives the tools already in the image, all through Prova's `prova.containerized` and
`container:run` SDK.

## Use it

Declare the package in your `prova.toml` (prova 0.30 or later):

```toml
[dependencies]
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
    t:expect(r.url):equals("127.0.0.1:9092")
  end)
end)
```

Hand `r.url` (the bootstrap address `127.0.0.1:9092`) to the app under test via its env, and assert the effect
either through the app's API (black-box) or directly with the client here.

## API

`kafka.container(ctx, opts?)` → `{ client, url, container }`

- `url` — `127.0.0.1:9092`, the bootstrap address for the app under test. The port is fixed, not
  random: Kafka hands clients the address it advertises (`localhost:9092`), so the host port must
  match it. One broker runs per host at a time, and port 9092 must be free.
- `container` — the Docker handle (`:host_port`, `:run`, `:logs`, …).
- `client` — the docker-exec client (implemented in `init.lua`; typed in `library/kafka.lua`).

`opts`: `image`, `tag` (default `3.9.0`), `timeout`, the `prova.containerized` options. The broker's
configuration is written for the `apache/kafka` image.

## Requirements

Docker at test time. Gate tests with `requires = { "docker" }` so they skip cleanly where the daemon
is absent.

## Design

The package's contract lives in [`docs/design/contract.md`](docs/design/contract.md), declared as
Prova's spec source in `prova.toml`. Each normative statement there carries a `<!-- claim: id -->`
anchor, and each proof in `proofs/` names the claims it proves with `covers`. CI fails if a claim
has no passing proof, or a proof has no claim.

## Develop

```bash
prova                        # run proofs/ against ./init.lua (needs Docker)
prova package lint init.lua  # check the namespacing grammar
prova attest                 # every claim proven by a proof that passed in the last run
prova specs backfill         # every proof backed by a claim
```

When you change the API, update the contract first, then the proof that covers the claim, then the
code.

MIT licensed.
