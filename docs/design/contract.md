# Contract

This document states what `prova-kafka` guarantees to the projects that depend on it. It is the
package's spec.

Each normative statement carries a `<!-- claim: id -->` anchor. A proof in `proofs/` names the claims
it proves with `covers`. `prova attest` fails on a claim that no passing proof covers, and `prova
specs backfill` fails on a proof that no claim backs.

## Provisioning

<!-- claim: provisions-a-resource -->
`require("kafka").container(ctx)` starts a single-node Kafka broker in KRaft mode, from the
`apache/kafka:3.9.0` image, and returns a table with three fields: `client`, `url` and `container`.

<!-- claim: ready-when-returned -->
`container` returns a broker that is ready: the first command a test sends is answered, with no
wait or retry in the test.

<!-- claim: fixed-host-port -->
The broker listens on the host's port 9092, not a random port, because Kafka hands clients the
address it advertises, and that address must match the one they dial. `url` is `127.0.0.1:9092`, a
bootstrap address to hand an application under test on the host, and the broker advertises
`localhost:9092`.

Because the port is fixed, one broker runs per host at a time, and port 9092 must be free.
Teardown is Prova's: the container is tied to `ctx`, and `prova.containerized` removes it when the
fixture's scope ends.

## The client

The client runs Kafka's console tools inside the container, so it needs nothing installed on the
host.

<!-- claim: create-topic -->
`client:create_topic(name, opts)` creates a topic with `opts.partitions` partitions (1 by default)
and a replication factor of 1. Creating a topic that already exists does nothing and doesn't raise.

<!-- claim: list-topics -->
`client:list_topics()` returns the names of the topics on the broker.

<!-- claim: produce -->
`client:produce(topic, ...)` sends each remaining argument as one message, in order. Each message
is one line, so a message can't contain a newline.

<!-- claim: consume -->
`client:consume(topic, opts)` reads the topic from its beginning and returns up to `opts.max`
messages (1 by default) in order, as a list of strings. Each call starts from the beginning again,
so consuming twice returns the same messages.

<!-- claim: consume-timeout -->
When the topic holds fewer than `opts.max` messages, `client:consume` returns the ones it found
after `opts.timeout_ms` milliseconds without a new message (10000 by default).
