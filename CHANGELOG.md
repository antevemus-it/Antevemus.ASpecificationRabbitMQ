# Changelog

All notable changes to this package are recorded here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the package follows [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [1.0.2] - 2026-12-20

A PATCH release for PHP 8.5 and 8.6: the CI runs them, and the refusal of a `NAN` confirm timeout no longer warns on them. The values accepted and refused do not change.

### Changed

- **CI**: the test matrix runs PHP 8.2, 8.3, 8.4, 8.5 and 8.6 (8.5 and 8.6 added). The Quality workflow (mutation testing) runs on every push to `main` instead of every Monday: the code only changes with a push.

### Fixed

- `RabbitMqTransport`: the refusal of a confirm timeout that is not a positive number writes the value with `var_export` (`0.0`, `-1.0`, `-INF`, `NAN`). With `%s`, PHP 8.5 and later warned "unexpected NAN value was coerced to string" before the `InvalidArgumentException` of a `NAN` timeout, and a handler that turns warnings into exceptions gave the caller that warning instead of the refusal. The values accepted and refused do not change.

### Notes

- Suite: 164 → 166 tests with a RabbitMQ 3.13 broker, none skipped, on PHP 8.2.37, 8.3.37, 8.4.28, 8.5.14 and 8.6.1; without a broker 100 run and 66 are skipped (98 and 66 in 1.0.1). The two new tests are in `RabbitMqTransportTest`: a `NAN` confirm timeout refused with no warning, and the refusal naming each timeout it was given (`0.0`, `-1.0`, `-INF`, `NAN`).

## [1.0.1] - 2026-11-18

### Changed

- Tests: the suite runs the public contract battery of the core, `MessagingContractTestCase` of `antevemus/aspecification` 2.15.0 (`Antevemus\ASpecification\Messaging\Testing`), against RabbitMQ, in place of the private battery of 1.0.0. `RabbitMqContractTest` extends it, and `tests/Support/RabbitMqBench.php` is now an `IMessagingBench` of the core: per instance unique exchanges, per consumer a quorum queue of a unique name bound by the message names it reads, a successor and a restarted process as a new connection once the socket of the dead one is cut and the broker gave back what it held, a lost connection as a transport whose socket is cut as soon as it opens, and the dead letters read from the dead letter queue. The battery brings what the private one did not have: a process started again, a lost connection, a raw body per message name, the secrecy of every reason, report and exception, the order of a key across message names, two benches alive at the same time, and a property sequence of six seeds (the three of 1.0.0 among them). It compares the order within an ordering key and the multiset of the rest; the private battery also compared the order between keys, which the contract does not promise.
- Tests: removed the private battery (`tests/Contract/MessagingContractTestCase.php`), its run over the in-memory pair of the core (`InMemoryContractTest`, `InMemoryBench`; the core runs the battery against its reference), the private bench interface (`tests/Support/MessagingBench.php`) and the private property test (`tests/Property/InterleavingPropertyTest.php`, covered by the property sequence of the battery: its seeds, its deaths of the relay and of the consumer, its poison messages and its assertions). From `FailureScenariosTest`, the relay that dies between the confirm and the mark (a scenario of the battery) left, and the secrecy sweep keeps what is RabbitMQ's own: the AMQP headers of a dead letter and the error of a source that cannot reach the broker. The tests of the topology, the connector, AMQP and the failures that are RabbitMQ's own stay.
- Documentation: the pages on the tests, the READMEs and the roadmap point to the battery of the core and to its manual for authors of a satellite, [Writing a satellite](https://github.com/antevemus-it/Antevemus.ASpecification/blob/main/docs/en/messaging/writing-a-satellite.md).

### Notes

- The API does not change: `src/` is the one of 1.0.0, and the battery of the core passed against it with no change.
- The floor of the core rises from `^2.14` to `^2.15`, the first version that ships the battery (a requirement of the tests of this package; the code of `src/` uses only the messaging hook of 2.14.0).
- Suite: 164 tests, 4 275 assertions with a broker (98 run and 66 skipped without one): Unit 108, Contract 27 (the 22 scenarios of the battery, the property sequence once per seed), Broker 29. Before, on the same broker: 168 tests, 1 805 assertions. Mutation testing over the whole `src/`, unchanged: 274 mutants, 269 killed, 1 time-out, 4 escaped, all equivalent; MSI 98.54%.

## [1.0.0] - 2026-11-15

### Added

- `RabbitMqTransport` (implements the core's `IMessageTransport`): `new RabbitMqTransport(RabbitMqConnector $connector, RabbitMqTopology $topology = new RabbitMqTopology(), float $confirmTimeout = 5.0)`. `send()` publishes the batch to the topic exchange of the topology, the routing key being the message name, the body the core's wire form (`Message::toJson()`, `content_type` application/json), persistent (`delivery_mode` 2), with `message_id`, `type` and `timestamp`, and the headers `aspec-tenant` and `aspec-ordering-key` when the message has them. Publisher confirms are always on and awaited once per batch: a `basic.ack` confirms a message (its broker id is the message id); a message returned as unroutable (the `mandatory` flag, `312 NO_ROUTE`) fails even though the broker acknowledges it afterwards; a `basic.nack` fails; a failure of the connection or of the channel, or no answer within the timeout, fails every message not confirmed yet and closes the connection, which the next send reopens. `send()` never throws; no reason carries the payload. `close()`.
- `RabbitMqSource` (implements the core's `IMessageSource`): `new RabbitMqSource(RabbitMqConnector $connector, string $queue, RabbitMqTopology $topology = new RabbitMqTopology(), int $pollIntervalMs = 25, float $confirmTimeout = 5.0)`. `receive($max, $waitMs)` pulls with `basic.get` and manual acknowledgement until it has `$max` deliveries or the queue is empty, polling an empty queue every `pollIntervalMs` until `$waitMs` runs out; the body is read by `ReceivedMessage::decode()` (an invalid body is an invalid delivery, never dropped); the delivery count is `x-delivery-count + 1` (the `redelivered` flag counts as the second delivery when the header is absent), plus the redeliveries the source made itself; the broker id is `<connection>.<delivery tag>`. `ack()` is `basic.ack`. `reject($requeue = true)` keeps the delivery, unacknowledged, and hands it out again before anything newer, in the order the deliveries were first received. `reject($requeue = false)` publishes the body and properties, with a confirm and `mandatory`, to the dead letter exchange, adds `aspec-dead-reason`, `aspec-dead-delivery-count` and `aspec-dead-queue`, and only then acknowledges the original. A failure of the broker closes the connection, forgets what the source held (the broker gives it back) and throws a `MessagingException` of the core naming the queue and the broker. `heldCount()`, `close()`, `queue()`, `DEFAULT_POLL_INTERVAL_MS`.
- `RabbitMqTopology`: a durable topic exchange (`aspec.messages` by default), per consumer a durable quorum queue bound by routing-key patterns with `x-dead-letter-exchange` and `x-dead-letter-routing-key`, a durable direct dead letter exchange (`<exchange>.dead`) and per consumer a quorum dead letter queue `<queue>.dead`. `declare($connector, [queue => patterns])`, `declareExchanges($channel)`, `declareQueue($channel, $queue, $patterns)`, all idempotent; `exchange()`, `deadLetterExchange()`, `deadLetterQueueOf()`; the rules of a name and of a pattern as constants.
- `RabbitMqConnector`: from the host, port, credentials, virtual host, timeouts and heartbeat (an `AMQPStreamConnection` of php-amqplib per connection), `fromUrl('amqp://user:password@host:port/vhost')` or `fromFactory(Closure)` (TLS or any option of php-amqplib); `describe()` names the broker without the credentials, and the password (and the URL) is a `#[SensitiveParameter]`.
- Documentation in `docs/en` and `docs/pt-BR` (Docs Kit format), every PHP block run by the test suite, the ones that talk to a broker against the test broker.

### Notes

- Requires `antevemus/aspecification` `^2.14` and `php-amqplib/php-amqplib` `^3.7` (pure PHP; `ext-sockets` and `ext-mbstring`; the `amqp` PECL extension is not needed); RabbitMQ 3.13 or later. Uses only the public API of the core's messaging hook, and the core is not changed.
- **Quorum queues**, because they count the deliveries (`x-delivery-count`), which gives the consumer a delivery count that survives a dead process and lets it dead-letter a message that keeps killing its worker.
- **The requeue is kept in the source**: measured against RabbitMQ 3.13, a quorum queue puts a message rejected with requeue at the tail of the queue, behind the later messages of its ordering key, which would break the contract of the hook (a requeued delivery comes back before any later delivery of its key). The source keeps it, still unacknowledged; a dead process leaves it to the broker, which gives the deliveries of a closed connection back at the head of the queue, in order. Consequence, declared: the redeliveries a source made itself are not known to the broker, so after a crash the delivery count restarts from the broker's.
- **Pull, not push**: `basic.get`, so the source never holds a message the consumer was not handed, and `basic.qos` does not apply; the bound on the deliveries in flight is the `$max` of `receive()`.
- **Dead letters published by the source**, not by `basic.nack` without requeue, so that they carry the reason in a header; the broker's own dead letters (a delivery limit, a TTL) reach the same queue through the queue arguments.
- PHP `^8.2`; the same suite passes on PHP 8.2.34 and 8.4.27.
- Suite: 168 tests, 1 805 assertions with a broker (113 run and 55 skipped without one): Unit 108, Contract 24 (12 scenarios over the core's in-memory pair and over RabbitMQ, the same transcripts), Broker 30, Property 6 (3 seeds × 150 steps over each pair). Mutation testing over the whole `src/`: 274 mutants, 269 killed, 1 time-out, 4 escaped, all equivalent (listed in `infection.json5`); MSI 98.54%.
- The CI of GitHub goes green only once `antevemus/aspecification` 2.14.0 is on Packagist.
