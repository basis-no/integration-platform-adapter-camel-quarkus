# Changelog

## Unreleased

- Security: credentials in error texts no longer reach the Message Store, the
  shared DLQ topic or the log. A failed send's exception names the receiver's
  URL, query included, and the adapter stored that text in the message log, the
  attempt and its steps and the step ledger, published it in `x-bip-error` on
  the DLQ topic, and logged it. Every URI in such a text is now masked by the
  stored-endpoint rule (user info, and parameters such as `code`, `sig`, `key`
  or a credential-like name), also in the failures the adapter logs, whose class
  names and stack traces stay, and in the lines of Camel's error handlers the
  adapter installs, including the failure logged when parking fails. Each text
  is masked once, as the .NET adapter does, so that both adapters store the same
  text for the same failure. Not
  covered: a failure of the parking endpoint or route itself; for an input that
  is not a managed Kafka input, Camel's
  `FatalFallbackErrorHandler` line and the consumer's own failure line; the
  Kafka client's own logs; and credentials that are not in a `scheme://` URI.
  See
  [Terminal Kafka Failure](docs/retry-dlq-replay.md#terminal-kafka-failure).
  Upgrade: error texts show `xxxxxx` where they showed credentials; a DLQ reader
  or alert that matched an unmasked value in `x-bip-error` must match the
  masked form. A text with a URI that cannot be masked within about a second,
  or with more than 20 URIs, shows `xxxxxx` for the rest. A structured log shows
  a masked failure's class as `ErrorTextMasking$MaskedFailure`, with the
  original class in its text. Rows and DLQ records written before keep their
  text: rotate any credential that has appeared in the URL of a failed send.
- Security: the credential-name rule masks `X-JWT-Assertion`, `PrivateKey` and
  other names containing `assertion`, `privatekey`, `jwt` or `bearer`, and no
  longer exempts every `x-bip-*` name: only the adapter's own envelope headers
  and `Idempotency-Key` stay readable. The rule decides which header values are
  masked in a parked DLQ record, which of a consumed record's credential headers
  an HTTP send withholds, which published headers the Kafka-publish warning
  names, which query parameters a stored endpoint masks, and which names an
  output checkpoint refuses.
  Upgrade: a consumed record's `X-JWT-Assertion` or `PrivateKey` header no
  longer reaches HTTP receivers; an application's own `x-bip-…-key` or
  `x-bip-…-token` header is masked in the parked copy, stays bytes at the Kafka
  boundary instead of turning into text, and so is withheld from HTTP sends
  like any other consumed credential header; the Kafka-publish warning names
  these headers too; stored endpoints mask
  `?jwt=`, `?assertion=` and `?bearer=` values. An output checkpoint's
  `header-names` that names such a header now refuses to start; see
  [Upgrading to 0.4](docs/upgrading-to-0.4.md). The .NET adapter needs the same
  names for its stored endpoints to stay identical.
- Security: a Key-Value Store write that the database refuses no longer copies
  the row into the error. PostgreSQL's text for a constraint or data error names
  the failing row, the stored value included, and the adapter stored, parked and
  logged it as the message's failure. The error now names the key's operation,
  the limit and the SQLSTATE only.
- Security: the resend endpoint answers a failure it does not expect itself.
  It caught only its own replay failures, and any other exception went to
  Quarkus's error handling, which in dev and test mode answers the caller with
  the failure's class, text, source lines and stack trace, and in every mode
  logs the failure unmasked. Such a failure is now answered `500` with `status`
  `FAILED` and a fixed `error` saying that whether the replay was published is
  not known, as the .NET adapter's `RESEND_FAILED` does, and is logged once,
  masked. The endpoint's other answers are unchanged. A failure that carries
  an HTTP answer of its own, such as a `WebApplicationException` from an
  application's own `MessageReplayService` or one an application's
  `ExceptionMapper` handled, is now answered the same way. See
  [Manual Replay](docs/retry-dlq-replay.md#manual-replay).
  Upgrade: a caller that read Quarkus's `details` from such an answer reads the
  endpoint's `error` instead; the failure itself is in the log. An application
  whose own replay service or exception mapper chose the answer to a failure
  gets the `500` instead.
- Security: a failed HTTP input no longer sends its caller the failure text.
  In 0.3.1 to 0.3.6 and 0.4.0-rc1 the adapter set `x-bip-error` and
  `x-bip-dlq-at` on the exchange of an input that is not a managed Kafka input,
  which it parked or, from 0.3.4, handed back with its failure, and
  `platform-http` copies an exchange's headers into its answer, so the caller
  received the failure text, which names a failed send's receiver URL, query
  included, unmasked. The dead-letter
  route now hands such a failure back before anything sets these headers (see
  the `onException` entry below), so the caller gets the status and Camel's
  empty body; `HttpCallerErrorAnswerTest` holds this.
  Upgrade: an HTTP caller that read `x-bip-error` from the answer gets the
  status only.
- Security: a consumed record's `x-bip-redo-steps` makes the adapter send a
  delivered step again only for the adapter's own replay, and only once. Before,
  any record that carried the header and the id of a delivered message, from
  any producer on the input topic, and any HTTP request to a route the adapter
  tracks, re-ran the listed steps past the delivered-step ledger, with no replay
  audit and no new attempt. Now the list is honoured only on a managed Kafka
  input, while replay is enabled, on a record marked `x-bip-replay: true` that
  matches a `REQUESTED` or `PUBLISHED` replay audit row for its message id,
  integration, topic, attempt and redo list, as long as that attempt is not
  completed or parked. A `FAILED` outcome no longer replaces a completed or
  parked attempt's row, so a copy of a replay record that fails cannot reopen
  its redo. A replay whose record was published but whose audit row cannot be
  marked `PUBLISHED` now succeeds, with a warning, instead of failing: the row
  stays `REQUESTED`, and requesting it again would publish a second replay. Any
  other record's list is dropped with a warning. See
  [Redo Steps](docs/retry-dlq-replay.md#redo-steps).
  Upgrade: an operator's resend works as before. A tool that writes
  `x-bip-redo-steps` on records itself, not through the resend endpoint, no
  longer redoes anything. The Message Store login needs read access to
  `bip_message_replay_audit` and `bip_message_attempt` for redo; without it, a
  redo is ignored with a warning. A record with a redo list that names a
  delivered step costs one more store read. An application's own
  `StepOutcomeStore` must implement `isAuthorisedReplay`, or no redo is
  honoured.
- Security: message ids and the other values the adapter takes from a record
  are written to the log with control characters, line and paragraph
  separators, bidirectional controls and invisible format characters escaped as
  `\uXXXX` (and a backslash as
  `\\`), so a value with CR/LF can no longer forge or hide log lines. The same
  applies to the adapter's error texts that name a message id or step key.
- A record whose `x-bip-attempt` or `x-bip-schema-version` is not a whole number
  is recorded with attempt 1 or schema version 1 and a warning that names the
  header. Before, the outcome write failed after the route had run, the failure
  was ignored, and a later commit moved past the record: the message was
  processed, or parked, but had no row in the Message Store and could not be
  resent. An unexpected failure while the outcome is built now leaves the record
  uncommitted, so it is read again.
- A send whose `DELIVERED` outcome could not be written is not made again on
  the record's next read in the same process
  ([#137](https://github.com/basis-no/integration-platform-adapter-camel-quarkus/issues/137)).
  Before, with a Message Store that could be read but not written (a read-only
  database after a failover, a lost write privilege), every read of the record
  passed the ledger check, sent again and failed to write the outcome, without
  end. Now the write is tried again in place a few times, then kept in memory
  for the record, and the next read writes it before the ledger check and skips
  the send. A record without `x-bip-message-id` keeps its generated id while it
  is read again. A store failure also ends the attempt: no later send of it
  through `to` or `toD`, tracked or not, nor a redelivery of the failed one, is
  made. The ERROR lines for a record that is not committed name the store
  error's class (`storeError=read-only`, `privilege`, `schema`, `record-data`,
  `checkpoint` or `unavailable`) and its SQLSTATE. See
  [Steps and idempotency](docs/steps-and-idempotency.md#a-send-whose-delivered-outcome-could-not-be-written).
  Upgrade: a restart or a rebalance still loses the kept outcomes, so the next
  read in another process can send once more. While the store refuses writes, a
  step takes up to about 3.5 seconds longer for the waits between the tries; when
  it stops answering, each try runs to its call timeouts, up to about 40 seconds
  in all at the defaults (about 30 when every try runs to the network timeout). The dead letter channel and an application's own
  `onException` do not run for an attempt that a store failure ended.
- A Kafka record whose envelope values the Message Store cannot hold is parked
  and recorded without them, and committed, instead of blocking its partition
  ([#138](https://github.com/basis-no/integration-platform-adapter-camel-quarkus/issues/138)).
  Before the route runs, `x-bip-message-id`, `x-bip-correlation-id`,
  `x-bip-content-type`, `x-bip-source-system` and `x-bip-target-system` are
  refused when they contain a NUL byte or are longer than 1,024 bytes; a step
  outcome or outcome write that fails for the record's own data (SQLSTATE class
  `22`, `54000`) takes the same path. A refused `x-bip-message-id` is replaced
  by an id derived from the record's position, shared with the .NET adapter.
  After three records in a row whose data the store refused on a partition, the
  next one is held back. A failure text with U+0000 is stored with U+FFFD.
  See [A record whose own values the store cannot hold](docs/retry-dlq-replay.md#a-record-whose-own-values-the-store-cannot-hold).
  Upgrade: an envelope value over 1,024 bytes, which the store accepted
  before, is now refused and its record parked.
- Documentation: the query in `docs/steps-and-idempotency.md` (Replay Roles)
  that lists an integration's step ids now also masks `code`, `sig`, `key`,
  `pwd` and other credential parameters, such as `passwd`, `session` and
  `cookie`, that rows recorded before the stored-endpoint masking rule kept in
  clear. Before, it printed them.
- A Kafka input that arrives as a claim check, on a replay or a DLQ resend, and
  whose object can never pass its check is parked in the DLQ as its claim check
  and committed after the DLQ accepted it, instead of being read again forever
  and holding up every later record of its partition: its object's SHA-256 does
  not match the reference, the store reports another size or the object has more
  bytes, the object store answers that the key does not exist, the reference has
  expired, or the claim check is malformed or its headers do not match it (parked
  as it came, with a metadata-only row). Its outcome is `DLQ`. A failure that may
  pass is read again as before: an object store that cannot be reached, refuses
  access or times out, a bucket that does not exist, a download that ends before
  the reference's size (reported as `ended after N of its reference's M bytes`), a
  reference outside the configured bucket or prefix, a full or unwritable spool,
  and any failure on the first attempt of a streamed input. A missing object is
  now reported as `Payload object does not exist: <ref>` when the store answers
  that the key does not exist (a one-byte GET after the HEAD tells a missing key
  from a missing bucket); otherwise still as `Payload object is unavailable`. An
  application's own `PayloadObjectStore` throws the new
  `UnresolvablePayloadException` only when its store answered that the object
  does not exist or has another size than the reference. See
  [Object Metadata and Verification](docs/payload-storage.md#object-metadata-and-verification)
  ([#160](https://github.com/basis-no/integration-platform-adapter-camel-quarkus/issues/160)).
  Upgrade: watch the DLQ for replays and resends whose object is gone, changed
  or expired; they are parked before their route runs. A host clock far ahead,
  or an endpoint setting that points at another store, parks the claim checks
  it reads. On AWS S3, grant `s3:ListBucket` on the payload prefix so that a
  deleted object is answered as missing (404), not refused (403).
- An input whose payload is in object storage is checked in full, its size and
  SHA-256 against its reference, before its route reads any of it: on a replay
  of a claim-checked input and on the first attempt after the adapter stored a
  streamed input. The adapter copies the object to a local file while checking
  it, holding one 64 KiB buffer whatever the object's size, and hands the route
  a stream of the checked copy; the copy is deleted when the exchange is done,
  and a copy left by a crashed process is deleted at the next start. Before, the
  SHA-256 was checked only when the route read the stream to its end, so a route
  that read part of a changed object used bytes that were never checked. A
  changed, truncated, missing or expired object, an object store failure, and a
  spool that is full or not writable now fail the input before its route runs:
  its outcome is `FAILED`, nothing is parked and its Kafka offset is not
  committed (a claim check that can never pass is parked; see the entry above).
  Before, such a failure during capture or resolution was only logged
  by Camel at WARN and the route ran anyway. New deployment settings:
  `basis.message-store.payload.spool-directory` (default
  `<java.io.tmpdir>/basis-payload-spool`) and
  `basis.message-store.payload.spool-max-bytes` (default `10737418240`, at least
  `object-max-bytes` in `tiered` mode). See
  [Object Metadata and Verification](docs/payload-storage.md#object-metadata-and-verification).
  Upgrade: in `tiered` mode, give the spool directory room for `spool-max-bytes`
  (a pod's ephemeral storage, or a mounted volume); startup refuses a
  `spool-max-bytes` below `object-max-bytes`. A route now gets the checked
  copy's stream instead of the object store's, and the stream is closed when the
  boundary exchange is done: a route that hands it to work that reads it later,
  such as a `wireTap` without stream caching, must read it first.
- A `rest:` send through `http`, `vertx-http` or `netty-http` leaves a consumed
  Kafka record's credential headers and Camel's `kafka.*` / `CamelKafka*`
  consumer headers out of its request, whichever EIP sends, as other HTTP sends
  do. Its producer replaces the header filter of the HTTP endpoint it sends
  through, so the adapter now sets that producer's `headerFilterStrategy`
  parameter when the `rest:` endpoint is registered: the component's rest
  filter, or the `rest` component's own filter if one is set, together with the
  record's headers. The path and query bind from the exchange's headers as
  before. A `rest:` send through another producer component fails when its
  producer is created (or at its first request), also when the `rest`
  component has its own filter, instead of sending the headers. Not covered: a
  `rest-openapi:` send, which can replace the `rest:` endpoint's parameters and
  with them the adapter's filter
  ([#158](https://github.com/basis-no/integration-platform-adapter-camel-quarkus/issues/158)).
  A REST DSL service, a `rest:` endpoint that is a route's input, is
  left as it is: its consumer reads the endpoint's parameters without the
  adapter's filter, and a send through the same endpoint is filtered. See
  [Kafka Consumers](docs/ingress-and-scaling.md#kafka-consumers).
  Upgrade: a receiver behind a `rest:` send that got a caller's credential
  forwarded from the record no longer gets it and may answer 401; set the
  header in the route as text to forward it deliberately. A `rest:` send
  through a producer component other than these three no longer starts.
  Remove the headers before a `rest-openapi:` send.
- A Kafka boundary route that holds records in memory after its input
  completes refuses to start, naming the route and node: Camel's `resequence`
  (batch or stream), or an `aggregate` on Camel's in-memory repository (the
  default) or on a repository reference that cannot be resolved, in the route,
  its circuit-breaker fallbacks, or a `direct:` route it sends to with a fixed
  URI (`to`, or `toD`/`enrich` without `${...}`, placeholders resolved). The adapter
  commits a completed input, so a restart before the held record was released
  lost it: it was neither delivered nor read again (shown by
  `InMemoryHoldRestartTest`). Upgrade: give such an `aggregate` a persistent
  `aggregationRepository`. A `resequence` on a Kafka boundary has no
  replacement yet; a durable resequencer is planned (#36). See
  [Holding Records in Memory](docs/message-lifecycle.md#holding-records-in-memory).
- The `postgres` sink writes the attempt row before the summary row again, as
  adapter 0.3.6 does. Before, `main` wrote the summary first, so a 0.3.6 pod and
  a pod of this version that wrote the same message and attempt at once, as can
  happen during a rolling upgrade, could deadlock: PostgreSQL aborted one write
  and its record was read again. An S3 object payload still keeps its first
  expiry: the attempt row takes it from the summary in the same transaction, so
  history and summary show the same expiry. A rolling-upgrade test runs the
  released 0.3.6 adapter next to this one against one Message Store. No schema
  change.
- The HTTP client inside Camel's `http` component no longer repeats a request
  by itself: the adapter sets `automaticRetriesDisabled` on every instance of
  it, under any name (`http`, `https` or the application's own), unless the
  application sets `camel.component.<name>.automatic-retries-disabled`. Before,
  the client repeated a request answered with 503 or 429 once, POST included,
  inside one Camel attempt and outside the step ledger, and waited for any
  `Retry-After` with no upper limit on the Kafka consumer thread. Every repeat
  is now a recorded Camel redelivery, sent with the step's `Idempotency-Key`,
  so `auto_redelivery_count` matches the requests a receiver got. After a 429
  or 503 from `http`, `https` or `vertx-http`, the `dlq` mode's default and
  `ip-slow-backend` configurations wait for the receiver's `Retry-After`
  (seconds or an HTTP date) as a minimum: the longer of it and the configured
  delay, so `0` or a past date changes nothing. The wait must fit the budget:
  for a Kafka input, its poll interval (`additionalProperties` included) less
  the time the exchange has run and a 20 % margin; otherwise the
  configuration's maximum delay. A longer wait is not used: the configured
  delays apply and the message is parked when they are exhausted, instead of
  Kafka removing the consumer from its group. A non-Kafka input, such as an
  HTTP request a route answers, can now hold its synchronous caller for up to
  each redelivery's maximum delay (3 × 60 s with the default configuration)
  when the receiver asks for it. See
  [Automatic Retry](docs/retry-dlq-replay.md#automatic-retry).
  Upgrade: a receiver that answered 503 or 429 once and then succeeded is now
  retried after the configured delay or its `Retry-After`, and the attempt
  records one more redelivery. The property is the only way to keep the
  client's own retries: an application that turns them on in code, in a
  `ComponentCustomizer` or with a retry strategy through `httpClientConfigurer`
  must set `camel.component.<name>.automatic-retries-disabled=false`. A route
  that answers a synchronous caller and calls a receiver that sends long
  `Retry-After` values should use `ip-no-retry` or short delays of its own.
- Polling routes run on one replica at a time. Every route whose consumer polls
  on a schedule (`timer:`, `quartz:`, `cron:`, `scheduler:`, and Camel
  scheduled-poll consumers such as `file:`, `ftp:`, `sftp:` and `sql:`) does
  its work only on the replica that holds the route's lease, the Key-Value
  Store key `lease/<routeId>`: a 30 second lease renewed every 10 seconds, so
  another replica takes over within about 10 seconds after an orderly stop and
  within about 40 seconds after a crash. Routes start and stop as before; the
  lease gates each poll or trigger inside the route. `master:`, Kafka, HTTP,
  broker-queue, `direct:` and `seda:` routes are not gated. Without
  `bip_key_value`, or without a Key-Value Store (no Message Store datasource or
  `app.name`), polling routes run on every replica as before, with one warning
  per route; an unreachable Key-Value Store keeps their work stopped. A route
  listed in the new `basis.message-store.single-active.excluded-routes` runs on
  every replica. A `timer:` with a finite `repeatCount`, such as a one-shot
  initialization timer, is not leased: it runs on every replica, with a startup
  WARN, because a tick dropped on the new pod of a rolling update would never
  fire again. An ingress normalization route whose polling source is
  coordinated this way is accepted with several declared replicas, and then
  requires its lease: without `bip_key_value` it does no work and logs an
  ERROR, instead of running on every replica. A polling route whose consumer
  the adapter cannot gate (neither a scheduled-poll consumer nor a timer,
  Quartz or cron trigger) refuses to start unless it is excluded. The gauge
  `integration_single_active_lease{route}` reports 1 held, 0 waiting, 2
  uncoordinated, 3 stopped because the route needs its lease and there is no
  Key-Value Store. The Key-Value Store's first call fails with the new
  `KeyValueStoreNotConfiguredException` (an `IllegalStateException`) when the
  application has no Message Store datasource, an inactive one, or no
  `app.name`. See [Single-Active Routes](docs/single-active.md).
  Upgrade: with `bip_key_value` provisioned, a polling route that ran on every
  replica now runs on one; list a route that must run on every replica (a
  per-replica cache refresh or heartbeat) in
  `basis.message-store.single-active.excluded-routes`. Give polling routes
  stable ids, since the lease is named after the route id. The first ticks
  after startup wait for the Message Store check and the lease. A queue
  consumed by polling, such as `aws2-sqs:` or `azure-storage-queue:`, becomes
  single-active too, so its consumption no longer scales with replicas; use a
  broker consumer, or list the route, where several replicas should share a
  queue. A poll still in flight when its lease is lost runs to its end and can
  overlap with the next holder's: bound polls (`maxMessagesPerPoll`), use the
  source's read lock or move, and keep the work idempotent.
- The adapter logs a warning when it journals a message id that another
  integration already journaled on the same Message Store, as adapter 0.3.6
  does: once per pair of integrations, then at most every ten minutes with the
  number of such messages since. The Message Store keeps one summary row per
  message id and one attempt row per id and attempt, so a downstream
  integration that adopts the upstream's forwarded `x-bip-message-id` takes
  over its rows; before, `main` did this without a log line. A replay by the
  same integration is not reported. With the optional message recovery SQL or
  row-level isolation between integrations, the refused write is the signal
  instead. Give each integration its own `x-bip-message-id` and carry
  continuity in `x-bip-correlation-id`. The warning goes away when each
  integration owns its message ids
  ([#30](https://github.com/basis-no/integration-platform-adapter-camel-quarkus/issues/30)).
- The failure handling follows the input type instead of one global setting.
  A Kafka boundary parks a failed message in the DLQ and commits after it, as
  before. An HTTP audit-only boundary records `FAILED`, hands the failure back
  to its caller and is never replayable (metadata-only, `replay_disabled_reason`
  "a synchronous HTTP boundary is not replayable"), whatever
  `basis.message-store.failure-mode` and `basis.message-store.replay.enabled`
  say. So both can run in one application: add the HTTP route id to
  `basis.message-store.boundary-routes` next to `auto`, for example
  `auto,receive-order`. Before, the preview needed `failure-mode=record-failed` and
  `replay.enabled=false`, and startup refused it next to a Kafka boundary. A
  synchronous HTTP request remains not replayable in 0.4; to make its downstream
  work replayable, publish it to the Kafka input. The docs have a table of what
  happens to a failure, and where a replay starts, per input type
  ([Failure and Replay per Input Type](docs/retry-dlq-replay.md#failure-and-replay-per-input-type)),
  and the JMS rules for normalized queues
  ([JMS Queues](docs/ingress-and-scaling.md#jms-queues)).
  Upgrade: nothing to do for an existing configuration. A preview application
  may drop `failure-mode=record-failed` and `replay.enabled=false`;
  `record-failed` is still accepted, and still refused together with a Kafka
  boundary. A `jms:queue:` normalization input needs
  `acknowledgementModeName=CLIENT_ACKNOWLEDGE`: with camel-jms's default
  `AUTO_ACKNOWLEDGE`, a message whose route failed is not delivered again
  ([#123](https://github.com/basis-no/integration-platform-adapter-camel-quarkus/issues/123)).
- Every statement of a Postgres sink or Postgres step outcome store call is
  bounded: the call runs in its own transaction with a statement timeout
  (`basis.message-store.statement-timeout`, default 10 s) and a lock timeout
  (`basis.message-store.lock-timeout`, default 5 s), set for that transaction
  only, each statement has a JDBC query timeout of the statement timeout, and
  the JDBC network timeout is the statement timeout plus 5 seconds. At the
  defaults a step-outcome call ends within about 10 s and the sink's record
  (up to four statements) within about 40 s. Before, a call waited without
  limit on a held lock or a database that stopped answering, and held the
  Kafka consumer thread past `max.poll.interval.ms`. A timeout is a Message
  Store failure: the record is not committed and is read again. Startup
  refuses a timeout under 1 ms, or a lock timeout longer than the statement
  timeout. On a connection already in an application transaction (such as a
  JTA transaction), the step outcome store joins it as before and only the
  query and network timeouts apply.
  A commit that PostgreSQL reports with a warning is a store failure too: a
  synchronous commit whose wait for the standby was cancelled returns with only
  a warning ("committed locally, but might not have been replicated"), and the
  record is now read again and its outcome written again (the writes are
  idempotent) instead of being committed to Kafka. `statement_timeout` does not
  end a synchronous commit's wait; the network timeout does. The call's own
  transaction sets `client_min_messages` to `warning`, so that a role or
  database setting of `error` cannot hide the warning.
  Upgrade: an outcome or step-outcome statement that legitimately needs longer
  fails now; raise the property. Set `loginTimeout` in the JDBC URL as well
  (see [Message Store call timeouts](docs/configuration.md#message-store-call-timeouts)).
- [Upgrading from 0.3.x to 0.4.0](docs/upgrading-to-0.4.md) collects what to
  do before upgrading, the behaviour that changed on purpose (the stricter
  `dlq-uri` check, a stopped exchange that fails being read again,
  `boundary-routes`, object-backed inputs parked as their claim check, with
  its known limitation) and the upgrade actions below. The getting-started
  page documents the Camel health bridge and the readiness probe timeout, and
  the payload storage page the edge of the replay expiry cap, which until now
  were only in the 0.3.6 notes.
- Startup refuses a credential-like name in
  `basis.message-store.step.output-checkpoint.header-names`, naming each one,
  by the rule that masks header values in parked DLQ records (`Authorization`,
  cookies, names containing `token`, `secret`, `session`, `auth` and the like,
  names ending in `-key` or `_key`). A checkpoint is stored in the Message Store for the
  payload retention and restored on replay, so a credential in it was kept and
  reused. The documentation of output-producing side effects now says what a
  crash between the call and the checkpoint write does (the step runs again
  with the same `Idempotency-Key`, so the receiver must answer it with the same
  output; pinned by a test), what a checkpoint stores, where, for how long, and
  that the adapter does not encrypt it.
  Upgrade: remove credential-like names from `header-names`; an application
  that listed one no longer starts. Obtain a fresh credential on each attempt.
  The rule goes by the name, so harmless headers such as `X-Partition-Key`,
  `X-Idempotency-Key`, `X-Author` or `X-Session-Count` are refused too: copy
  the value to an exchange property and list it in `property-names` instead.
- A step's stored endpoint (`bip_step_outcome.endpoint_uri`, `steps_json`) and
  the endpoint named in the adapter's warnings mask credentials by the .NET
  adapter's rule, so both adapters store the same value: besides what Camel's
  `URISupport.sanitizeUri` masked, the whole user info
  (`https://xxxxxx@host/…`) and the values of the query parameters `key`,
  `code`, `sig`, `pwd`, names that are credential-like by the DLQ header rule
  (such as `Signature`, `X-Amz-Credential` or a name ending in `-key`), and
  names containing `passphrase`, `passcode`, `privatekey`, `accesskey`,
  `accountkey` or `connectionstring`. An endpoint the patterns cannot mask
  within about a second is stored as `xxxxxx`, instead of the step waiting on
  the pattern (Camel's own sanitizer, which also runs when an application has
  added keywords, has no such bound). See [Stored Endpoints](docs/steps-and-idempotency.md#stored-endpoints).
  Upgrade: new attempts store the masked value; rows recorded before keep
  theirs. A query or tool that matched a stored endpoint's user name or one of
  these parameter values no longer finds it in new rows. Step keys and
  classification by node id are unchanged.
- The `ip-slow-backend` route configuration caps each redelivery delay at 20
  seconds: it waits 5, 10, 20, 20, 20 and 20 seconds, 95 seconds in all, before
  the configured failure mode applies. Before, the delays doubled up to Camel's
  default cap of 60 seconds and waited 195 seconds, which together with seven
  attempts could outlast the Kafka consumer's 300-second
  `max.poll.interval.ms`; Kafka then removed the consumer from its group and
  delivered the record again, so it could run, and be parked, more than once.
  The number of redeliveries and the first delay are unchanged. The interval
  covers all records of one poll: for a route on `ip-slow-backend`, set
  `maxPollRecords=1` on its Kafka input or raise `maxPollIntervalMs`. See
  [Automatic Retry](docs/retry-dlq-replay.md#automatic-retry).
- The application refuses to start when `basis.delivery-audit.routes` or
  `basis.input-audit.routes` (`BASIS_DELIVERY_AUDIT_ROUTES`,
  `BASIS_INPUT_AUDIT_ROUTES`) has a value. Adapter 0.3.5 and 0.3.6 offered
  delivery audit and non-Kafka input inspection through them; this version
  does not implement either, and before this change it ignored the settings,
  so an upgraded integration lost its audit rows without notice. The error names
  each setting and what to use instead; an empty value only logs a warning.
  Upgrade: remove `basis.delivery-audit.routes` (delivery audit is not
  available in this version yet, see
  [#93](https://github.com/basis-no/integration-platform-adapter-camel-quarkus/issues/93)).
  Replace `basis.input-audit.routes` with the HTTP audit-only preview for an
  HTTP input, or ingress normalization to Kafka for a file, timer or poller
  input. See
  [Settings Removed Since 0.3.x](docs/configuration.md#settings-removed-since-03x).

- A Kafka record whose outcome could not be made durable is read again with a
  growing wait. Before, while the outcome write, a step outcome or the DLQ
  publish kept failing, for example during a Message Store outage, the record
  was read again at once, several times a second, and every read ran the route
  again: a send the step store did not skip (with the default `noop` store, or
  for a record without `x-bip-message-id`) reached its receiver again, and a
  parked message got another DLQ record. Now the first read again is at once,
  then each further read of the same record waits 1 s, doubling, at most 30 s
  and at most half the consumer's `max.poll.interval.ms` less the time its poll
  has already taken; a committed outcome resets it. Without
  `break-on-first-error=true` there is no wait. The consumer's other partitions wait
  with it. The outcome is still not committed and the partition still waits, as
  before. No setting.
- A Kafka boundary's consumer resets to `earliest`, and a Kafka boundary route
  whose consumer uses any other `auto.offset.reset` refuses to start, naming
  the route and its endpoint. Before, the adapter left Camel's default `latest`
  in place: after a record whose outcome was not durable, Camel's reconnect
  resumes from the committed offset, and on a partition where the consumer
  group had none yet it resumed at the end, so the record was never read again
  and a later record's commit moved past it. The adapter now ships
  `camel.component.kafka.auto-offset-reset=earliest`.
  Upgrade: remove an `autoOffsetReset=latest` or `none` override from a Kafka
  boundary's endpoint, its `additionalProperties.auto.offset.reset` and
  `camel.component.kafka.auto-offset-reset`. A consumer group with committed
  offsets continues from them. A new consumer group, such as a new
  integration's or a changed `groupId`, now starts at the beginning of each
  partition's retained records instead of at the end; to start one at the end,
  set its offsets with the Kafka tools before its first start. The same holds
  for a group whose committed offsets expired on the broker (stopped for longer
  than the broker's offset retention), and for a Kafka boundary without a
  `groupId`, for which Camel generates a new group on every start: it now
  reprocesses every retained record on each start. Give every Kafka boundary a
  stable `groupId`. Kafka routes that are not boundaries are not checked.
- Only a managed Kafka input is parked in the DLQ, as in adapter 0.3.6. Before,
  `main` parked any exchange that reached the adapter's dead letter channel: a
  request that a Kafka route sent on an exchange of its own, for example with a
  `ProducerTemplate` to a `direct:` route, became a DLQ record of its own with
  a parking ERROR, and its failure was handled there, so the caller never saw
  it and the input completed and was committed. A failed input from a source
  that is not Kafka was parked into the Kafka DLQ too. Such an exchange now
  fails back to its caller with its own exception, without a parked record and
  without the parking ERROR, which 0.3.6 still logs for it.
  Upgrade: a route that sends requests on exchanges of its own must handle
  their failures, or let them fail the input; a timer or poller route sees its
  failure instead of a DLQ record.
- A replay request whose `redoSteps` names a step is refused with
  `basis.message-store.step-outcome-store=noop`, the default, with `409
  Conflict` and an error that says to resend without `redoSteps`, before the
  replay audit row is written or anything is published. Without recorded step
  outcomes every step runs on every replay, so the request promised a choice
  that did not exist. A replay without `redoSteps`, and redo with the `postgres`
  step store, are unchanged. The .NET adapter applies the same rule.
  The rule asks the step outcome store in use: `StepOutcomeStore` gets a
  default method `recordsDeliveredSteps()`, `true` unless overridden and
  `false` for the `noop` store.
  Upgrade: a caller that sent `redoSteps` to an application on the `noop` step
  store must resend without it; every step runs again either way. An
  application's own `StepOutcomeStore` that records nothing should override
  `recordsDeliveredSteps()`. The public `PostgresKafkaMessageReplayService`
  constructor built from explicit dependencies keeps accepting redo.
- The adapter refuses to start against a Message Store that lacks a table or
  column it writes, with the Postgres sink or the Postgres step store. Before,
  it started against a store provisioned for an earlier adapter version, for
  example one without `bip_message_log.payload_ref` or the
  `bip_step_outcome.checkpoint_*` columns, and then failed every outcome
  write: each Kafka record was read and processed again and again, calling
  its receivers each time. One catalog query at startup checks the tables and
  columns of the schema files the adapter ships; the error names what is
  missing and the `alter table … add column if not exists …` statements that
  add it. `bip_message_replay_audit` is checked only when replay is enabled,
  and `bip_step_outcome` only with the Postgres step store. The Postgres sink
  or step store without a JDBC DataSource also refuses startup, instead of
  failing only after the first message was processed.
  Upgrade: bring a store provisioned for 0.3.x to the shipped schema before
  starting this version; the startup error lists the statements.
- The replay documentation says which key and partition a replay record gets,
  what order a replay keeps, and how to resend several messages. A test pins
  the replay record's key, also for a message without a correlation id.
- Final releases can be signed and published from a protected `vX.Y.Z` tag in
  CI, in four separate jobs: `build` runs Maven and the tests with no secret and
  no identity token, `attest` runs no project code, and `sign-upload` and
  `publish` each wait for an approval in a protected environment, check out only
  the release tools at a trusted commit, sign with a CI signing subkey and
  publish exactly the uploaded deployment. Every action is pinned by commit SHA.
  The release-page workflow (`release-page.yml`, formerly
  `publish-central.yml`) only verifies the published artifacts before it writes
  the GitHub Release. Offline signing stays as the fallback. The path needs
  repository settings first: the two environments, a tag ruleset, the signer's
  public key and fingerprint, the trusted tooling commit and the environment
  secrets; see `docs/release-packaging.md`.
- Remove production signing and publisher credentials from candidate inspection.
  Inspection now retains unsigned evidence only, and its receipt records the
  producing workflow run. Existing artifacts remain unchanged.
- Sign releases offline: the new `sign-candidate.py` verifies a downloaded
  unsigned candidate against its receipt, signs exactly its four payloads through
  the release manager's gpg-agent, verifies each signature against the pinned
  fingerprint and assembles the validated Central bundle with a signing receipt.
  Upload and publication run from the release workstation with
  `central-recovery.py`; the primary release key never exists in GitHub, and
  the only signing material there is the protected tag path's dedicated CI
  subkey and environment-scoped Central token (above). Post-publication readback
  compares public bytes with the unsigned
  receipt and the signed-entries digest.
- Publish a reviewed `X.Y.Z-SNAPSHOT` to Central's snapshot repository for
  testing in another environment, through `publish-snapshot.yml`: a manual run
  on the head of `main` or `release/0.3` builds and tests it without
  credentials, records build provenance, and uploads the same unsigned bytes
  only after an approval in the protected environment `snapshot`, from the
  release tools at the trusted commit, then reads them back. A re-run never
  uploads again. It needs repository settings first; see
  `docs/release-packaging.md#snapshot-lane`.
- The Key-Value Store from adapter 0.3.6, unchanged: inject `KeyValueStore`
  for small JSON values per integration, such as polling cursors and markers,
  in the Message Store's `bip_key_value` table, with get, put,
  compare-and-set, put-if-absent, delete and list, an optional time to live
  and a bounded expiry sweep (`basis.message-store.key-value.sweep-interval-seconds`),
  plus `KeyValueIdempotentRepository` for Camel's idempotent consumer. The same
  limits and row-lifecycle rule apply: a version restarts at 1 after deletion
  or expiry cleanup, and the store offers no leases or fencing. Against a store
  without `bip_key_value` the application starts and only Key-Value Store
  calls fail. See [Key-Value Store](docs/key-value-store.md).
- An application's own `onException` handler, in a route, a route builder or a
  route configuration, sees and sends the message as the route left it, as a
  `doCatch` does, as in adapter 0.3.6. The adapter prepares a message for the
  dead letter queue, and logs it at ERROR, only when its dead letter channel
  sends the message there. Before, `main` still prepared it in the dead letter
  channel's `onPrepareFailure`, which Camel also runs before such a handler: the
  handler, and with `continued(true)` the rest of the route, got the consumed
  input instead of the body the route left, masked credential headers, the
  input's message id and `x-bip-error` / `x-bip-dlq-at`, and an ERROR said the
  message was being parked although it completed.
  Upgrade: an `onException` handler that used the consumed input as its body,
  or read `x-bip-error`, now gets the body the route left and neither header.
  Use `useOriginalMessage()` on the `onException` and `${exception.message}`.
  A Camel event notifier for `ExchangeFailureHandlingEvent` also gets the
  message as the route left it, also when the adapter parks it.
- Kafka activity counters, as in adapter 0.3.6, with admission counting on by
  default. Without `basis.traffic.signals`, an application with a Kafka
  boundary exports `integration_traffic_events_total{signal="record_admitted"}`,
  its support gauge and the process start time through the application's
  Micrometer registry; an application without a Kafka boundary, or without a
  registry, exports nothing. Publication counting (`record_published`) stays
  opt-in, with an explicit topic list and validated producer settings. An
  explicit `basis.traffic.signals` list selects exactly its signals, as in
  0.3.6, and `none` turns every signal off. See
  [Kafka activity metrics](docs/activity-metrics.md).
  Upgrade from 0.3.6: an application that did not set `basis.traffic.signals`
  now exports the admission counter; set `basis.traffic.signals=none` to keep
  0.3.6's default. An explicit empty value no longer turns counting off.
- The changelog lists the 0.3.2 to 0.3.6 releases with the same text and dates
  as the 0.3 line. Their documentation links point to the `release/0.3`
  branch, where those pages are kept.
- The release documentation lists the checks for a release session learned
  from earlier releases: one shell session, no pagers, a token check before the
  upload, how to continue after an upload refused before Central returned a
  deployment, Central's status view of a finished deployment, and the tagger
  identity of a signed tag.
- Routes start without Camel's warning that the adapter's intercept strategy
  "does not return an AsyncProcessor instance". Camel logged it once for each
  processor that the adapter does not track and that is not asynchronous, such
  as `validate`, and then bridged that processor to its asynchronous routing
  engine itself. The adapter now hands back the same bridge, or the processor
  unchanged when it is already asynchronous, so routes behave and fail as
  before.
- A replay that restores an output checkpoint from object storage reads the
  whole object and checks its size and SHA-256 before it sets any of it as the
  body, and restores the body with the type it was stored as, as an inline
  checkpoint does. Before, the route got the object's stream, which was checked
  only when the route read it to the end, so a route could act on a changed or
  truncated object first, and a text or JSON body came back as a stream. A
  changed, truncated, longer or missing object refuses the restore as missing
  or corrupt, before the route sees any of it.
  Upgrade: on replay, a route after an output-producing step whose output was
  stored in object storage gets a `String`, a JSON value or `byte[]` instead of
  an `InputStream`, and the whole object is held in memory during the restore.
  An output larger than 2 GiB less a few bytes, which a restore cannot check in
  memory, can no longer be checkpointed; its capture fails as one above
  `basis.message-store.payload.object-max-bytes` does. An input whose payload
  is in object storage is checked in full before its route reads it too (see
  the entry for #60).
- A replay sends a message again only to the integration that recorded it,
  through the Kafka input route that recorded it. Before, `main` republished
  any message in the store to the replay topic of the integration named in its
  row, so one integration's admin endpoint could resend another integration's
  message, and a message recorded by a route that had since been removed or
  changed was sent to whatever now consumed the topic. The replay service now
  refuses, before it writes the replay audit row or publishes anything, a
  message of another integration, a message whose last attempt was recorded by
  a route that is not a Kafka consumer of this integration's replay topic, and
  a message whose last attempt is missing or holds another payload. The 0.3
  line already refused these. The public `PostgresKafkaMessageReplayService`
  constructors take the Camel context and the integration name.
  Upgrade: a message recorded by a route that was removed, renamed or moved to
  another topic can no longer be replayed through the adapter.
- No send to an HTTP receiver forwards a consumed Kafka record's credential
  headers or the Kafka consumer's `kafka.*` and `CamelKafka*` headers
  ([GHSA-9xmf-gp9j-qw7w](https://github.com/basis-no/integration-platform-adapter-camel-quarkus/security/advisories/GHSA-9xmf-gp9j-qw7w)).
  On camel-kafka 4.0.0 to 4.14.7, 4.15.0 to 4.18.2, and 4.19.0 to 4.20.0
  (Camel's CVE-2026-49098), the consumer sets `kafka.HEADERS` to the record's
  whole header set. The HTTP producer sent it as a header whose value lists
  the bytes of every record header, credentials included. It also sent the
  record key, topic, partition, offset, timestamp and last-record flags.
  Adapter 0.3.6 withheld the record's credential headers only on a tracked
  `to` or `toD` whose endpoint URI starts with `http:` or `https:`, which
  includes a static `to` through `netty-http`, so its release note's claim was
  incomplete. `enrich`, `wireTap`, `recipientList`, `routingSlip` and
  `ProducerTemplate` sends still forwarded them, `vertx-http` sent them as
  text, and a `toD` through `netty-http` sent them as lists of numbers.
  Later Camel versions name the consumer's headers `CamelKafka*`, which Camel's
  own HTTP header filters drop, but an application's filter can let them
  through; the adapter leaves out both names.
  The adapter now adds both to the header filter of every `http`, `https`,
  `netty-http` and `vertx-http` endpoint the context registers, together with
  the endpoint's own filter, so the producer leaves them out of the request
  whichever EIP sends: `to`, `toD`, `enrich`, `wireTap`, `recipientList`,
  `routingSlip`, `multicast` and a `ProducerTemplate`. The exchange keeps
  the headers, so the route, a `toD` URI, a `rest:` placeholder, a later
  routing slip step, a route behind an internal endpoint such as `direct:`,
  and the record the adapter parks in the DLQ still see them. A credential
  header is left out only while it still holds the record's bytes; one the
  route sets itself, as text, is sent as before. Each credential header left
  out logs a warning once per step or route and header name, without the
  value. An HTTP endpoint whose header filter the adapter cannot extend fails
  when it is created, so its route does not start. Not covered: an endpoint
  that Camel creates for a single send without registering it, such as one
  from a `toD` with `cacheSize=-1`; and an endpoint whose header filter is
  replaced after the endpoint was registered. Remove `kafka.HEADERS`,
  `CamelKafkaHeaders` and the record's credential headers before such a send.
  A `rest:` send is covered too; see the entry below.
  Upgrade: a receiver that got a caller's credential forwarded from the
  record, for example through `vertx-http` or an `enrich`, no longer gets it
  and may answer 401. To forward a credential deliberately, set the header in
  the route as text, for example
  `setHeader("Authorization", header("Authorization").convertToString())`. A
  receiver that read `kafka.*` request headers must get the values from
  headers the route sets itself.
- Build and test against Quarkus 3.40.1.2, the Quarkus 3.40 LTS line (Camel
  4.22.1, Camel Quarkus 3.40.0), instead of Quarkus 3.32.2 (Camel 4.18.0)
  ([#184](https://github.com/basis-no/integration-platform-adapter-camel-quarkus/issues/184)).
  Quarkus maintains 3.40 until September 2027, 3.33 until March 2027. Camel
  4.18.3 and later include Camel's fix for
  [CVE-2026-49098](https://camel.apache.org/security/CVE-2026-49098.html):
  camel-kafka's exchange headers are named `CamelKafka*` instead of `kafka.*`,
  so Camel's HTTP header filters drop them; Camel 4.22.1 uses the same names
  as 4.18.4. The adapter reads Kafka record headers under both names and
  compiles in no other camel-kafka header name. Other updates that come with
  the platform include kafka-clients 4.2.1, Jackson 2.21.8, Micrometer 1.17.1,
  Netty 4.1.139, Vert.x 4.5.35 and the AWS SDK 2.54.13. Generated node ids
  (`to1`, `choice1`, …) are the same on Camel 4.18.4 and 4.22.1, so a step key
  recorded under a generated id still matches after the move.
  Upgrade: move the application to the same Quarkus platform version as the
  adapter. An integration that reads a Kafka header by its old literal name,
  such as `kafka.KEY` or `kafka.TOPIC` in a YAML route, must use the new name,
  such as `CamelKafkaKey` or `CamelKafkaTopic`. A Java route that uses
  `KafkaConstants` gets the new names when it is compiled. Check the
  application against Camel's upgrade guides for 4.19 to 4.22; see
  [Upgrading to 0.4](docs/upgrading-to-0.4.md#before-you-upgrade) for the
  changes most likely to matter.
- Build and test against Quarkus 3.40.2 (Camel 4.22.2, Camel Quarkus 3.40.1)
  instead of 3.40.1.2
  ([#230](https://github.com/basis-no/integration-platform-adapter-camel-quarkus/issues/230)).
  Other updates that come with the platform include kafka-clients 4.2.2,
  Netty 4.1.140, Vert.x 4.5.36, the AWS SDK 2.55.6 and Quarkus Amazon Services
  3.23.0; Jackson, Micrometer and Apache HttpClient are unchanged.
  Upgrade: move the application to Quarkus platform 3.40.2.
- A stored step endpoint is masked with Camel 4.18's sensitive option names on
  every Camel version
  ([#184](https://github.com/basis-no/integration-platform-adapter-camel-quarkus/issues/184)).
  Camel 4.22 no longer lists `login` and `passcode` and adds names such as
  `knownHosts` and `subscriptionId`; built on Camel's current list, the adapter
  would have stored `?login=` values unmasked and no longer the value the .NET
  adapter stores for the same URI. Keywords an application adds with
  `URISupport.addSanitizeKeywords` are applied on their own, in every
  parameter, within the masking time bound; Camel's own sanitizer ran over
  the stored value before. See
  [Stored Endpoints](docs/steps-and-idempotency.md#stored-endpoints).
- A tracked send in a route that another send calls, such as a `direct:`
  sub-route, is recorded once per try. Before, the calling send recorded the
  sub-route's step again when it completed. A successful call was listed twice
  as `DELIVERED`. When the sub-route's dead-letter channel parked the message
  after the send failed, the step was recorded `DELIVERED` with no error, so a
  resend or replay skipped it and the receiver never got the message. When the
  input route's error handler retried the call instead, each failed try was
  listed twice as `FAILED`. A calling send now records only its own step, and
  a `direct:` send records none. Adapter 0.3.5 and 0.3.6 have the same fault,
  and no 0.3.x release fixes it; see
  [Steps and idempotency](docs/steps-and-idempotency.md#sends-in-a-sub-route)
  for the workaround.
  Upgrade: a message that 0.3.x parked in this shape keeps its `DELIVERED`
  step; resend it with the step in `redoSteps`.
- A Kafka input is committed only after it completed or the DLQ endpoint
  accepted its record. Before, a failed DLQ publish was recorded as `DLQ` and
  the offset committed, so the message was acknowledged without being parked;
  the same happened when an application's `onException` left a failure
  unhandled, so the adapter did not park it. The DLQ publish now runs in the
  adapter's `bip-confirmed-dead-letter` route, and the message counts as parked
  only after it. Otherwise the adapter records `FAILED`, does not commit the
  offset and leaves the exchange failed. The new default
  `camel.component.kafka.break-on-first-error=true` makes the consumer read
  such a record again before the partition's later records, whose commit
  would otherwise move past it; this also covers a record whose outcome could
  not be journaled. Camel skips parking for an exchange that its route stopped
  before it failed; such a message is recorded `FAILED` and not committed. The partition waits until the DLQ accepts the record, and
  each attempt logs at ERROR. A failed offset commit after a recorded outcome
  is reported as such. Same rule as adapter 0.3.6.
  `basis.message-store.dlq-uri` must now name a fixed, non-transactional
  `kafka:` endpoint whose producer waits for the broker, or the application's
  own `direct:` route, which counts as parked when it completes without an
  error. An expression such as `${header.name}`, Kafka with `acks=0` or a
  transactional producer, `direct:` with `failIfNoConsumers=false` and any
  other endpoint fail startup. A Kafka DLQ now receives one record per message
  also when the parked body is a collection; before, a collection was sent as
  one record per element, and an empty one as none. The adapter now depends on
  `camel-quarkus-direct`.
  Upgrade: keep `break-on-first-error=true`. A test that adds
  `PlatformRouteConfiguration` to a hand-built `CamelContext` must also add
  `PlatformDeadLetterRoute`; Quarkus applications get both.
- A send whose step outcome cannot be checked or recorded, for example during a
  Message Store outage, fails its exchange. The input is then neither parked
  nor committed and is recorded `FAILED`, so it is consumed again. This also
  holds when the route catches the failure and when it happens in a split part,
  loop iteration or branch. Before, a failure to record the outcome replaced
  the receiver's exception, `processAsync` completed without the failure on the
  exchange, and the input could be parked or committed although its step was
  not recorded. A failed send now keeps its own exception unchanged, and the
  synchronous and `processAsync` entry points complete like the asynchronous
  one, with any failure on the exchange. Camel's retries still run before the
  input fails, so a receiver can get the same send again; receivers deduplicate
  on the stable `Idempotency-Key`. **During a Message Store outage the
  partition waits** at that input, as it does when parking fails; alert on
  inputs that stay `FAILED`. Same rule as adapter 0.3.6.
- Known limitation: a step outcome that is not recorded holds back only the
  input whose attempt made the send, with its split parts, loop iterations and
  branches. A separate request the input sends, for example with a
  `ProducerTemplate`, fails on its own and is not parked, also when its own
  route caught the failure. An input that passes that failure on treats it like
  any other: it is retried, then parked and committed. A replay of the parked
  input repeats the request's send; receivers deduplicate on the
  `Idempotency-Key`, which stays the same only when the request carries its own
  `x-bip-message-id`. Work that ends after the input completed, such as a
  `wireTap`, and a request whose failed reply the route ignores cannot hold the
  input back either.
- Known limitation: a failing split part or multicast or recipient list branch
  is parked from within the part, with the whole input, before or while the
  input's other parts run. If a later part's step outcome is then not recorded,
  for example during a Message Store outage, the input is recorded `FAILED`, not
  committed and read again although a parked copy exists, and each attempt
  during the outage can park it again. Nothing is lost: a replay of a parked
  copy skips the delivered parts through the ledger. Parking once per input,
  after its parts, is planned for 0.4 together with per-part step keys.
- The DLQ record carries the consumed input, also when the route changed it.
  Before, a route that changed a byte-array input in place also changed the
  inline payload stored for replay and the parked record. With
  `metadata-only`, replay disabled, or a payload above the inline threshold
  outside `tiered` mode, a route that transformed the body and then failed
  parked the transformed body. The adapter now keeps one copy of a byte-array
  input at route start: the inline replay copy, whose SHA-256 is computed on
  that copy, or a copy for parking when replay storage does not keep the
  payload, only for a Kafka input. A small streamed input in `tiered` mode gives
  the route its own array. An object payload is still parked as its claim
  check. A String input is not copied, a body of another type is still parked as
  the route left it, and a missing body is parked as an empty payload. A
  byte-array input holds one extra copy of its size until its exchange
  completes, unless it is stored as an object. Same rule as adapter 0.3.6.
- The split ERROR line and the documented safe forms no longer recommend
  sending each part through a new exchange. Such a send is tracked only when
  the new exchange goes to a route that contains the tracked send, under the
  new exchange's `x-bip-message-id` (a new random id when it has none), and it
  is never journaled; see
  [Steps and idempotency](docs/steps-and-idempotency.md#splitting-before-a-side-effect-send).
  Same as adapter 0.3.6.
- Parity with adapter 0.3.6: a `to` or `toD` send to a non-internal endpoint
  without an explicit id fails startup (emergency flag `basis.message-store.step-ids.emergency-allow-generated`),
  and keeping the generated id as the explicit id, such as `id: to1`, keeps the
  step key;
  Kafka poll failures reconnect; a UTF-8 Kafka correlation id stays text under
  both camel-kafka header names; credentials are masked in journaled step
  endpoints and in DLQ header values; a late older attempt cannot replace the
  newer summary; a route that drops headers is still recorded under the input's
  identity and attempt; a parked failure keeps the input's message id; skipped
  steps are logged at INFO and the logging sink counts step outcomes.
- Every `x-bip-*` header of a Kafka record, such as `x-bip-message-id`, is kept
  as UTF-8 text before the route runs, not only the correlation id. HTTP
  receivers get the ids as text instead of byte-array text such as
  `[55, 101, …]`. Same rule as adapter 0.3.6.
- An application with more than one `@Default` JDBC DataSource, for example a
  second DataSource from a `@Named` producer, no longer starts with the Postgres
  Message Store or step store, and the error names the ambiguity. Before, it
  started, reported ready and failed every message. Same rule as adapter 0.3.6.
- A tracked send through Camel's `http` component no longer forwards
  credential-like headers, such as `Authorization` or API keys, that still hold
  a consumed Kafka record's bytes; it logs a warning once per step and header
  name, without the value. A `toD` that chooses its component only when it
  sends, such as `${header.receiverUrl}` or `language:header:receiverUrl`, is
  treated as an HTTP send. Same rule as adapter 0.3.6. In 0.3.6 this did not
  cover Camel's `kafka.HEADERS`, which lists the same bytes, other EIPs or
  other HTTP components; see the first entry above.
- When it creates a route, the adapter logs a warning for each HTTP timeout
  option that Camel 4's `http` component accepts without applying it, and names
  the replacement. The call otherwise waits for the component's timeout, three
  minutes unless configured. Checked on Camel 4.18.0 and 4.18.4:
  `socketTimeout`, a Camel 3 option, is sent to the receiver as a query
  parameter; `httpConnection.*` applies only `soTimeout` and drops other
  timeouts; and on a `toD`, an `enrich` or a `wireTap` whose URI contains
  `${…}`, Camel's optimised send also sends `responseTimeout`, `connectTimeout`,
  `connectionRequestTimeout` and `soTimeout` to the receiver. Use the
  `httpClient.` forms or `httpConnection.soTimeout` there. The warning appears
  once per route, step and option and names no URI or value. A URI in a
  `recipientList` or `routingSlip`, or one whose scheme is only known at send
  time, is not checked. Same rule as adapter 0.3.6.
- A Kafka send that published a header with a credential-like name, by the DLQ
  masking rule, logs a warning once per route and header name. The warning names
  the header, never its value, and says how to remove it. The record is
  published as before. The check runs after a successful `to` or `toD`, against
  the endpoint the send used, follows its header filter strategy and counts only
  text, byte array, `Long`, `Integer`, `Double` and `Boolean` values. An endpoint
  whose header filter strategy or header serializer is an application class, or
  whose filter holds an application collection, is not checked, nor is a send
  through a `toD` with `cacheSize=-1` to an endpoint that is not yet registered,
  which Camel creates for that send only. At most 100 header names are reported
  per route. Same rule as adapter 0.3.6.
- A replay's `x-bip-redo-steps` stays inside the integration. When an exchange
  enters a route, the adapter reads the list, keeps it for the attempt's step
  tracking and removes the header, so no send from the route carries it: `to`,
  `toD`, `enrich`, `wireTap`, `recipientList` and `routingSlip`, nor a DLQ
  record. A route can no longer read the header; a handler that restores the
  original message gets it back until the next `to` or `toD` or DLQ parking.
  Before, a receiver got the list, and a downstream integration that consumed a
  published record with the same message id sent its own steps with the same
  ids again. `x-bip-replay` and `x-bip-attempt` are still forwarded. The warning
  for a malformed list no longer logs its value. Same rule as adapter 0.3.6.
- Document the HTTP client's own 503/429 retry inside one Camel attempt, the
  Camel 4 HTTP timeout options (`socketTimeout` is not one), and what a replay
  does after a timed-out call whose effect happened. The client retries once,
  POST included, after waiting for the receiver's `Retry-After` with no upper
  limit, or one second without it; the wait counts against
  `max.poll.interval.ms`. Setting
  `camel.component.http.automatic-retries-disabled=true` is recommended for
  receivers that send a long `Retry-After` and for routes on `ip-slow-backend`.
- A send skipped because another split part, loop iteration or multicast or
  recipient list branch of the same attempt already sent its step key is
  logged at ERROR, once per skipped send, with the step, the input route, the
  kind of part and the safe forms, and no message content or header values.
  Only the log changes. The line is written only when that is certain; every
  other skip, including a skip of an earlier attempt's delivery, stays at INFO.
  See
  [Steps and idempotency](docs/steps-and-idempotency.md#splitting-before-a-side-effect-send).
  Same rule as adapter 0.3.6.
- A replay resets an inline payload's expiry, capped at first receipt plus twice
  the retention, instead of keeping the first expiry. First receipt is the
  earliest outcome this integration recorded for the message. Object payloads
  keep their first expiry together with their object. Same rule as adapter 0.3.6,
  with the same limit: recording the same attempt again replaces its outcome
  time, so if it was the earliest, a later replay's cap starts from the next
  earliest outcome.
- Separate mutable `X.Y.Z-SNAPSHOT` remote-acceptance builds from immutable
  final `vX.Y.Z` Maven Central releases.
- Avoid a null-method classification failure for ordinary Camel HTTP producers,
  and log exhausted processing failures with their stack traces before DLQ parking.
- Honor the deprecated payload inline-limit alias when the replacement property
  is not configured, including for replay step checkpoints.
- Split the adapter guide into task-focused documentation for setup, lifecycle,
  idempotency, replay, ingress, payload storage, testing, configuration, and
  troubleshooting.
- Add automated configuration coverage, Markdown link validation, and strict
  warning-free public Javadocs.
- Describe the adapter in its own terms throughout the documentation, Javadoc,
  and the startup messages about the store schema version, a missing replica
  count and an ingress route without its route configuration. The
  `MESSAGE-STORE CONTRACT VERSION UNVERIFIED` prefix, behavior, identifiers and
  configuration are unchanged.

## 0.3.6 — 2026-11-04

Maintenance release on the 0.3 line. The Kafka recovery baseline remains Message
Store schema version 1. No Message Store schema migration is required. The
optional Key-Value Store uses the `bip_key_value` table, provisioned by the
database operator, only when an application uses it. Tested with Quarkus 3.32.2 (Camel 4.18.0) and
Quarkus 3.33.4 (Camel 4.18.4). This is the last 0.3 release; later changes come
with 0.4.

> Note, added after the release: the 0.3 line continues as a maintained series,
> and later 0.3.x patch releases may follow, also after 0.4.0.

### Fixed

- A Kafka poll failure reconnects and polls the same position again
  (`camel.component.kafka.poll-on-error=RECONNECT`). Before, a missing read
  permission recorded a `FAILED` row without a record and stopped the consumer
  for good while the process stayed up, and another poll failure could move past
  the offset. An authentication failure still stops the consumer.
- The `x-bip-*` headers of a Kafka record, such as `x-bip-message-id` and
  `x-bip-correlation-id`, are kept as UTF-8 text before the route runs,
  independent of the payload charset. HTTP receivers get the same ids as the
  journal instead of byte-array text such as `[55, 101, …]`. A Kafka publish
  sends the same bytes as before. A receiver that stored the byte-array form
  as a key sees a different value from the upgrade on.
- Kafka record headers are read under both Camel names: `kafka.TOPIC`,
  `kafka.PARTITION`, `kafka.OFFSET` and `kafka.RECORD_META` (Camel 4.18.0), and
  `CamelKafkaTopic`, `CamelKafkaPartition`, `CamelKafkaOffset` and
  `CamelKafkaRecordMeta` (later 4.18.x releases). On the later releases, the
  correlation fix above and the activity counters were otherwise inactive.
  Offset commit and DLQ parking were not affected.
- Credentials in a step's endpoint URI are masked in the Message Store and in
  warnings, the way Camel masks them in its logs. Step identities are unchanged.
  Rows recorded before the upgrade are not rewritten.
- Credential-like header values in DLQ records are masked as `xxxxxx`:
  `Authorization`, cookies, authentication challenges, and names containing
  secret, token, password, credential, session, signature or auth, or ending in
  `-key` or `_key`. Before, request credentials set by a route and response
  headers from a successful receiver call reached the shared DLQ in clear text.
  Header names, `x-bip-*` and `Idempotency-Key` are unchanged.
- A tracked send through Camel's `http` component no longer forwards
  credential-like headers that still hold a consumed Kafka record's bytes, by
  the same name rule. An HTTP intake that keeps the caller's headers publishes
  the caller's `Authorization` with the message. The next route then sent it
  to its own receiver as byte-array text (`[66, 101, …]`), which decodes to the
  credential. The adapter logs a warning once per step and header name,
  without the value. The route keeps the header after the send. A credential
  header the route sets itself is text and is sent as before. This does not
  cover Camel's `kafka.HEADERS`, which lists the same bytes; see the known
  limitation on Kafka consumer headers below. A `toD` that
  chooses its component only when it sends, such as `${header.receiverUrl}` or
  `language:header:receiverUrl`, is treated as an HTTP send. Other HTTP components, such as
  `vertx-http`, are unchanged.
- A Kafka send that published a header with a credential-like name, by the same
  rule, logs a warning once per route and header name. The warning names the
  header, never its value, and says how to remove it. The record is published as
  before. Camel's Kafka producer publishes every header that its header filter
  strategy lets through, so an HTTP intake that keeps the caller's headers
  publishes the caller's `Authorization` with the message. The check runs after
  a successful `to` or `toD`, against the endpoint the send used, follows its
  header filter strategy and counts only text, byte array, `Long`, `Integer`,
  `Double` and `Boolean` values.
- A replay's `x-bip-redo-steps` stays inside the integration. When an exchange
  enters a route, the adapter reads the list, keeps it for the attempt's step
  tracking and removes the header, so no send from the route carries it: `to`,
  `toD`, `enrich`, `wireTap`, `recipientList` and `routingSlip`, nor a DLQ
  record. A route can no longer read the header. Before, a receiver got the
  list, and a downstream integration that consumed a published record with the
  same message id sent its own steps with the same ids again. `x-bip-replay` and
  `x-bip-attempt` are still forwarded. The warning for a malformed list no
  longer logs its value.
- When it creates a route, the adapter logs a warning for each HTTP timeout
  option that Camel 4's `http` component accepts without applying it, and names
  the replacement. The call otherwise waits for the component's timeout, three
  minutes unless configured. Checked on Camel 4.18.0 and 4.18.4:
  `socketTimeout`, a Camel 3 option, is sent to the receiver as a query
  parameter; `httpConnection.*` applies only `soTimeout` and drops other
  timeouts; and on a `toD`, an `enrich` or a `wireTap` whose URI contains
  `${…}`, Camel's optimised send also sends `responseTimeout`, `connectTimeout`,
  `connectionRequestTimeout` and `soTimeout` to the receiver. Use the
  `httpClient.` forms or `httpConnection.soTimeout` there. The warning appears
  once per route, step and option and names no URI or value. Forms that fail on
  their own, such as `httpClient.socketTimeout` or
  `camel.component.http.socket-timeout`, are not reported.
- An outcome from an older attempt that arrives late cannot replace a newer
  attempt's message summary. This includes the original Kafka record consumed
  again as attempt 1 after a replay recovered it, which used to reset the
  latest attempt to 1.
- A replay can no longer keep an inline payload indefinitely. Each attempt still
  stores a new expiry of capture time plus retention, so a replay resets
  retention, but never beyond first receipt plus twice the retention. First
  receipt is the earliest outcome this integration recorded for the message.
  Once the expiry has passed, replay is refused as for any expired payload.
  Every history row keeps its own expiry, including a late older attempt, and
  metadata-only attempts have none. The optional message recovery SQL, when
  installed, applies the same cap in the database, so a replay is capped at first
  receipt plus twice the retention with or without it. The database takes the
  retention from the first captured attempt; if the retention setting changed
  since then, the lower cap applies. The database-side recovery protections
  need separate provisioning; do not assume an adapter upgrade deploys them.
- A route that replaces the message without the `x-bip-*` headers, such as a
  split with a grouped aggregation strategy or `removeHeaders("*")`, no longer
  records the outcome under a new random message id. The message id,
  correlation, attempt and envelope fall back to the consumed input's values; a
  value the route sets itself still wins.
- A failure sent to the dead letter queue is parked and recorded under the
  consumed input's message id. Before, a route that set another id for a send to
  another integration, and failed before restoring it, parked and recorded the
  failure under that downstream id.
- Logs no longer suggest a delivery that did not happen. A step skipped because
  an earlier attempt delivered it is logged at INFO. The logging sink counts
  delivered, skipped and failed steps separately. Routes can read
  `basis.messageStore.stepAlreadyDelivered` in the step after a send.
- A failure that is sent to the dead letter queue is logged at ERROR with its
  stack trace first.
- An application's own `onException` handler, in a route, a route builder or a
  route configuration, sees and sends the message as the route left it, as a
  `doCatch` does. The adapter prepares a message for the dead letter queue, and
  logs it at ERROR, only when its dead letter channel sends the message there.
  Before, Camel ran that preparation also before such a handler: the handler,
  and with `continued(true)` the rest of the route, got the consumed input
  stored for replay instead of the body the route left, plus `x-bip-error` and
  `x-bip-dlq-at`.
- A send whose step outcome cannot be checked or recorded, for example during a
  Message Store outage, fails its exchange. The input is then neither parked
  nor committed, and is recorded as `FAILED`, so it is consumed again. This
  also holds when the route catches the failure and when it happens in a split
  part, loop iteration or branch. Before, when the outcome write failed after a
  send that completed asynchronously, such as a Kafka publish, the exchange
  never completed. A send that completed synchronously hung the same way in a
  route with no error handler or inside `doTry`, and in a split part it could
  let the input complete and commit. Camel's retries still run before the
  input fails, so a receiver can get the same send again; receivers deduplicate
  on the stable `Idempotency-Key`. A failed send keeps its own exception
  unchanged. A separate request, such as one sent with a `ProducerTemplate`,
  fails when one of its step outcomes is not recorded, also when its own route
  caught the failure; it does not hold back the input that sent it (see Known
  limitations). During a Message Store outage the partition therefore waits at
  that input, as it already does when parking fails.
- A journal failure for a delivery audit or an input inspection that had
  already failed no longer attaches itself to the receiver's or source's
  exception. That exception may be one instance shared by many requests, which
  then grew with every such failure. The exception is unchanged and Camel logs
  the journal failure.
- The DLQ record carries the consumed input, also when the route changed it.
  Before, a route that changed a byte-array input in place changed both the
  parked record and the payload stored for replay. When the payload was not
  stored for replay, in `metadata-only` mode, with replay disabled or above
  `basis.message-store.payload.max-bytes`, a route that transformed the body
  and then failed parked the transformed body. The adapter now keeps one copy of
  the input at route start: the replay copy when the payload is stored, and
  otherwise a copy for parking, only for a Kafka input. A String input is not
  copied. A body of another type, such as a stream, is still parked as the
  route left it. A missing body is parked as an empty payload, as with inline
  storage.
- An application with more than one `@Default` JDBC DataSource no longer starts
  with the Postgres Message Store or step store. A second DataSource from a
  `@Named` producer is also `@Default`. Before, the application started and
  reported ready, and every message then failed with "requires a JDBC
  DataSource". The error now says that the lookup is ambiguous. Give the
  additional DataSource a qualifier, such as `@Identifier("<name>")`.

### Splitting before a tracked send in 0.3.x

In 0.3.x a step key is `<x-bip-message-id>:<step-id>`. Split parts, loop
iterations and multicast and recipient list branches keep the input's message
id, so parts that reach the same tracked send share one key. With the Postgres
step store, only the first part is sent. The later ones are skipped as already
delivered and their data does not reach the receiver, while the input completes:
a Kafka offset is committed, or a polling route goes on to mark its batch
processed. Version 0.3.5 and earlier log nothing for these skips.

From 0.3.6, in the attempt that sends the first part, each such skip is logged
at ERROR, once per skipped send:

```text
Step <step-id> was skipped in a <split part|loop iteration|multicast branch|recipient list branch>
of input route <route-id>, so this part was not delivered: another part of the same attempt
already sent this step key. In 0.3.x split parts, loop iterations and multicast and
recipient list branches keep the input's x-bip-message-id, so they share one step key. Give
each part its own x-bip-message-id before the send, or publish each part with its own id. See
docs/split-step-identity.md
```

- The message is one line and contains no message content or header values.
- Only the log changes. The skip itself, the input's outcome, retries, DLQ
  parking, offset commits and the recorded step outcomes are as in 0.3.5.
- The line is written only when a part at another position sent the key in
  this attempt and this part did not. Every other skip stays at INFO. That
  includes every part of a redelivered or replayed input whose earlier attempt
  sent the key, and a part that meets its own delivered send again when Camel
  repeats a sub-route or a whole split.
- The `noop` step store never skips, so every part is sent and nothing is
  logged.
- Not detected, and still logged at INFO only: see the advisory below for the
  exact list, such as a split that runs again in the same attempt and a send
  after an inner loop in an outer loop.

The safe forms, which send every part:

1. Give each part its own `x-bip-message-id` before the send, derived from its
   record so that a replay keeps the same key.
2. Publish each part with its own id, for example as a Kafka record to the
   integration's own input, and send it from there.

A part sent through a new exchange, for example with a `ProducerTemplate`, is
not a safe form on its own. Sent straight to the receiver's endpoint, the send
is not tracked: it has no step key, the receiver gets no `Idempotency-Key`, and
a replay sends it again. Sent to a route that contains the tracked send, such as a
`direct:` route, it is tracked under the new exchange's `x-bip-message-id`.
Without its own id, each send then gets a new random id, so a replay sends it
again too. The input's journal row does not list the part's send. The part is
journaled only when it goes to a route selected for delivery audit or input
inspection, as its own row that cannot be replayed. Delivery audit refuses a
request with its own `x-bip-message-id`, so a replay sends such a part again;
input inspection keeps the part's own id.

After a route changes to per-part ids, its keys change: replaying a message
recorded before the change sends its first part once more. 0.4 gives each part
and iteration its own step key. See the
[split step identity advisory](https://github.com/basis-no/integration-platform-adapter-camel-quarkus/blob/release/0.3/docs/split-step-identity.md).

### New and opt-in

- Key-Value Store: an integration-scoped API for small JSON cursors and markers,
  with versions, compare-and-set, optional expiry, bounded cleanup and a Camel
  idempotent repository. It is optional, uses the `bip_key_value` table
  provisioned by the database operator, and never creates or migrates tables.
  See [Key-Value Store](https://github.com/basis-no/integration-platform-adapter-camel-quarkus/blob/release/0.3/docs/key-value-store.md).
- Activity counters for admitted Kafka records and broker-acknowledged
  publications, through the application's Micrometer registry. Off by default;
  incomplete coverage is reported as unknown, not as zero. See
  [activity metrics](https://github.com/basis-no/integration-platform-adapter-camel-quarkus/blob/release/0.3/docs/activity-metrics.md).

### Known limitations

- Found after release
  ([GHSA-9xmf-gp9j-qw7w](https://github.com/basis-no/integration-platform-adapter-camel-quarkus/security/advisories/GHSA-9xmf-gp9j-qw7w)):
  an HTTP send from a Kafka route forwards the Kafka consumer's `kafka.*`
  headers on camel-kafka 4.0.0 to 4.14.7, 4.15.0 to 4.18.2, and 4.19.0 to
  4.20.0 (Camel's CVE-2026-49098). Quarkus 3.32.2, which this release is built
  against, brings Camel 4.18.0. `kafka.HEADERS` holds the record's whole header
  set, and Camel's `http`, `vertx-http` and `netty-http` producers send it as a
  header whose value lists the bytes of every record header, credentials
  included, so the credential withholding above does not stop it. The record
  key, topic, partition, offset and timestamp go out too. Remove
  `kafka.HEADERS` before the send with `.removeHeader("kafka.HEADERS")`, or
  upgrade to a Quarkus platform that brings camel-kafka 4.14.8, 4.18.3 or
  4.21.0 or later, such as Quarkus 3.33.4 (Camel 4.18.4). Those versions name
  the header `CamelKafkaHeaders`, which Camel's own HTTP header filters drop;
  an endpoint with its own `headerFilterStrategy` that lets `Camel*` headers
  through still sends it, so remove `CamelKafkaHeaders` there too. Do not remove all
  `kafka.*` headers: that also removes `kafka.KEY`, which Camel's Kafka
  producer uses as the key of the record the adapter parks in the DLQ. The
  withholding above covers only a tracked `to` or `toD` whose endpoint URI
  starts with `http:` or `https:`, which includes a static `to` through
  `netty-http`. Remove the record's credential headers too before every other
  send to an HTTP receiver: a send through `vertx-http`, which sends them as
  text, a `toD` through `netty-http`, which sends them as lists of numbers,
  and an `enrich`, `wireTap`, `recipientList`, `routingSlip` or
  `ProducerTemplate` send. Adapter 0.3.5 and earlier also send them through
  every tracked send to Camel's `http` component, as byte-array text; remove
  them there too.
  There is no 0.3.x fix. Adapter 0.4.0, not yet released, will withhold the
  `kafka.*` headers and the record's credential headers on sends to `http`,
  `https`, `netty-http` and `vertx-http` endpoints, with documented limits.
- Found after release
  ([#48](https://github.com/basis-no/integration-platform-adapter-camel-quarkus/issues/48)):
  a tracked send in a `direct:` sub-route is recorded twice, because the
  calling send records the sub-route's step again when it completes. When the
  sub-route's dead letter channel parks the message after the send failed, the
  step is recorded `DELIVERED` with no error, so a resend or replay skips it
  and the receiver never gets the message. Resend it with the step in
  `redoSteps`, or check at the receiver; see the sub-route limitation in the
  README. The 0.4.0 development line, not yet released, fixes this; there is
  no 0.3.x release for it.
- A step outcome that is not recorded holds back only the input whose attempt
  made the send, with its split parts, loop iterations and branches. A separate
  request the input sends, for example with a `ProducerTemplate`, fails on its
  own, but an input that passes that failure on treats it like any other: it is
  retried, then parked and committed, as in earlier releases. A replay of the
  parked input repeats the request's send; receivers deduplicate on the
  `Idempotency-Key`, which stays the same only when the request carries its own
  `x-bip-message-id`. Work that ends after the input completed, such as a
  `wireTap`, and a request whose failed reply the route ignores cannot hold the
  input back either.
- Parking counts as confirmed once the send to `basis.message-store.dlq-uri`
  returns without an error. The default, a fixed `kafka:` URI, is not affected
  by the following. A `dlq-uri` expression that resolves to no endpoint, an
  endpoint that accepts a record without storing it (such as `direct:` with
  `failIfNoConsumers=false`), a custom parking route that stops, filters or
  drops the record, a transactional producer, whose transaction commits after
  the input's offset, and a body that the Kafka producer sends as a collection
  of zero records can each count a message as parked although no record was
  stored. Use a fixed URI of a durable, non-transactional endpoint that fails
  when it cannot store the record.
- Split parts and loop iterations that send through the same node share one
  step identity. With the Postgres step store, only the first is delivered and
  the rest are skipped, also in the first attempt. From 0.3.6 such a skip is
  logged at ERROR in the attempt that sends the first part (see
  [Splitting before a tracked send in 0.3.x](#splitting-before-a-tracked-send-in-03x));
  nothing else changes. Without `stopOnException()`,
  each failed part is parked separately while the input records `COMPLETED`. See
  the [split step identity advisory](https://github.com/basis-no/integration-platform-adapter-camel-quarkus/blob/release/0.3/docs/split-step-identity.md). This applies
  to every 0.3.x release. Fixed in 0.4, which gives each part and iteration its
  own step key.
- A processor that calls `exchange.setRouteStop(true)` and then throws is
  recorded `COMPLETED` and committed, and nothing is parked: Camel skips the
  dead letter channel for a stopped exchange. An ordinary `stop()` in a split
  part or multicast branch is not affected.
- When a split part fails and is parked, its DLQ record holds the whole
  consumed input, and the input itself is journaled `COMPLETED` and committed.
  Nothing is lost, but the journal shows `COMPLETED`, and two failing parts give
  two DLQ records of the same input.
- During a Message Store outage, a split or multicast input whose earlier part
  was already parked can be consumed again, because a later part's step outcome
  could not be recorded, and parked again. An outage can therefore add DLQ
  copies of the same input. Nothing is lost; a replay skips the parts that the
  step store records as delivered.
- The Message Store is keyed by message id alone. A Kafka input adopts an
  incoming `x-bip-message-id`, and Camel's Kafka producer forwards it by default.
  When a message id reaches a second integration on the same Message Store, the
  two integrations collide. The second integration replaces the first one's
  journal rows, so the message moves to the other integration's view and can no
  longer be replayed by the first. With the optional message recovery SQL
  installed, the second integration's journal write is refused instead, and its
  input does not get past that record. A send with the same step id is skipped as
  already delivered. This applies to every 0.3.x release. From 0.3.6 the adapter
  logs a warning, once per pair of integrations and then at most every ten
  minutes with a count, when it journals a message id that another integration
  already journaled. With the message recovery SQL, or row-level
  isolation between integrations, that warning does not appear: the signal is
  the refused write itself (`RECOVERY_SCOPE_MISMATCH` or a row-level security
  error) in the second integration's log. Fixed in 0.4, where each integration
  derives its own message id by default.
- An invalid Kafka authentication stops the consumer for good while the process
  keeps running. A receiver can apply an effect and lose its response, so retries
  can repeat it; receivers must deduplicate on the stable `Idempotency-Key`.
- Key-Value Store versions belong to a physical row: after expiry cleanup or
  deletion and recreation, the version starts at 1 again and a stale numeric
  compare-and-set can match. It has no leases or fencing.
- The replay expiry cap counts from the earliest outcome still recorded for the
  message. Recording the same attempt again replaces that attempt's outcome
  time, for example when the original record is consumed again after a replay.
  If it was the earliest outcome, the adapter's cap for a later replay starts
  from the next earliest one, so it can reach past first receipt plus twice
  the retention by up to the time between those two outcomes.
- DLQ records still carry other headers present at failure, such as a
  receiver's host names. Only credential-like values are masked.
- For an input that is not a managed Kafka input, the ERROR line `Message <id>
  failed after its configured retries and is being sent to the dead letter
  queue` is also logged when the failure is returned to the caller instead of
  parked.
- `auto_redelivery_count` counts Camel's redeliveries. The HTTP client in
  Camel's `http` component repeats a request answered with 503 or 429 once by
  itself, POST included, so a receiver can see more requests than the count
  says. Before that retry it waits for the receiver's `Retry-After`, with no
  upper limit, or one second without it. The wait runs on the Kafka consumer
  thread and counts against `max.poll.interval.ms` (300 seconds by default);
  see the processing-time budget under [Retry and DLQ](https://github.com/basis-no/integration-platform-adapter-camel-quarkus/blob/release/0.3/README.md#retry-and-dlq).
  Setting `camel.component.http.automatic-retries-disabled=true` leaves every
  retry to the adapter's retry policy. Set it for receivers that send a long
  `Retry-After` and for routes on `ip-slow-backend`.
- The HTTP timeout warning reads `to`, `toD`, `enrich` and `wireTap` URIs when
  a route is created. A URI in a `recipientList` or `routingSlip`, or one whose
  scheme is only known at send time, is not checked. See the README's retry
  section for the full table.
- The Kafka credential warning does not check an endpoint whose header filter
  strategy or header serializer is an application class, or whose filter holds
  an application collection, nor a send through a `toD` with `cacheSize=-1` to
  an endpoint that is not yet registered, which Camel creates for that send
  only. It reports at most 100 header names per route.
- A handler that restores the original message, for example with
  `useOriginalMessage()`, gets `x-bip-redo-steps` back until the route's next
  `to` or `toD` or DLQ parking removes it.

### Upgrade notes

- **Security: rotate credentials that may be in DLQ records.** Version 0.3.5 and
  earlier wrote the values of request credential headers, such as
  `Authorization` and API keys, in clear text to DLQ records. Rotate credentials
  that may be in existing DLQ topics, and restrict who can read DLQ topics.
- **Every tracked external send needs an explicit id.** An application whose
  routes contain a `to` or `toD` to an external endpoint without an `id` no
  longer starts; the error names the route and the endpoint. Generated ids such
  as `to1` change when a route is edited and repeat across integrations, which
  can make one integration skip another's send. Add explicit ids before
  upgrading. To keep each send's key, use its current generated id as the
  explicit id, for example `.id("to1")`; replays of earlier messages are then
  still skipped. Generated numbers count across all routes, including the
  adapter's dead letter route, so confirm them first: start the unchanged
  application on 0.3.6 in a test environment with the emergency setting below,
  which logs each send's generated id, and compare with the step ids recorded
  in `bip_step_outcome`. The README's step tracking section has the query.
  Renaming a generated id, for example `to1` to `send-to-sap`, changes that
  step's key: replaying, redoing or resending a message recorded before the
  change sends it once more. Rename only once no such message will be processed
  again. The startup check covers the routes as Camel builds
  them, so it also sees endpoints whose URIs are built elsewhere, such as
  placeholders and constants, which a check of the route source misses. Only in an
  emergency, `basis.message-store.step-ids.emergency-allow-generated=true` starts
  the application anyway and logs a warning for each such send.
- Add the Camel health bridge (`camel-quarkus-microprofile-health`). With
  SmallRye Health alone, readiness stays
  Ready after the Kafka consumer stops. With the bridge, readiness turns
  NotReady during a broker outage or a stopped consumer, and Ready again after
  reconnection. NotReady does not restart a pod: alert on sustained NotReady.
- Set the readiness probe timeout to 3–5 seconds. While the consumer reconnects,
  Camel's Kafka health check can take more than 2 seconds to answer.
- **Look for the new warnings** `HTTP option … has no effect` at startup and
  `Kafka send … published header …` while messages flow. Use the replacement the
  first one names; remove the header the second one names before the send.
- **Look for the new ERROR line `Step <step-id> was skipped in a …`.** Each one
  is a split part, loop iteration or branch that was not delivered. On 0.3.5 the
  same parts were skipped without a log line. Move the route to one of the safe
  forms in
  [Splitting before a tracked send in 0.3.x](#splitting-before-a-tracked-send-in-03x).
- Give each integration its own `x-bip-message-id`: set a new one before
  publishing to another integration's input, and carry continuity in
  `x-bip-correlation-id`. Explicit step ids must also be unique across the
  integrations that can see the same message id.
- An `onException` handler that used the consumed input as its body, or read
  `x-bip-error`, now gets the body the route left and neither `x-bip-error` nor
  `x-bip-dlq-at`. Use Camel's `useOriginalMessage()` on the `onException` and
  `${exception.message}`. A Camel event notifier for `ExchangeFailureHandlingEvent`
  also gets the message as the route left it, also when the adapter parks it.
- Tools that read DLQ records see `xxxxxx` instead of credential header values.
- A byte-array Kafka input now holds one extra copy of its size until its
  exchange completes, in every payload mode. A String input does not.
- **During a Message Store outage the partition waits.** A send whose step
  outcome cannot be checked or recorded leaves its input `FAILED`, neither
  parked nor committed, so it is consumed again after Camel's retries, as when
  parking fails. Before, such an input could hang, or be parked or committed
  although its step was not recorded. Alert on inputs that stay `FAILED`.
- The journal writer works with and without the optional message recovery
  SQL. With it installed, the recovery history protection, payload expiry clamp
  and replay refusals apply as before. No grant changes are needed.
- See [maintenance qualification](https://github.com/basis-no/integration-platform-adapter-camel-quarkus/blob/release/0.3/docs/maintenance-qualification.md) and
  [delivery audit](https://github.com/basis-no/integration-platform-adapter-camel-quarkus/blob/release/0.3/docs/delivery-audit.md) for recovery and inspection details
  carried over from 0.3.5.
- The startup messages about the store schema version and the Key-Value Store's
  missing-table error are reworded. The `MESSAGE-STORE CONTRACT VERSION
  UNVERIFIED` prefix is unchanged.

### Release process

- Final releases are signed with an offline signer on the release manager's
  workstation and uploaded from there. CI holds no publishing credentials: it
  builds and keeps the unsigned candidate, and after publication compares the
  public artifacts with it. A snapshot of a reviewed commit is published,
  unsigned, from the release manager's workstation; the 0.3.6 acceptance
  snapshots were published this way. Existing published artifacts are
  unchanged.
- 0.3.6 and later releases are signed with a new release key, primary
  fingerprint `43133136DA830375E5970B501E0487B13768F40C`, published on
  keys.openpgp.org and keyserver.ubuntu.com. The key that signed earlier
  releases signs no further releases; their published signatures are
  unchanged.

## 0.3.5 — 2026-10-12

Maven artifact:
`no.basis.integrationplatform:integration-platform-adapter-camel-quarkus:0.3.5`.
The source version is `0.3.5-SNAPSHOT`; a snapshot is not this stable release.
The Kafka recovery baseline remains Message Store schema version 1.
Publication, qualification and application rollout are separate gates.

### Added

- Opt-in `basis.delivery-audit.routes`: exact `direct:` request route ids retain
  outgoing request bytes and terminal outcomes with distinct message ids and the
  supplied original correlation id. The default empty selection preserves
  0.3.4 recording behavior. See [delivery audit](https://github.com/basis-no/integration-platform-adapter-camel-quarkus/blob/release/0.3/docs/delivery-audit.md).
- Opt-in `basis.input-audit.routes`: inspect selected non-Kafka input boundaries
  without assigning Kafka replay, offset commit or DLQ ownership. Input headers
  remain unchanged, including absent ids and poll/batch producer identities.
  See [input inspection](https://github.com/basis-no/integration-platform-adapter-camel-quarkus/blob/release/0.3/docs/input-audit.md).

### Fixed and preserved

- Receiver and audit-journal failures propagate to the original input's recovery
  handler. Recording an audit never claims successful delivery or commits an
  input offset; failed durable input recording still prevents offset commit.
- Audit payloads are always non-replayable. Delivery audit cannot resend
  transformed receiver bytes into the Kafka input, even when those bytes are
  retained or replay is enabled.
- Route selectors are separate from deployment-owned `basis.message-store.*`
  settings. Startup rejects unknown, wildcard, overlapping or unsafe inherited
  identity/capture/commit selections before processing.

### Upgrade actions and limitations

- No Message Store schema migration or new service is required. Existing
  integrations may use the same version with both selectors empty.
- Review route ids, source acknowledgement/recovery and header handling before
  opting in. Each delivery audit needs a fresh `ProducerTemplate.request`
  exchange carrying only the required correlation/content/receiver headers.
  A same-exchange `to("direct:...")` child is not a delivery audit boundary.
- Non-Kafka input inspection retains visibility only; it does not implement
  source-specific retry, acknowledgement or recovery. Streams/file wrappers
  remain metadata-only. Poll inspection is not per-record batch inspection.
- Replay the original input to recover a delivery. This may repeat external
  calls; audit ids are not business-level deduplication. Route success does not
  independently prove receiver business acceptance.
- Existing payload mode, inline size cap and retention still apply. There is no
  historical row backfill. Applications with no adapter need a separate
  integration decision, not an automatic dependency insertion.
- Operator searches must support correlation ids. Operational failure counts
  must distinguish delivery audit history from source outcomes; adapter upgrade
  alone does not change how an older operator view counts them.

See the [configuration reference](https://github.com/basis-no/integration-platform-adapter-camel-quarkus/blob/release/0.3/docs/configuration.md) for defaults and
[maintenance qualification](https://github.com/basis-no/integration-platform-adapter-camel-quarkus/blob/release/0.3/docs/maintenance-qualification.md) for the Kafka
baseline and release provenance requirements.

## 0.3.4

- Restrict automatic Message Store capture/replay boundaries to Kafka inputs;
  internal `direct:` and HTTP receiver exchanges no longer become replay inputs.
- Keep infrastructure DLQ parking outside delivered-step skipping and preserve
  original receiver failure diagnostics.
- Require confirmed durable failure parking before Kafka offset commit. Add
  startup and maintenance acceptance fixtures for these recovery boundaries.

## 0.3.3

- Apply configured Kafka TLS/SASL authentication to adapter-owned parking and
  replay producers, matching the application's Kafka security configuration.
  Hostname verification remains enabled; existing plaintext is the default.

## 0.3.2

- Exclude XSLT transformations from delivered-step tracking so replay repeats
  transformation work instead of treating it as a delivered external effect.
- Refresh the README.

## 0.3.1

First public release, on Maven Central. Functionally identical to the
internally qualified 0.3.0 (message-store schema version 1); this release
adds only licensing, publication metadata and packaging. Versions below 0.3.1
were internal to Basis.
