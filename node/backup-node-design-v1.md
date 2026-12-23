# CurveYield independent backup node — candidate, not enabled

## Purpose
Keep RPC and chain recovery available if the primary runner or hosting account is unavailable. The four-position logical publication schedule is independent of the alternating physical runner slots. A deferred publication is an immutable target block/hash watermark, not a count of transactions.

## Topology
- Existing primary repository remains canonical control plane, journal and evidence authority; existing configuration and deployed contract identities remain unchanged.
- A private personal-account repository may hold the same reviewed node software and run a separate read-only observer. Do not copy signing credentials, raw transaction archives, or production tunnel credentials during repository setup.
- Initially the observer reads canonical parent state and authorized durable snapshots/journal using least-privilege access. Validate genesis, chain IDs, exact checkpoint roots, configuration/binary and snapshot hashes; never present an unverified replica as current.
- Secondary public RPC may serve explicitly labeled last-verified read-only state if supported. Pending write requests are not acknowledged as accepted unless durably accepted by the active authorized node.
- Cross-repository GitHub concurrency groups are not a shared lock. A single authoritative promotion decision is mandatory before any signer-capable process. No independent duplicate production keys.

## Recovery and publication rules
1. Standby health checks report verified height, checkpoint identity, lag, and availability. Primary remains active while healthy.
2. On failure, independently establish the prior active process has terminated and reconcile actual canonical parent receipts and outstanding operational nonce state. Ambiguous write results block promotion to signing, not read-only service.
3. Restore the latest independently verified snapshot and reconcile the journal. Confirm the exact target block/hash and all stock integrity checks.
4. Promotion must be fenced by the canonical controller. Any production signing credential access must be confined to the single verified active authority; do not distribute persistent credentials to multiple independently activated nodes.
5. The logical cycle position and outstanding publication target follow canonical handoff evidence. Only position four schedules new publication. If a prior target remains incomplete, a successor may finish it only at the current verified fee floor under the existing maximum priority fee. Every confirmed partial batch advances the observed checkpoint; it never clears the full target until that exact block is independently canonical.
6. No indefinite wait for fees at rotation; persist fee deferral separately from infrastructure failure. No repeated submission of an uncertain transaction. Restart/rotation must not create additional publication obligations.

## Evidence
Durable sanitized records include run and predecessor IDs, logical position, stage, timestamp, error class and diagnostic reason, snapshot/checkpoint identity, outstanding target, fee observations, retry/recovery outcome, and verified resolution. Never record secret material or raw signed transactions. The daily maintenance review reads canonical error and resolution records, not ephemeral console output alone.

## Rollout gates
- Confirm the private personal repo URL/owner; verify exact reviewed source and no production secrets.
- Run read-only standby first; compare head and checkpoint with primary.
- Simulate primary timeout, network outage, stale snapshot, mismatched roots, partial multi-batch progress, duplicate promotion, uncertain receipt, and recovery without broadcast.
- Only then review the exclusive promotion arrangement. A standby is not a second independent sequencer or signer.
- Production activation is not part of this draft; no new transaction or credentials are required to test it.


## Automatic failover and preferred-primary handback

The standby must not require operator intervention for routine failures. Use one
canonical authority controller shared by both repositories. A missed heartbeat
is a trigger for diagnosis and fencing, not by itself a grant of authority.
Only one active epoch may accept new writes or perform posting.

**Failover:** Confirm primary health failure using bounded consecutive probes.
Stop or fence the incumbent through the existing authoritative controller, and
confirm the old authority cannot accept writes or publish. Verify canonical
checkpoint, durable journal replay, pending publication watermark and ambiguous
receipts. Once the backup is synchronized, move the active authority and RPC
routing to it. If fencing or state verification cannot be established, keep
read-only service rather than permit simultaneous active writers.

**Handback:** The returning primary starts as a read-only observer, catches up
to the backup, passes a stability window and verifies every journal entry and
canonical checkpoint. Request a clean backup handoff; stop accepting new
writes on the backup, persist the final checkpoint and any outstanding
publication target, reconcile uncertain submissions, then revoke backup
authority before granting primary authority and switching RPC routing. If
the primary fails during catch-up, the backup continues serving uninterrupted.

**Durability:** Persist the current active role, monotonic authority epoch,
logical cycle position, outstanding target, last verified checkpoint and
handoff outcome in the shared control plane. Error/deferral records survive
both node rotation and account failure. An expired or stale role cannot be
reused merely because its process recovers.

**Important constraint:** Separate GitHub repositories do not share
concurrency locks. A software heartbeat or a local lock is not a sufficient
fence for a node retaining a production signing key. Existing active-job
termination must be demonstrable, or a separately verified authority fence
must prevent every stale write path. Until that is proven, automatic
promotion remains a candidate, not production-enabled. The public code
mirror can remain public; secrets and sensitive recovery material are
managed separately.

Required failure-injection acceptance evidence: primary crash, primary
network partition with ambiguous health, watchdog retry, backup crash during
promotion, returning primary stale or unstable, backup clean handoff,
primary failure during handback, partial multi-batch publication,
unconfirmed parent inclusion and stale epoch. Validate no double active
authority, no discarded accepted work, no duplicate publication, and no
unnecessary handback when the primary is unhealthy.


## Hot standby and downtime acceptance (owner follow-up)

The independent observer should already be online and synchronized before the
primary stops. A cold container start, image pull, snapshot download, or replay
must never be on the planned transition's critical path. Roll each observer's
runner before its hosting time limit, retaining a healthy authoritative node.
Prefer existing read-only routing to a verified healthy standby for safe reads;
do not silently return stale data as latest. Keep the public RPC endpoint
stable, and route only verified write authority.

Measure separately:
1. Public read RPC interruption (last good response to first good response).
2. Write availability interruption using non-mutating test fixtures, with
   acknowledged work preserved and no double writer.
3. Detection, fencing, final-state verification, authority change, edge-route
   change, and handback durations.
4. Data lag and correctness before and after each redirect.

Acceptance: target <5 seconds total interruption of read and write service;
<10 seconds is acceptable, 10–30 seconds misses target and requires a repair/retest,
and >30 seconds is a failure. A planned transition should aim for sub-second read
interruption. Measure both actual safe read and write availability, not just routing. Exercise both planned transfer and
unplanned failure, including partitions and unstable returning primary. Report
actual p50/p95/worst duration and failed cases, not aspirational times. A failed
or ambiguous authority fence is never traded for a faster write cutover. Safe
read-only availability is distinct from successful write authority transfer.


## Native Nitro coordination and continuous RPC acceptance

Operator clarification: uninterrupted RPC acceptance permits slightly more time
for sequencer failover, but the active node transition must complete in less
than 60 seconds. Continue aiming for a sub-10-second cutover and preserve the
previous tighter RPC interruption target. Delayed inclusion and RPC
unavailability must be recorded separately.

Offchain Labs documents native Redis-backed high-availability sequencing,
automatic preferred-primary failback, feed replication, and chosen-sequencer
health checks. The exact existing Nitro commit
`960ca0aa66b3c769a17f20e3bca6fab68f663f54` contains the coordinator flags in
`arbnode/seq_coordinator.go` (blob
`bc53ddf9d72fa1ebc79f3cc4e54199e8da0eebd3`).
Prefer this established coordination mechanism to inventing a homegrown
election protocol. Native defaults use a one-minute lockout, so they do not
satisfy the strict <60-second maximum. Evaluate shorter supported lockouts
with a defensible safety margin under measured latency, clock skew, network
partition and process-pause tests before choosing a production setting.
A shared highly available Redis-compatible coordinator and secured native
sequencer feed are deployment prerequisites, not yet configured.

Source: https://docs.arbitrum.io/launch-arbitrum-chain/run-a-node/high-availability-sequencer

RPC continuity requirements:
- Keep a stable edge endpoint with verified read routes. Do not invent latest
  state or simulate unconfirmed writes as completed.
- If no verified active writer is available, durably retain eligible submitted
  transactions in an authorized private queue before acknowledging receipt.
  Enforce bounded capacity, input validity, deduplication, and explicit
  backpressure rather than losing acknowledged work. Avoid public storage of
  unpublished signed transaction contents.
- Drain queued submissions through the uniquely chosen active authority after
  reconciliation. Acknowledgement is not transaction inclusion; ordinary
  status/receipt queries must reflect actual execution. Preserve sender
  nonce/replacement semantics and reconcile uncertain results rather than
  blindly submitting duplicates. A transaction that becomes invalid must
  produce a durable failure disposition.
- Verify that an existing live node still accepts and serves during planned
  handoff, and that the edge queue can continue accepting work during
  unplanned failover. Measure read outage, write-acceptance outage, queue
  waiting time, and actual sequencer transition independently.

No extra production posting, secret duplication, unsafe parallel sequencers,
or speculative write acknowledgement is permitted during benchmarks. Test with
synthetic/local transactions only before production activation.


## Event-driven standby freshness (owner-approved)

Keep standby execution and consensus state hot using Nitro's existing sequencer
feed, rather than periodic database downloads or full replays. An accepted
GitHub journal commit remains the durable source of truth. After the journal
has independently confirmed each new durable head, emit a lightweight
authenticated notification containing only the commit identity and monotonically
reconciled position. Do not publish unpublished signed transaction contents.
Coalesce notifications to the latest head; notification failure does not reverse
or block an otherwise durable journal operation.

Standbys subscribe to the live feed and journal-head notifications, verify
successive canonical journal commits using the existing authorized state
transport, and apply only the necessary state updates. A missed or duplicate
notification is harmless: reconcile from the last verified position on
startup, reconnect, detected gaps and a low-frequency bounded safety check.
At promotion, always verify the latest actual durable journal head and
canonical checkpoint, regardless of notification state. No repeated snapshot
download in the transition critical path. Native coordinator heartbeats remain
necessary for prompt fenced authority transfer; avoid additional high-frequency
full-history polling.

A Valkey Pub/Sub notification is a wake-up hint, not durable transaction
acceptance or a proof of synchronization. Retain the existing independent
journal and full batch watermark across all transitions. Test notification
loss, duplicate delivery, coalescing, reconnect, coordinator reset, journal
advance during handoff, and notification failure without altering the journal's
existing acceptance semantics.


## Batch publishing must not interrupt hot sequencer rotation

Use the native Nitro separate batch-poster role after the HA feed and
coordinator are qualified. A posting operation must not require the only
active sequencer to terminate or close public RPC, and the batch poster must
never be an eligible sequencer in the priority list. Keep existing parent
signing credentials confined to one verified posting authority. Use its own
durable outstanding publication target derived from the four logical
positions; successors inherit it even if a previous attempt deferred or
partially completed. The native batch poster follows shared sequencer state
and publishes only an outstanding eligible target when the live on-chain
Arbitrum minimum is readable and the base fee is at that floor. The strict
existing priority cap remains 100000 wei. An ambiguous receipt or stale
authority blocks retries, not the read-only/public RPC queue. No extra
standing posting authority or dedicated paid runner is assumed.

The current production handoff's cold publication window is not the accepted
HA design. Qualify native sequencer authority and feed plus an independent
read-only/unsigned publication rehearsal before enabling posting on the new
topology. The existing durable journal and parent canonical reconciliation
remain mandatory.


## Revised fee policy (owner approved: December 22, 2026 Pacific)

This supersedes earlier floor-only wording. Maximum total EIP-1559 fee is
`floor(Arbitrum configured minimum in wei × 105 / 100)`. The priority ceiling
remains 100,000 wei (0.0001 gwei). At a 0.02 gwei network minimum, total
ceiling is 0.021 gwei. A live base fee strictly above this ceiling causes
deferral without blocking handoff; unchanged pending target carries forward.
The actual send path must enforce the total and priority limits independently
and fail closed if the network minimum cannot be determined. The fee
threshold must be refreshed as the network minimum changes. No change to
batch cadence, signer authority, queue or canonical journal guarantees.

The verified 90-day two-hour grid had 9/1081 samples strictly above 0.021
gwei (0.83% of sampled points; not a guarantee of future availability).
The pure candidate policy's six test groups pass including boundary and
integer-rounding checks. This is not production activation.
