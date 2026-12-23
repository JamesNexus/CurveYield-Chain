# Valkey coordinator compatibility receipt (rehearsal only)
Date: 2026-12-23 UTC.

Primary repository `curveyield3/CurveYield-Chain`, candidate branch
`mainnet-four-run-cycle-candidate`: Actions run 51258805857, success.
Backup repository `JamesNexus/CurveYield-Chain`, candidate branch
`backup-observer-candidate`: Actions run 51258808979, success.

| Check | Primary | Backup |
| --- | --- | --- |
| TLS, two connections | PASS (86 ms total) | PASS (462 ms total) |
| WATCH/MULTI/EXEC concurrent conflict | PASS | PASS |
| Atomic successful commit and TTL | PASS | PASS |
| Memory eviction policy | noeviction | noeviction |
| Maximum memory (bytes) | 311427072 | 311427072 |
| Used memory (bytes) | 5414824 | 5380032 |
| RDB last save status | ok | ok |
| AOF | off | off |
| Shared disposable marker | written | read |

Only disposable bounded synthetic keys were touched. No actual coordination
priority list, production authorization, signing credentials or chain
transactions were modified. The secret is referenced by its configured name
only; the actual URI is never printed. Source of evidence: the two successful
GitHub Actions runs and their sanitized result lines.

## Critical journal durability invariants

The existing authoritative GitHub transaction journal is retained exactly.
Native Redis/Valkey coordinates live sequencer membership and synchronizes
messages; it does not replace the accepted-transaction journal, checkpoint
validation, snapshot integrity, or batch-publication reconciliation. Aiven's
free single-node coordinator uses RDB with AOF disabled and can lose recent
in-memory data if the service is replaced. Do not infer durable transaction
acceptance from a Valkey write alone.

Before a promoted or returning node accepts writes, it must prove:
- Canonical checkpoint and exact established chain identity.
- Every already-accepted journal entry has been accounted for and reconciled
  against independently verified chain state, without dropping or duplicating
  acknowledged work.
- Existing outstanding batch watermark and partial-batch progress remain
  intact; a canonical exact target confirmation is the only completion signal.
- Old authority has been fenced, including any ambiguous pending submission;
  loss/reset of coordinator state fails closed until canonical evidence and
  journal state are reconciled.
- The RPC queue acknowledges only after private durable persistence and does
  not report execution before inclusion. No extra copies of unpublished
  transaction contents in public repositories.

Test failover during acceptance, in-progress submission, checkpoint capture,
partial batch publication, coordinator unavailability, and coordinator
restart with missing or stale state. Test successful handback and absence of
duplicate writer. The existing journal integrity checks cannot be bypassed
for latency. Production activation and transition benchmarks are not
qualified by this connectivity receipt.


## Event-notification follow-up

2026-12-23 UTC: Candidate no-signing Actions runs 51259249671 (primary)
and 51259253561 (backup) both passed the prior checks and a synthetic
Valkey Pub/Sub message. Measured publish-to-receive time was 38 ms
(primary runner) and 34 ms (backup runner). The cross-repository marker
was again successfully written/read. This is a protocol compatibility
measurement, not an end-to-end journal catch-up or native sequencer
handoff benchmark. No production notification channels, state, or
transactions were changed.
