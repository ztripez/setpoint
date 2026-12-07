# setpoint-selection

Add the library with `cargo add setpoint-selection`. See the [Rust API reference](https://docs.rs/setpoint-selection).

Independent candidate opinions for Setpoint. This optional package owns
`Candidate`, `Ranking`, eligibility results, ranked explanations, and the
`RankingController`. It uses `setpoint-inputs` for authoritative dependency
tracking and `setpoint-content::status` for atomic status/history writes.

A host supplies a resource reader, eligibility gates, rankers, an optional
authored default profile, a stable history source, and an error classifier.
Host composition must reject duplicate gate intent kinds and ranker profile
kinds. It also owns resource admission, watches and runtime registration.

Eligibility filters candidates before preference ordering. Hard exclusions stay
excluded; every eligible candidate must occur exactly once with an explanation.
Secondary profiles reorder only ties explicitly declared by the primary ranker.
A changed dependency requeues the evaluation instead of committing an obsolete
opinion. Operational errors propagate for retry; host-classified invalid inputs
produce a visible blocked opinion.

An opinion cannot authorize acquisition, publication or deletion. ARR retains
its selection context, evidence, choice authorization, download policy and media
identity checks. This package has no TV, music or transfer-protocol implementation.

Existing `arr/Candidate.v1alpha1` and `arr/Ranking.v1alpha1` kind identifiers and
serialized contracts are intentionally preserved for the installed consumer.
They are historical storage identifiers, not restrictions on domain use.

The integration test in `tests/documents.rs` uses Setpoint server's separate
registry and document resources, without ARR or a running HTTP server. It checks
hard eligibility, dependency revisions, operational failure propagation and
history attribution. ARR keeps its tie, stale-input and selection-policy tests.

Run from the Setpoint workspace:

```sh
cargo test -p setpoint-selection -p setpoint-server --tests
```
