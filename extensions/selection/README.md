# setpoint-selection

Evaluate which candidates meet an application's requirements and explain their
ranking. A `Ranking` resource records an opinion based on observed inputs.

## Install

Use Rust 1.93 or later.

```sh
cargo add setpoint-selection
```

## Use

1. Provide a `ResourceReader` for candidate and policy inputs.
2. Implement `EligibilityGate` to exclude candidates and `Ranker` to order the
   eligible candidates. Configure an optional default ranking profile and a
   stable event-history source. Register unique gate intent and ranker profile
   kinds.
3. Register `RankingController` with the Setpoint runtime and wire watches for
   the dependencies that should trigger another evaluation.
4. Read the resulting `RankingStatus` for eligibility, ordering, and explanations.
   Use the types' `ResourceSpec::KIND` values when querying a resource store.

## Decision contract

Eligibility runs before ranking. Each eligible candidate occurs once in the
ordering with an explanation. A secondary profile only reorders ties defined by
the primary profile. A changed input triggers another evaluation, an
operational error goes through runtime retry, and invalid input identified by
the host produces a blocked opinion.

The application owns the authority to act on an opinion. Revalidate relevant
inputs before acquiring, publishing, or deleting content.

See the [Rust API reference](https://docs.rs/setpoint-selection).
