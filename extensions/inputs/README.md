# setpoint-inputs

Track the resource revisions that a Setpoint controller used to make a decision.
Use this library when a controller reads resources from more than one store or
needs to tell whether a collection changed during evaluation.

## Install

Use Rust 1.93 or later.

```sh
cargo add setpoint-inputs
```

## Use

1. Implement `ResourceReader` for the layer that already owns your typed stores.
   Use `get_raw` and `list_raw` to return canonical resource envelopes. Return a
   read error when the store is unavailable and `None` only for confirmed absence.
2. Create an `Inputs` from that reader for each evaluation. Use `read` and `list`
   for inputs whose revisions should accompany a durable decision. Use `observe`,
   `observe_collection`, or `observe_resources` for reads that only need to
   participate in the current evaluation's consistency check.
3. Call `current()` before recording the decision. Reevaluate if a revision or
   collection membership changed. Save `versions()` with the decision when it
   needs to carry the revisions it used.

Expose read-only configuration through `ResourceReader::context`. Keep write
capabilities in the controller.

## Consistency

The check detects changes, including additions to a previously empty collection
and mixed revisions observed during one evaluation. It does not lock resources.
Before performing external work, revalidate authorization and any collection
rules. Retained versions record individual resources rather than collection
membership.

See the [Rust API reference](https://docs.rs/setpoint-inputs).
