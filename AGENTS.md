# Notes for AI agents

Read `README.md`, then `doc/how-it-works.md`, then `lib/src/mutation_queue.dart`.

Never break these:

- An entry is saved before `enqueue` completes and before the executor runs.
- Storage writes go through `_write`, one at a time. Never call `storage.save` or `clear` directly.
- `_entries` stays in the order of adding. The order never depends on the clock.
- Only the oldest unfinished entry of an `orderingKey` may run, also with `ignoreBackoff`.
- Old stored JSON keeps loading.
- No runtime dependencies, no `dart:io` or `dart:html` in `lib/`.

Check with: `dart format --set-exit-if-changed . && dart analyze && dart test && dart run example/example.dart`.
