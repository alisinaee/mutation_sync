# How it works

> **More Flutter & Dart packages:** [alisinaee.github.io/packages](https://alisinaee.github.io/packages/) · [README](../README.md)

## One list, saved on each change

The queue keeps all entries in the order you added them. Every change saves the whole list through your `MutationStorage`. Saves run one at a time, and each takes the list as it is when it starts, so an older list never lands after a newer one.

An entry is saved as `pending` before `enqueue` completes, and as `inFlight` before the executor runs.

![The states of a queued write](assets/lifecycle.svg)

## Which entry runs next

1. Skip entries that were already tried in this flush.
2. For each `orderingKey`, only its oldest unfinished entry may run.
3. Skip entries whose `nextAttemptAt` is in the future, unless `ignoreBackoff` is set.
4. Take the highest priority, then the oldest.

The order of adding decides what is oldest, not the device clock. If the clock jumps back to before the last attempt, the retry is due at once instead of waiting for the clock to catch up.

## When storage fails

| The failing save | What happens |
| --- | --- |
| In `enqueue` | The call throws, and nothing is queued |
| Before sending | `flush` throws, and the entry is not sent |
| After the server answered | Rollback and events still run, then `flush` throws. The next good save stores the new state |
| While loading | `initialize` throws, and the next call tries again |

If the app stops before a good save, the old state is loaded and the entry is sent again. This is why the server has to honour the idempotency key.

A stored list that cannot be decoded makes `load` throw. The queue does not delete it for you.

## Calls that overlap

- `flush` while a flush runs joins it.
- `flush` from inside the executor or a callback returns an empty summary at once, so it cannot wait for itself.
- An entry is not sent until its `onOptimisticApply` has finished.
- `remove` or `clear` during a request does not cancel the request, but the entry is not retried or rolled back.
- `dispose` waits for the running request, saves its result and sends nothing more.
