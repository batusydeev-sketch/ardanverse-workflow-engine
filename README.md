# ArdanVerse Workflow Engine

A small Python/SQLite workflow queue extracted and adapted from the internal ArdanVerse media automation pipeline. It is an early standalone component for running multi-stage jobs on one machine with persistent state and a simulated monthly reservation budget.

## Features

- Durable SQLite job state and artifact references.
- Ordered stages and restart recovery through expiring worker leases.
- Retry backoff and automatic failure after three attempts per stage.
- Stale worker rejection for queue updates using lease tokens.
- Idempotent enqueue and per-job/stage/month reservation accounting.
- Configurable workflow stages, and a final `awaiting_approval` state.
- Standard-library-only implementation; no API key or external services.

## Quick start

Requires Python 3.11+ and SQLite 3.35+ (for `RETURNING`).

```bash
python3 demo.py
python3 -m unittest discover -s tests -v
```

The demo uses a temporary database and synthetic artifacts. It does not publish media or spend money.

## Library example

```python
from workflow_engine import Queue

q = Queue("workflow.sqlite", cap=1000, stages=("prepare", "review"))
try:
    q.add("example")
    while (job := q.claim()) is not None:
        if not q.reserve(job, 10):  # estimated reservation in cents
            break
        stage = q.stages[job["step"]]
        # Replace this with your own idempotent stage handler.
        q.complete(job, f"{stage}.json")
    print(q.status())
finally:
    q.close()
```

Use the same stage sequence and budget cap for all workers sharing a database. `resume_budget()` requeues blocked jobs after the operator reviews the budget.

## Scope and limitations

This is a local, single-host prototype, not a distributed workflow service.
The ledger reserves estimated costs; it does not connect to billing APIs or guarantee a real spending ceiling. Budget reservations are tracked per UTC month and retries within that month reuse their prior reservation up to a higher requested amount. External side effects can repeat after worker failure or lease expiry: handlers must be idempotent. Lease durations should exceed expected stage runtime; this version has no heartbeat or lease renewal. Artifacts are references supplied by the caller, not managed file storage. Final approval is a state marker, not a publishing implementation. Use a new database for this standalone version; migration from the private engine is not supported.

## Development

The queue logic originates in the ArdanVerse project; this standalone version adds configurable stages, a local demonstration and isolated tests. No private media, narrator assets, credentials, production archives, or commercial rendering code are included.

Planned maintenance: improve documentation, address reproducible bugs, and evaluate lease renewal and configuration consistency. Reproducible bug reports, documentation fixes and focused improvements are welcome once the repository is public. No external adoption is claimed.

## License

This standalone repository is licensed under the [MIT License](LICENSE). The license does not apply to the separate private ArdanVerse production engine or its assets.
