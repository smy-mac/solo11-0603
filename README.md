# Durable Rectangle Tree

A Python 3.11 standard-library spatial index for closed two-dimensional integer rectangles. A directory holds one index, opened exclusively by one process. Embedded calls and the loopback service use the same engine.

## Embedded use

```python
from durable_rectangle_tree import Index

with Index('/tmp/rectangle-example') as index:
    version = index.status()['version']
    index.apply(version, [{'op': 'insert', 'id': 42, 'rect': [-2, 0, 2, 0]}])
    view = index.open_view()['view']
    try:
        print(index.intersect(view, [2, 0, 8, 3]))
        index.compact()
        print(index.intersect(view, [2, 0, 8, 3]))
    finally:
        index.close_view(view)
```

`Index(directory)` opens or initializes the index and `close()` releases it. `apply(expected_version, operations)` accepts one to 32 operations in order. Each insert must refer to an absent ID and each delete to a present ID. To move a rectangle, delete and insert the same ID in one batch. Rectangles use signed 32-bit coordinates, IDs are integers in `[0, 2**63)`, and edge or corner contact counts. `intersect` returns the view's logical version, sorted unique IDs, actual page reads, and pruned branches. `compact` rewrites the current tree, keeping its logical version. `status` includes committed boundaries, tree height, occupied bytes, fixed views, retired bytes awaiting reclamation and maintenance counters. The counters cover the current process lifetime.

On a missing mutation response, reconnect and check the version and query results before taking further action. Resubmitting the same expected version after publication yields a conflict. Index errors expose a `code`, including `input`, `conflict`, `busy`, `capacity`, `expired`, `timeout`, `corruption` and `unavailable`. Operating-system failures may also raise `OSError` in embedded use. Reopen after `unavailable` to validate the authoritative root and determine the durable outcome.

## Loopback service

In one terminal, from the source root:

```sh
DATA=$(mktemp -d)
printf '%s\n' "$DATA"
python3 -B -m durable_rectangle_tree serve --dir "$DATA" --port 0
```

In another terminal, substitute the `port` field from the service's readiness JSON. Run the client interactively so you can copy each returned view token into the following requests on that connection.

```sh
python3 -B -m durable_rectangle_tree client --port PORT
```

```jsonl
{"cmd":"apply","expected_version":0,"operations":[{"op":"insert","id":42,"rect":[-2,0,2,0]},{"op":"insert","id":51,"rect":[9,9,9,9]}]}
{"cmd":"open_view"}
{"cmd":"intersect","view":"TOKEN","window":[2,0,8,3]}
{"cmd":"compact"}
{"cmd":"intersect","view":"TOKEN","window":[2,0,8,3]}
{"cmd":"close_view","view":"TOKEN"}
{"cmd":"status"}
```

Both intersects return version 1 and `[42]`. Stop the client with EOF and the service with Ctrl-C. Restart the same `serve` command with the same `DATA`, reconnect to the newly reported port, and send `open_view`, then `intersect` with the new token and the same window. The durable result is again version 1 and `[42]`.

The wire format is a four-byte big-endian unsigned length followed by that many bytes of UTF-8 JSON. A response contains `ok` and result fields or `error` and `message`. Each frame is limited to 256 KiB and each frame read or write has a ten-second deadline. Connections release their views on disconnect. Views expire after at most 60 seconds, and an idle connection is subject to the frame deadline.

## Storage and limits

Pages are 4096 bytes, numbered from one per generation, and contain a little-endian versioned header, up to 16 object or child entries and a CRC-32 trailer. A child entry carries the exact bounding rectangle of all entries in the child. Insertions minimize area enlargement, with ties broken by current area and then entry order. Splits sort by centers along the axis with greatest center spread and divide at eight entries. Deletion condenses underfilled nodes, reinserts their remaining leaves and contracts a single-child root. Searches descend only into intersecting branches and read the pinned generation directly, with no page cache.

WAL frames bind a generation, version transition, old and new root references, and allocated page range. Commit synchronizes the WAL before candidate pages, then synchronizes and atomically replaces `ROOT` and synchronizes the directory. Recovery validates committed bytes and the authoritative tree before removing tails or obsolete files. Compaction checkpoints into separate generation files and reclaims an old generation only after the last view or in-flight read releases it.

The engine supports at most 8192 live objects, 128 MiB and 64 managed files, six explicit views, eight active queries, and one active plus one queued mutation. The service permits eight simultaneous connections. Normal writes observe a 64 MiB waterline so compaction can reserve space. Capacity pressure can require closing a view or compacting before retrying.

## Offline baseline

```sh
python3 -B tools/verify_baseline.py
```

The baseline compiles to a temporary directory, runs correctness and corruption checks, kills and restarts real service subprocesses at five controlled durability boundaries, and runs one warmup and three measured rounds with three independent client processes. Its final line includes the `systems-baseline-v1` JSON, full test stdout and stderr, per-round data and actual service PID high-water marks. The baseline uses the loopback service when IPv4 loopback binding is permitted. A restricted author host can exercise the same engine, service handlers and framing over anonymous test socketpairs. The report identifies the transport and environment used for timing.

## Yielding compaction

Compaction no longer holds the shared write lock while it reads and encodes the full tree. `compact` snapshots the authoritative root, builds the compacted generation in memory without the write lock (the deterministic `compact_read` instrumentation seam fires immediately after the source root page is read), then takes the write lock only to revalidate and publish. If edit batches committed against the source generation while the scan ran, the stale product is discarded and the scan is rebuilt from the latest root (`compaction_catchups` counts these rebuilds); the published new generation therefore contains every confirmed edit at the current logical version, and compaction itself never increments the version. All compaction full-tree reads run outside the write lock, so normal batches keep committing while a compaction scans or is paused by a test barrier. The generation/WAL/ROOT recovery protocol and the pre-publication checkpoint cleanup and retry semantics are unchanged.

The fixed seed-43127 staged scenario is covered by `tests/test_compaction_yield.py` (run directly) and by the end-to-end verifier:

```sh
python3 -B tests/test_compaction_yield.py
python3 -B tools/verify_yield.py
```

`tools/verify_yield.py` first runs the existing `tests/test_index.py` suite and the new regression suite, then runs one warmup and three formal rounds of the fixed workload (1024 preloaded rectangles, 48 ordered batches, 96 window queries, one writer and two snapshot clients) with the three compactions at stages 4/8/12 driven by independent requests. Each compaction is paused inside its full-tree read via the `compact_read` file barrier; the stage's four batches must return successful, strictly increasing versions before the barrier is released, after which the compaction catches up, switches generation and a freshly opened view sees the four batches. A sampler records the peak sum of regular-file logical lengths in the data directory; the constraint is 5 MiB judged on the maximum of the three formal rounds (the observed peak is about 4.04 MiB, dominated by the generation still pinned by the pre-load snapshot plus the source and target generations coexisting at publication). The verifier also kills `-9` and reopens independent copies after the overlapping edits are confirmed, before compaction publication and after publication, and exercises a checkpoint write failure with retry. Its final line is the `systems-yield-v1` JSON report.
