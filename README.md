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
