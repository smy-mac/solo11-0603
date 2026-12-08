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

`Index(directory)` opens or initializes the index and `close()` releases it. `apply(expected_version, operations, request_id=None)` accepts one to 32 operations in order. Each insert must refer to an absent ID and each delete to a present ID. To move a rectangle, delete and insert the same ID in one batch. Rectangles use signed 32-bit coordinates, IDs are integers in `[0, 2**63)`, and edge or corner contact counts. `intersect` returns the view's logical version, sorted unique IDs, actual page reads, and pruned branches. `compact` rewrites the current tree, keeping its logical version. `status` includes committed boundaries, tree height, occupied bytes, fixed views, retired bytes awaiting reclamation and maintenance counters. The counters cover the current process lifetime.

### Safely retryable batches

Pass `request_id` to make a batch safely retryable after a lost response. The identifier is one to 64 printable ASCII bytes and is scoped to one data directory plus one expected version; it is independent of the connection. The first successful call still executes the whole ordered batch atomically and advances the logical version exactly once. Resending the same identifier, expected version and ordered operations returns the version and generation from the original successful response, even after the current version or generation has moved on. Operation equality ignores JSON field order and whitespace but preserves the order of operations within the batch. Reusing an identifier and expected version with different operations returns a `conflict` while the original outcome can still be found. Calls without an identifier, and directories created before this feature existed, keep the original conflict behavior.

Identified outcomes for the most recent 48 committed logical versions remain recoverable across request-log compaction, old-space reclamation and process restart; the durable `requests` log is checksummed and is fsynced before each `ROOT` publication, so a replay after a kill at any boundary either replays an unpublished batch once or returns the already published result. Outcomes older than that window may still be returned while recoverable, otherwise they resolve as an ordinary stale-version conflict. The loopback service accepts the same optional `request_id` field on `apply` requests.

On a missing mutation response, reconnect and resend the identical batch with the same `request_id`; once the original outcome is confirmed, discard the pending record and continue editing at the current version. Index errors expose a `code`, including `input`, `conflict`, `busy`, `capacity`, `expired`, `timeout`, `corruption` and `unavailable`. Operating-system failures may also raise `OSError` in embedded use. Reopen after `unavailable` to validate the authoritative root and determine the durable outcome.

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

WAL frames bind a generation, version transition, old and new root references, and allocated page range. Commit synchronizes the WAL before candidate pages, then synchronizes and atomically replaces `ROOT` and synchronizes the directory. An identified commit also fsyncs its checksummed `requests` record before `ROOT` publication; when an outcome leaves the 48-version window the whole log is rewritten atomically through `requests.pending`. Recovery validates committed bytes and the authoritative tree, discards request records that never reached a published `ROOT`, and removes tails or obsolete files. Compaction checkpoints into separate generation files and reclaims an old generation only after the last view or in-flight read releases it.

The engine supports at most 8192 live objects, 128 MiB and 64 managed files, six explicit views, eight active queries, and one active plus one queued mutation. The service permits eight simultaneous connections. Normal writes observe a 64 MiB waterline so compaction can reserve space. Capacity pressure can require closing a view or compacting before retrying.

## Offline baseline

```sh
python3 -B tools/verify_baseline.py
```

The baseline compiles to a temporary directory, runs correctness and corruption checks, kills and restarts real service subprocesses at five controlled durability boundaries, and runs one warmup and three measured rounds with three independent client processes. It also runs the idempotency suite (`tests/test_idempotency.py`), covering request identifier validation, durable result recovery across restart and compaction, the 48-version window, SIGKILL before and after publication (including a kill during a request-log window rewrite), replay while another writer is paused, and wire-level zero-growth replay. Its final line includes the `systems-baseline-v1` JSON, full test stdout and stderr, per-round data and actual service PID high-water marks. The baseline uses the loopback service when IPv4 loopback binding is permitted. A restricted author host can exercise the same engine, service handlers and framing over anonymous test socketpairs. The report identifies the transport and environment used for timing.

The standalone idempotent replay regression runs the seed-43127 workload (1024 rectangles, the 48 ordered edit batches with identifiers and three compactions), reopens the directory, then replays all 48 batches 20 times on one client while a second client queries a same-version view. It pins two CPUs and a 2048 MiB ceiling, starts every round from an empty directory, treats the first round as warmup and measures three more; the sum of the logical lengths of every regular file in the data directory, plus the logical version and generation, must remain unchanged throughout.

```sh
python3 -B tools/replay_workload.py
```
