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

`Index(directory)` opens or initializes the index and `close()` releases it. `apply(expected_version, operations)` accepts one to 32 operations in order. Each insert must refer to an absent ID and each delete to a present ID. To move a rectangle, delete and insert the same ID in one batch. Rectangles use signed 32-bit coordinates, IDs are integers in `[0, 2**63)`, and edge or corner contact counts. `intersect` returns the view's logical version, sorted unique IDs, actual page reads, and pruned branches. `compact` rewrites the current tree, keeping its logical version. `status` includes committed boundaries, tree height, occupied bytes, fixed views, retired bytes awaiting reclamation and maintenance counters (including `undos` in the current process). The counters cover the current process lifetime.

## Batch undo

Every ordinary `apply` batch committed by this engine is recorded, together with the sorted unique IDs it touched and each ID's state immediately before the batch (absent or its rectangle), in a durable `history` journal that survives compaction and restart. The journal is additive: directories created by older engines open normally; their batches have no record and cannot be undo targets until new batches are committed.

```python
result = index.undo_batch(expected_version=80, target_version=65)
# {'version': 81, 'generation': 4, 'target_version': 65, 'ids': [10, 23, ...]}
window = index.undo_window()   # verdicts for the current 16-version window
```

`undo_batch(expected_version, target_version)` undoes the ordinary edit batch that produced `target_version`. The rules are enforced atomically inside the mutation lock, so a refusal never changes the map, version, journal or another batch's undoability:

* `expected_version` must equal the current logical version, otherwise the request is rejected with `reason='stale_expected'`.
* The undo window is the last 16 committed logical versions ending at the current version (`max(1, current-15)` … `current`). An undo commit itself creates one logical version and occupies one window slot, so after undoing version 65 at current 80 the new current is 81 and the window starts at 66. `target_version` outside the window is rejected with `reason='out_of_window'`.
* The target must be a recorded ordinary `apply` batch (`reason='unknown_target'` for a missing/pre-feature version) and must not itself be an undo (`reason='not_edit_batch'`).
* If any ID in the target batch was touched by any later successfully committed edit or undo — even if it was later moved back to the original coordinates or deleted again — the whole request is rejected with `reason='id_touched'` and `blocked_by` listing the offending later versions.
* On success every target ID is restored, together, to its state before the target batch (IDs the batch inserted become absent; deleted/moved IDs return to their prior rectangles; repeated changes to one ID inside the batch are collapsed to the pre-batch state). All other IDs keep their current state, and the logical version increases by exactly one.

Rejections raise `UndoRejected` (an `IndexErrorBase` with `code='conflict'`) carrying `.reason` and optionally `.blocked_by`; malformed arguments raise the usual `input` error. `undo_window()` returns `{version, window_size, lower, entries:[{version, kind: edit|undo|unknown, undoable, reason, blocked_by, ids, ...}]}`. The same operations are available on the loopback service as `{"cmd":"undo_batch","expected_version":80,"target_version":65}` (alias `cmd":"undo"`, target fields `target` or `version`) and `{"cmd":"undo_window"}`; error envelopes add `reason` and `blocked_by`.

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

WAL frames bind a generation, version transition, old and new root references, and allocated page range. Commit synchronizes the WAL before candidate pages, then synchronizes and atomically replaces `ROOT` and synchronizes the directory. Recovery validates committed bytes and the authoritative tree before removing tails or obsolete files. The batch-undo journal is a separate append-only, length-prefixed, CRC-sealed `history` file: each commit appends its batch record and fsyncs it before `ROOT` is published; recovery validates the frames and truncates any record newer than the authoritative `ROOT` version (a commit killed mid-write or before publication), so an undo killed at the before-root boundary leaves version N and its target undoable, while an undo killed after `ROOT` publication recovers version N+1 with the undo durable. Compaction checkpoints into separate generation files and reclaims an old generation only after the last view or in-flight read releases it; the `history` journal is generation-independent and is never rotated by compaction.

The engine supports at most 8192 live objects, 128 MiB and 64 managed files, six explicit views, eight active queries, and one active plus one queued mutation. The service permits eight simultaneous connections. Normal writes observe a 64 MiB waterline so compaction can reserve space. Capacity pressure can require closing a view or compacting before retrying.

## Offline baseline and undo regression

```sh
python3 -B tools/verify_baseline.py
```

The baseline compiles to a temporary directory, runs correctness and corruption checks (including the batch-undo unit cases), kills and restarts real service subprocesses at five controlled durability boundaries, and runs one warmup and three measured rounds with three independent client processes. Its final line includes the `systems-baseline-v1` JSON, full test stdout and stderr, per-round data and actual service PID high-water marks. The baseline uses the loopback service when IPv4 loopback binding is permitted. A restricted author host can exercise the same engine, service handlers and framing over anonymous test socketpairs. The report identifies the transport and environment used for timing; the harness limits the process to two CPUs and records the cgroup `cpu.max`/`memory.max` limits (the reference environment is 2 CPU and 2048 MiB).

The same command also runs the executable batch-undo regression (`python3 -B tools/verify_undo.py` standalone, final line `systems-undo-regression-v1` with 184 checks). It replays the seed-43127 payload from an empty directory (1024 rectangles, the original 48 edit batches, 96 fixed-window queries and three compactions), reopens to version 80, and asserts the exact rejection/acceptance sequence: undo version 64 refused outside the 16-version window, undo version 66 refused because id 1158 is retouched at version 74, undo version 65 succeeds as version 81, and every `ALL` plus fixed window matches an independently replayed rectangle set (including edge/corner contact and sorted unique IDs), with the deleted objects restored, moved objects back at their pre-batch rectangles and later unrelated edits still visible; a follow-up edit survives another reopen. It then runs one warmup and three formal online rounds with an edit client, a version-80 old-view client paused inside its first index read (`read_root` barrier) and a new-view client: the undo returns and the new view sees complete version-81 results before the old query is released, and the resumed old query returns the complete version-80 result, with strict event ordering. Finally it uses two independent directory copies to SIGKILL the service at the undo before-root and after-root boundaries and verifies recovery to version 80 (target still undoable) and version 81 (map undone, same target refused), preservation of the rest of the window, and continued normal edits after each recovery.
