"""Durable per-batch undo journal.

Every committed logical version created by an undo-aware engine has one
record appended to the single ``history`` file in the data directory:

* ``kind == EDIT``  - a successful ordinary ``apply`` batch (an undo target);
* ``kind == UNDO``  - a successful batch undo (never an undo target).

Each record stores the sorted unique IDs touched by the batch together with
the state of every such ID *before the batch* (``None`` means absent).  That
before-image is what an undo restores.  Records are length-prefixed and
CRC-32 sealed; a crash can leave at most one trailing record for a commit
whose ROOT was never published, and :meth:`HistoryLog.recover` truncates the
file back to the authoritative ROOT version.
"""
from dataclasses import dataclass
import os
from pathlib import Path
import struct
import zlib

from ._tree import Corruption, IndexErrorBase, rectangle

HISTORY_NAME = 'history'
HIST_MAGIC = b'DH01'
UNDO_WINDOW = 16
MAX_BATCH_IDS = 32
MAX_PAYLOAD = 1 << 20


def write_all(fd, data):
    pending = memoryview(data)
    while pending:
        size = os.write(fd, pending)
        if not size:
            raise OSError('short write')
        pending = pending[size:]

KIND_EDIT = 1
KIND_UNDO = 2

_LENGTH = struct.Struct('<I')
_CRC = struct.Struct('<I')
# magic, logical version produced by this batch, kind, target version (undo),
# number of touched IDs.
_HEAD = struct.Struct('<4sQBQH')
# id, present flag, rectangle (always present in the frame; zeroed when absent)
_ENTRY = struct.Struct('<QB4i')


class UndoRejected(IndexErrorBase):
    """A well-formed undo request that the current state refuses."""

    code = 'conflict'

    def __init__(self, message, reason, blocked_by=None):
        super().__init__(message, 'conflict')
        self.reason = reason
        self.blocked_by = list(blocked_by or ())


@dataclass(frozen=True)
class BatchRecord:
    version: int
    kind: int
    target_version: int
    entries: tuple  # ((id, rect_or_None), ...) sorted by id

    @property
    def ids(self):
        return tuple(key for key, _ in self.entries)

    def encode(self):
        payload = _HEAD.pack(HIST_MAGIC, self.version, self.kind,
                             self.target_version, len(self.entries))
        for key, before in self.entries:
            if before is None:
                payload += _ENTRY.pack(key, 0, 0, 0, 0, 0)
            else:
                payload += _ENTRY.pack(key, 1, *before)
        return payload

    @classmethod
    def decode(cls, payload):
        if len(payload) < _HEAD.size:
            raise Corruption('history: truncated record header')
        magic, version, kind, target, count = _HEAD.unpack_from(payload, 0)
        if magic != HIST_MAGIC or kind not in (KIND_EDIT, KIND_UNDO):
            raise Corruption('history: invalid record header')
        if not 1 <= version < 1 << 64 or count > MAX_BATCH_IDS:
            raise Corruption('history: invalid record metadata')
        if kind == KIND_EDIT and target != 0:
            raise Corruption('history: edit record carries a target')
        if kind == KIND_UNDO and not 0 < target < version:
            raise Corruption('history: undo record has invalid target')
        offset = _HEAD.size
        entries = []
        previous = -1
        for _ in range(count):
            if offset + _ENTRY.size > len(payload):
                raise Corruption('history: truncated entry')
            key, flag, x1, y1, x2, y2 = _ENTRY.unpack_from(payload, offset)
            offset += _ENTRY.size
            if not 0 <= key < 1 << 63 or key <= previous:
                raise Corruption('history: entries must be sorted unique IDs')
            previous = key
            if flag == 0:
                entries.append((key, None))
            elif flag == 1:
                try:
                    entries.append((key, rectangle((x1, y1, x2, y2))))
                except IndexErrorBase as exc:
                    raise Corruption(f'history: invalid before rectangle for {key}') from exc
            else:
                raise Corruption('history: invalid entry flag')
        if offset != len(payload):
            raise Corruption('history: trailing bytes in record')
        return cls(version, kind, target, tuple(entries))

    def frame(self):
        payload = self.encode()
        return (_LENGTH.pack(len(payload)) + payload
                + _CRC.pack(zlib.crc32(payload) & 0xFFFFFFFF))


class HistoryLog:
    """Append-only framed batch journal with crash reconciliation."""

    def __init__(self, directory):
        self.path = Path(directory) / HISTORY_NAME

    def append(self, record):
        frame = record.frame()
        with open(self.path, 'ab', buffering=0) as handle:
            write_all(handle.fileno(), frame)
            os.fsync(handle.fileno())

    def recover(self, current_version):
        """Return ``(batches_by_version, id_to_versions)`` and truncate tails.

        Frames with a bad CRC in the middle are corruption; a short final
        frame is a torn append from a killed commit and is dropped.  Complete
        records newer than the authoritative ROOT version belong to a
        commit that never published and are truncated away.
        """
        if not self.path.exists():
            return {}, {}
        raw = self.path.read_bytes()
        frames = []  # (frame_end_offset, BatchRecord)
        offset = 0
        size = len(raw)
        while offset + _LENGTH.size <= size:
            (length,) = _LENGTH.unpack_from(raw, offset)
            if length == 0 or length > MAX_PAYLOAD:
                raise Corruption('history: invalid frame length')
            frame_end = offset + _LENGTH.size + length + _CRC.size
            if frame_end > size:
                break  # torn frame: killed mid-write
            payload_start = offset + _LENGTH.size
            payload = raw[payload_start:payload_start + length]
            (crc,) = _CRC.unpack_from(raw, payload_start + length)
            if (zlib.crc32(payload) & 0xFFFFFFFF) != crc:
                raise Corruption('history: checksum mismatch')
            frames.append((frame_end, BatchRecord.decode(payload)))
            offset = frame_end

        kept = [(end, record) for end, record in frames
                if record.version <= current_version]
        cut = kept[-1][0] if kept else 0
        if cut < size:
            with open(self.path, 'r+b', buffering=0) as handle:
                handle.truncate(cut)
                os.fsync(handle.fileno())

        batches = {}
        touches = {}
        for _, record in kept:
            if record.version in batches:
                raise Corruption(f'history: duplicate version {record.version}')
            batches[record.version] = record
            for key in record.ids:
                touches.setdefault(key, []).append(record.version)
        return batches, touches
