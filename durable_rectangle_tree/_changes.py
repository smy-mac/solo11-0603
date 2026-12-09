"""Durable change stream and the single subscriber's acknowledgment state.

A directory carries at most one optional subscriber.  Once enabled, every
committed edit version gets one immutable record describing the rectangles
that changed in that batch, keyed by object ID.  Records are retained until
the subscriber explicitly acknowledges them, and at most BACKLOG_LIMIT
unacknowledged edit versions may exist.

The stream is written *before* the authoritative ROOT record is published, so
recovery can always reconcile a dangling record against the tree version.
Acknowledgment is published atomically in its own file and is therefore
durable independently of the change log.
"""
import os
from pathlib import Path
import secrets
import struct
import threading

from ._tree import Corruption, IndexErrorBase, seal, unseal

MAGIC = b'DRS1'
HEADER = struct.Struct('<4sQQQ')              # magic, head, header_end, ack
HEADER_SIZE = HEADER.size + 4                 # plus CRC-32 trailer
RECORD_HEAD = struct.Struct('<QH')            # version, entry count
ENTRY = struct.Struct('<QBB4i4i')             # id, has_before, has_after, rects
BACKLOG_LIMIT = 16
MAX_OPS = 32
SUBSCRIBER_SIZE = 12                          # 8-byte version plus CRC-32


def _write_all(fd, data):
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if not written:
            raise OSError('short write')
        view = view[written:]


class ChangeStore:
    """Sealed header followed by fixed-width, version-ordered records."""

    def __init__(self, directory):
        self.directory = Path(directory)
        self.path = self.directory / 'CHANGES'
        self.subscriber_path = self.directory / 'SUBSCRIBER'
        self.enabled = False
        self.head = 0
        self.ack = 0
        self._index = []                      # (version, offset, size)
        self._blob = b''
        # The writer appends under the engine's write mutex while readers and
        # acknowledgments run under the engine's state condition; this lock
        # serializes all access to the stream's files and in-memory state.
        self._lock = threading.Lock()

    # ------------------------------------------------------------------ IO
    def _sync_dir(self):
        fd = os.open(self.directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def _publish(self, path, data):
        temporary = path.with_name(path.name + '.tmp.' + secrets.token_hex(8))
        with temporary.open('xb', buffering=0) as f:
            _write_all(f.fileno(), data)
            os.fsync(f.fileno())
        os.replace(temporary, path)
        self._sync_dir()

    def _publish_changes(self, blob):
        self._publish(self.path, blob)
        self._blob = blob

    def _write_ack(self, ack):
        self._publish(self.subscriber_path, seal(struct.pack('<Q', ack)))

    def _pack_header(self, head, body_len, ack):
        return seal(HEADER.pack(MAGIC, head, HEADER_SIZE + body_len, ack))

    def _rebuild(self, head, ack):
        """Rewrite the log, dropping every record at or below ``ack``."""
        body = bytearray()
        index = []
        for version, start, size in self._index:
            if version > ack:
                index.append((version, HEADER_SIZE + len(body), size))
                body += self._blob[start:start + size]
        blob = self._pack_header(head, len(body), ack) + bytes(body)
        self._publish_changes(blob)
        self._index = index
        self.head = head
        self.ack = ack

    # -------------------------------------------------------------- recovery
    def recover(self, tree_version):
        with self._lock:
            return self._recover_locked(tree_version)

    def _recover_locked(self, tree_version):
        if not self.path.exists():
            if self.subscriber_path.exists():
                raise Corruption('SUBSCRIBER present without CHANGES')
            self.enabled = False
            return
        self.enabled = True
        self._blob = blob = self.path.read_bytes()
        if len(blob) < HEADER_SIZE:
            raise Corruption('CHANGES: truncated header')
        magic, head, header_end, _header_ack = HEADER.unpack(
            unseal(blob[:HEADER_SIZE], HEADER_SIZE, 'CHANGES header'))
        if magic != MAGIC:
            raise Corruption('CHANGES: bad magic')
        index = []
        pos = HEADER_SIZE
        last_version = None
        while pos < len(blob):
            if len(blob) - pos < RECORD_HEAD.size:
                raise Corruption('CHANGES: torn record header')
            start = pos
            version, count = RECORD_HEAD.unpack_from(blob, pos)
            pos += RECORD_HEAD.size
            if not 0 <= count <= MAX_OPS:
                raise Corruption('CHANGES: invalid entry count')
            last_key = -1
            for _ in range(count):
                if len(blob) - pos < ENTRY.size:
                    raise Corruption('CHANGES: torn record entry')
                key, has_before, has_after, *rects = ENTRY.unpack_from(blob, pos)
                before = tuple(rects[:4])
                after = tuple(rects[4:])
                if has_before not in (0, 1) or has_after not in (0, 1) or not (has_before or has_after):
                    raise Corruption('CHANGES: invalid entry flags')
                if key >= 1 << 63 or key <= last_key:
                    raise Corruption('CHANGES: entries must be unique and sorted')
                for side, present in ((before, has_before), (after, has_after)):
                    if present and (any(not -(1 << 31) <= x < 1 << 31 for x in side)
                                    or side[0] > side[2] or side[1] > side[3]):
                        raise Corruption('CHANGES: invalid rectangle')
                last_key = key
                pos += ENTRY.size
            if last_version is not None and version != last_version + 1:
                raise Corruption('CHANGES: version sequence gap')
            index.append((version, start, pos - start))
            last_version = version
        if header_end != pos or header_end != len(blob):
            raise Corruption('CHANGES: header position disagrees with file')
        if (head, bool(index)) != ((index[-1][0] if index else head), bool(index)):
            raise Corruption('CHANGES: head disagrees with records')
        if head > tree_version:
            # The record's commit never published (crash before ROOT).
            if head != tree_version + 1 or not index or index[-1][0] != head:
                raise Corruption('CHANGES: unreconcilable future record')
            index.pop()
            head = tree_version
        elif head < tree_version:
            raise Corruption('CHANGES: stream behind authoritative tree')
        if self.subscriber_path.exists():
            raw = self.subscriber_path.read_bytes()
            (ack,) = struct.unpack('<Q', unseal(raw, SUBSCRIBER_SIZE, 'SUBSCRIBER'))
            if ack > head:
                raise Corruption('SUBSCRIBER: acknowledgment beyond stream head')
        else:
            ack = index[0][0] - 1 if index else head
        if index:
            if ack < index[0][0] - 1:
                raise Corruption('SUBSCRIBER: acknowledgment outside retained range')
        elif ack != head:
            raise Corruption('SUBSCRIBER: acknowledgment disagrees with empty stream')
        self.head, self.ack, self._index = head, ack, index
        if any(version <= ack for version, _, _ in index):
            # Crash between the durable ack and trimming the log.
            self._rebuild(head, ack)

    # ------------------------------------------------------------- operations
    def enable(self, version):
        with self._lock:
            return self._enable_locked(version)

    def _enable_locked(self, version):
        if self.enabled:
            return
        self._publish_changes(self._pack_header(version, 0, version))
        self._write_ack(version)
        self.enabled = True
        self.head = version
        self.ack = version
        self._index = []

    def append(self, version, entries):
        with self._lock:
            return self._append_locked(version, entries)

    def _append_locked(self, version, entries):
        """entries: iterable of (id, before rect|None, after rect|None)."""
        if not self.enabled:
            return
        entries = sorted(entries, key=lambda item: item[0])
        keys = [item[0] for item in entries]
        if len(keys) != len(set(keys)) or len(entries) > MAX_OPS:
            raise IndexErrorBase('invalid change record')
        record = RECORD_HEAD.pack(version, len(entries))
        for key, before, after in entries:
            if before is not None and after is not None and before == after:
                raise IndexErrorBase('net-unchanged entry must be omitted')
            record += ENTRY.pack(key, before is not None, after is not None,
                                 *(before or (0, 0, 0, 0)), *(after or (0, 0, 0, 0)))
        body = bytearray()
        index = []
        for old_version, start, size in self._index:
            index.append((old_version, HEADER_SIZE + len(body), size))
            body += self._blob[start:start + size]
        index.append((version, HEADER_SIZE + len(body), len(record)))
        body += record
        self._publish_changes(self._pack_header(version, len(body), self.ack) + bytes(body))
        self._index = index
        self.head = version

    def read(self, start, visible):
        with self._lock:
            return self._read_locked(start, visible)

    def _read_locked(self, start, visible):
        if not self.enabled:
            raise IndexErrorBase('subscription is not enabled', 'input')
        if type(start) is not int or start < 0:
            raise IndexErrorBase('invalid start version', 'input')
        if start <= self.ack:
            raise IndexErrorBase(
                f'version {start} already acknowledged; current acknowledgment is {self.ack}', 'expired')
        if start > visible:
            raise IndexErrorBase(f'version {start} is not committed yet', 'input')
        for version, offset, size in self._index:
            if version == start:
                return self._decode(self._blob[offset:offset + size])
        raise Corruption(f'CHANGES: retained record for version {start} missing')

    def _decode(self, raw):
        version, count = RECORD_HEAD.unpack_from(raw, 0)
        pos = RECORD_HEAD.size
        changes = []
        for _ in range(count):
            key, has_before, has_after, *rects = ENTRY.unpack_from(raw, pos)
            before = list(rects[:4]) if has_before else None
            after = list(rects[4:]) if has_after else None
            changes.append({'id': key, 'before': before, 'after': after})
            pos += ENTRY.size
        return version, changes

    def acknowledge(self, version, barrier=lambda *_: None):
        with self._lock:
            return self._acknowledge_locked(version, barrier)

    def _acknowledge_locked(self, version, barrier):
        if not self.enabled:
            raise IndexErrorBase('subscription is not enabled', 'input')
        if type(version) is not int or version < 0:
            raise IndexErrorBase('invalid acknowledgment version', 'input')
        if version <= self.ack:
            return self.ack
        if version > self.head:
            raise IndexErrorBase(
                f'cannot acknowledge {version}; committed head is {self.head}', 'conflict')
        barrier('ack_before_publish')
        self._write_ack(version)
        barrier('ack_after_publish')
        if any(seen <= version for seen, _, _ in self._index):
            self._rebuild(self.head, version)
        else:
            self.ack = version
        return version

    def backlog(self, visible):
        with self._lock:
            return visible - self.ack if self.enabled else 0

    def stream_bytes(self):
        with self._lock:
            total = self.path.stat().st_size if self.path.exists() else 0
            for temporary in self.directory.glob('CHANGES.tmp.*'):
                try:
                    total += temporary.stat().st_size
                except FileNotFoundError:
                    # The publisher may atomically replace the temp file concurrently.
                    pass
            return total

    def subscriber_bytes(self):
        with self._lock:
            total = self.subscriber_path.stat().st_size if self.subscriber_path.exists() else 0
            for temporary in self.directory.glob('SUBSCRIBER.tmp.*'):
                try:
                    total += temporary.stat().st_size
                except FileNotFoundError:
                    pass
            return total
