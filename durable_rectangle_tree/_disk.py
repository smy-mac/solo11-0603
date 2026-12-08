"""Append-only generations and the authoritative, checksummed root record."""
from dataclasses import dataclass
import os
from pathlib import Path
import re
import stat
import struct

from ._tree import Corruption, IndexErrorBase, MAX_OBJECTS, MIN_FILL, PAGE, decode, seal, unseal

TOTAL = 128 << 20
WRITE_LIMIT = 64 << 20
MAX_FILES = 64
ROOT = struct.Struct('<4s7Q')
FRAME = struct.Struct('<4s7Q')
FRAME_SIZE = FRAME.size + 4
# Idempotency records: one fixed-length, checksummed line per identified commit.
REQUEST_NAME = 'requests'
REQUEST_PENDING = 'requests.pending'
REQUEST_KEEP = 48
REQUEST_LIMIT = 64
REQUEST_RECORD = struct.Struct('<QQQ64s32s')
REQUEST_RECORD_SIZE = REQUEST_RECORD.size + 4
MANAGED = re.compile(r'(?:pages|wal)\.[1-9][0-9]{0,19}\Z')
SPECIAL = frozenset(('ROOT', 'ROOT.pending', 'LOCK', REQUEST_NAME, REQUEST_PENDING))


@dataclass(frozen=True)
class Root:
    generation: int
    version: int
    page: int
    pages: int
    wal: int
    count: int
    height: int

    def encode(self):
        return seal(ROOT.pack(b'DRR1', self.generation, self.version, self.page,
                              self.pages, self.wal, self.count, self.height))


@dataclass(frozen=True)
class RequestRecord:
    """Durable idempotency outcome, scoped to one directory and expected version."""
    expected_version: int
    version: int
    generation: int
    request_id: bytes
    digest: bytes

    def encode(self):
        return seal(REQUEST_RECORD.pack(self.expected_version, self.version, self.generation,
                                        self.request_id, self.digest))

    @staticmethod
    def decode(raw):
        label = 'requests record'
        data = unseal(raw, REQUEST_RECORD_SIZE, label)
        expected, version, generation, request_id, digest = REQUEST_RECORD.unpack(data)
        request_id = request_id.rstrip(b'\0')
        if not request_id:
            raise Corruption(f'{label}: empty request identifier')
        return RequestRecord(expected, version, generation, request_id, digest)


def write_all(fd, data):
    pending = memoryview(data)
    while pending:
        size = os.write(fd, pending)
        if not size:
            raise OSError('short write')
        pending = pending[size:]


class Disk:
    def __init__(self, directory):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.dir_fd = os.open(self.directory, os.O_RDONLY | os.O_DIRECTORY)

    def path(self, kind, generation):
        return self.directory / f'{kind}.{generation}'

    def files(self):
        result = {}
        with os.scandir(self.directory) as entries:
            for entry in entries:
                if entry.name in SPECIAL or MANAGED.fullmatch(entry.name):
                    try:
                        info = entry.stat(follow_symlinks=False)
                    except FileNotFoundError:
                        # ROOT.pending may have just been atomically published.
                        continue
                    if not stat.S_ISREG(info.st_mode):
                        raise Corruption(f'{entry.name}: expected regular file')
                    result[entry.name] = info.st_size
                    if len(result) > MAX_FILES:
                        raise IndexErrorBase('managed file count exceeds quota', 'capacity')
        if sum(result.values()) > TOTAL:
            raise IndexErrorBase('managed bytes exceed quota', 'capacity')
        return result

    def preflight(self, extra, files, limit):
        sizes = self.files()
        if sum(sizes.values()) + extra + ROOT.size + 4 > limit or len(sizes) + files + 1 > MAX_FILES:
            raise IndexErrorBase('insufficient managed space', 'capacity')

    def read(self, fd, page, ceiling):
        if not 0 < page <= ceiling:
            raise Corruption(f'page {page}: outside committed range')
        return decode(page, os.pread(fd, PAGE, (page - 1) * PAGE))

    def publish(self, root):
        with (self.directory / 'ROOT.pending').open('xb', buffering=0) as f:
            write_all(f.fileno(), root.encode())
            os.fsync(f.fileno())
        os.replace(self.directory / 'ROOT.pending', self.directory / 'ROOT')
        os.fsync(self.dir_fd)

    def append_request(self, record):
        """Durably append an identified outcome before the matching ROOT is published."""
        with (self.directory / REQUEST_NAME).open('ab', buffering=0) as f:
            write_all(f.fileno(), record.encode())
            os.fsync(f.fileno())

    def rewrite_requests(self, records):
        """Atomically replace the request log; used to bound the retained history."""
        pending = self.directory / REQUEST_PENDING
        with pending.open('wb', buffering=0) as f:
            for record in records:
                write_all(f.fileno(), record.encode())
            os.fsync(f.fileno())
        os.replace(pending, self.directory / REQUEST_NAME)
        os.fsync(self.dir_fd)

    def load_requests(self, root_version):
        """Recover identified outcomes. A record is trustworthy when its result
        version is part of the authoritative logical history (at most root_version).
        Records above the root version belong to a commit whose ROOT publication did
        not survive (including the tail of an append or a whole rewritten log) and
        are dropped wherever they appear, so the batch can be replayed once. Among
        the retained records, versions must be strictly increasing with each
        expected version equal to the previous result version. The retained window
        always covers the most recent REQUEST_KEEP committed logical versions."""
        path = self.directory / REQUEST_NAME
        pending = self.directory / REQUEST_PENDING
        if pending.exists():
            pending.unlink()
            os.fsync(self.dir_fd)
        if not path.exists():
            return []
        raw = path.read_bytes()
        usable = len(raw) - len(raw) % REQUEST_RECORD_SIZE
        records = []
        dropped = len(raw) != usable
        last_version = None
        for offset in range(0, usable, REQUEST_RECORD_SIZE):
            record = RequestRecord.decode(raw[offset:offset + REQUEST_RECORD_SIZE])
            if record.version > root_version:
                # Outcome of a commit killed before its ROOT was published. The
                # fsync ordering guarantees every record at or below the root
                # version is authoritative; this one is discarded and replayed.
                dropped = True
                continue
            if (record.expected_version != record.version - 1 or
                    (last_version is not None and record.version <= last_version)):
                raise Corruption(f'requests record at {offset}: invalid outcome history')
            records.append(record)
            last_version = record.version
        retained = records[-REQUEST_KEEP:]
        if dropped or len(retained) != len(records):
            self.rewrite_requests(retained)
        return retained

    def prepare(self, root, previous, pages, checkpoint, barrier):
        frame = seal(FRAME.pack(b'DRC1' if checkpoint else b'DRW1', root.generation,
                                previous.version, root.version, previous.page, root.page,
                                previous.pages, root.pages))
        mode = 'xb' if checkpoint else 'ab'
        with self.path('wal', root.generation).open(mode, buffering=0) as wal:
            write_all(wal.fileno(), frame)
            os.fsync(wal.fileno())
        with self.path('pages', root.generation).open(mode, buffering=0) as data:
            if pages:
                write_all(data.fileno(), pages[0][:PAGE // 2])
                if not checkpoint:
                    barrier('apply_partial_page')
                write_all(data.fileno(), pages[0][PAGE // 2:])
                for raw in pages[1:]:
                    write_all(data.fileno(), raw)
            os.fsync(data.fileno())

    def recover(self):
        files = self.files()
        if (self.directory / REQUEST_PENDING).exists():
            (self.directory / REQUEST_PENDING).unlink()
            os.fsync(self.dir_fd)
        if 'ROOT' not in files:
            if files.keys() - {'LOCK', REQUEST_NAME}:
                raise Corruption('ROOT missing with managed data present')
            empty = Root(1, 0, 0, 0, 0, 0, 0)
            root = Root(1, 0, 0, 0, FRAME_SIZE, 0, 0)
            self.prepare(root, empty, [], True, lambda _: None)
            self.publish(root)
            if REQUEST_NAME in files:
                (self.directory / REQUEST_NAME).unlink()
                os.fsync(self.dir_fd)
            return root, {}, []
        with (self.directory / 'ROOT').open('rb') as f:
            magic, *fields = ROOT.unpack(unseal(f.read(ROOT.size + 5), ROOT.size + 4, 'ROOT'))
        root = Root(*fields)
        if (magic != b'DRR1' or not root.generation or root.count > MAX_OBJECTS or
                root.wal < FRAME_SIZE or root.wal % FRAME_SIZE):
            raise Corruption('ROOT: invalid metadata')
        boundaries = {f'wal.{root.generation}': root.wal,
                      f'pages.{root.generation}': root.pages * PAGE}
        for name, end in boundaries.items():
            if name not in files or files[name] < end:
                raise Corruption(f'{name}: missing or shorter than committed boundary')
        with (self.directory / f'wal.{root.generation}').open('rb') as wal, \
                self.path('pages', root.generation).open('rb') as data:
            self.validate_chain(wal, data.fileno(), root)
            objects = self.validate_tree(data.fileno(), root)
        for name, end in boundaries.items():
            if files[name] != end:
                with (self.directory / name).open('r+b') as f:
                    f.truncate(end)
                    os.fsync(f.fileno())
        self.remove(files.keys() - boundaries.keys() -
                    {'ROOT', 'LOCK', REQUEST_NAME, REQUEST_PENDING})
        requests = self.load_requests(root.version)
        return root, objects, requests

    def validate_chain(self, wal, fd, root):
        last_version = last_page = last_end = 0
        for offset in range(0, root.wal, FRAME_SIZE):
            label = f'wal.{root.generation} offset {offset}'
            magic, generation, before, after, old, new, start, end = FRAME.unpack(
                unseal(wal.read(FRAME_SIZE), FRAME_SIZE, label))
            checkpoint = offset == 0
            if (generation != root.generation or old != last_page or start != last_end or
                    not start <= end <= root.pages or not (new == 0 or start < new <= end) or
                    new != (end if end > start else 0) or
                    (checkpoint and (magic != b'DRC1' or before != after)) or
                    (not checkpoint and (magic != b'DRW1' or before != last_version or after != before + 1))):
                raise Corruption(f'{label}: invalid frame chain')
            for page in range(start + 1, end + 1):
                self.read(fd, page, end)
            last_version, last_page, last_end = after, new, end
        if (last_version, last_page, last_end) != (root.version, root.page, root.pages):
            raise Corruption('WAL does not match ROOT')

    def validate_tree(self, fd, root):
        pages = set()
        objects = {}

        def visit(page, level, first=False):
            if page in pages or len(pages) >= MAX_OBJECTS * 2:
                raise Corruption(f'page {page}: duplicate reference or tree too large')
            pages.add(page)
            node = self.read(fd, page, root.pages)
            minimum = (2 if level else 1) if first else MIN_FILL
            if node.level != level or len(node.entries) < minimum:
                raise Corruption(f'page {page}: invalid level or occupancy')
            for key, rect in node.entries:
                if level:
                    if visit(key, level - 1) != rect:
                        raise Corruption(f'page {page}: inexact child {key} bounds')
                else:
                    if key in objects or len(objects) >= MAX_OBJECTS:
                        raise Corruption(f'page {page}: duplicate ID or object limit exceeded')
                    objects[key] = rect
            return node.bounds

        if root.page:
            if not 1 <= root.height <= 7:
                raise Corruption('ROOT: invalid height')
            visit(root.page, root.height - 1, True)
        elif root.height:
            raise Corruption('ROOT: height without page')
        if len(objects) != root.count:
            raise Corruption('ROOT: object count mismatch')
        return objects

    def remove(self, names):
        if names:
            for name in sorted(names):
                try:
                    (self.directory / name).unlink()
                except FileNotFoundError:
                    # Another recovery or reclamation path removed it first.
                    continue
            os.fsync(self.dir_fd)
