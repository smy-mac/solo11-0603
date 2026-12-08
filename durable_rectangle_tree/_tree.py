"""Immutable spatial nodes and a transaction-local copy-on-write tree."""
from dataclasses import dataclass
import struct
import zlib

PAGE = 4096
FANOUT = 16
MIN_FILL = 8
MAX_LEVEL = 6
MAX_OBJECTS = 8192
HEADER = struct.Struct('<4sQHH')
ITEM = struct.Struct('<Q4i')
CRC = struct.Struct('<I')


class IndexErrorBase(Exception):
    code = 'input'

    def __init__(self, message, code=None):
        super().__init__(message)
        if code is not None:
            self.code = code


class Corruption(IndexErrorBase):
    code = 'corruption'


def rectangle(value):
    if (type(value) not in (tuple, list) or len(value) != 4 or
            any(type(x) is not int or not -(1 << 31) <= x < 1 << 31 for x in value)
            or value[0] > value[2] or value[1] > value[3]):
        raise IndexErrorBase('expected ordered signed 32-bit rectangle')
    return tuple(value)


def overlaps(a, b):
    return a[0] <= b[2] and b[0] <= a[2] and a[1] <= b[3] and b[1] <= a[3]


def union(a, b):
    return min(a[0], b[0]), min(a[1], b[1]), max(a[2], b[2]), max(a[3], b[3])


def area(a):
    return (a[2] - a[0]) * (a[3] - a[1])


@dataclass(frozen=True)
class Node:
    level: int
    entries: tuple

    @property
    def bounds(self):
        result = self.entries[0][1]
        for _, rect in self.entries[1:]:
            result = union(result, rect)
        return result


def seal(data):
    return data + CRC.pack(zlib.crc32(data))


def unseal(data, size, label):
    if len(data) != size or zlib.crc32(data[:-4]) != CRC.unpack(data[-4:])[0]:
        raise Corruption(f'{label}: short read or checksum mismatch')
    return data[:-4]


def encode(page, node):
    data = HEADER.pack(b'DRT1', page, node.level, len(node.entries))
    data += b''.join(ITEM.pack(key, *rect) for key, rect in node.entries)
    return seal(data.ljust(PAGE - 4, b'\0'))


def decode(page, raw):
    label = f'page {page}'
    data = unseal(raw, PAGE, label)
    magic, actual, level, count = HEADER.unpack_from(data)
    if magic != b'DRT1' or actual != page or level > MAX_LEVEL or not 1 <= count <= FANOUT:
        raise Corruption(f'{label}: invalid header')
    entries = []
    for i in range(count):
        key, *rect = ITEM.unpack_from(data, HEADER.size + i * ITEM.size)
        if rect[0] > rect[2] or rect[1] > rect[3] or (level == 0 and key >= 1 << 63):
            raise Corruption(f'{label}: invalid entry')
        if level and not 0 < key < page:
            raise Corruption(f'{label}: child must precede parent')
        entries.append((key, tuple(rect)))
    return Node(level, tuple(entries))


class Edit:
    def __init__(self, read):
        self.read = read
        self.splits = 0
        self.condensed = 0

    def node(self, ref):
        return ref if isinstance(ref, Node) else self.read(ref)

    def insert(self, root, item):
        if not root:
            return Node(0, (item,))
        nodes = self._insert(root, item)
        if len(nodes) == 1:
            return nodes[0]
        return Node(nodes[0].level + 1, tuple((n, n.bounds) for n in nodes))

    def _insert(self, ref, item):
        node = self.node(ref)
        entries = list(node.entries)
        if node.level:
            def cost(i):
                rect = entries[i][1]
                return area(union(rect, item[1])) - area(rect), area(rect), i

            i = min(range(len(entries)), key=cost)
            children = self._insert(entries[i][0], item)
            entries[i:i + 1] = [(n, n.bounds) for n in children]
        else:
            entries.append(item)
        if len(entries) <= FANOUT:
            return [Node(node.level, tuple(entries))]
        self.splits += 1
        # Split on the axis with the widest spread of doubled centers.
        centers = [[r[i] + r[i + 2] for _, r in entries] for i in (0, 1)]
        axis = max(range(2), key=lambda i: max(centers[i]) - min(centers[i]))
        entries.sort(key=lambda e: (e[1][axis] + e[1][axis + 2], e[1]))
        return [Node(node.level, tuple(part)) for part in (entries[:MIN_FILL], entries[MIN_FILL:])]

    def delete(self, root, item):
        orphans = []
        result = self._delete(root, item, orphans, True)
        if result is None:
            raise Corruption('object lookup disagrees with tree')
        while result and result.level and len(result.entries) == 1:
            result = self.node(result.entries[0][0])
        for orphan in orphans:
            result = self.insert(result, orphan)
        return result

    def _leaves(self, ref):
        node = self.node(ref)
        if node.level:
            for child, _ in node.entries:
                yield from self._leaves(child)
        else:
            yield from node.entries

    def _delete(self, ref, item, orphans, is_root=False):
        node = self.node(ref)
        entries = list(node.entries)
        for i, (key, rect) in enumerate(entries):
            if node.level:
                if not overlaps(rect, item[1]):
                    continue
                child = self._delete(key, item, orphans)
                if child is None:
                    continue
                entries[i:i + 1] = [(child, child.bounds)] if child else []
            elif (key, rect) == item:
                del entries[i]
            else:
                continue
            updated = Node(node.level, tuple(entries))
            if not is_root and len(entries) < MIN_FILL:
                self.condensed += 1
                orphans.extend(self._leaves(updated))
                return 0
            return updated if entries else 0
        return None


def layout(root, first, read=None):
    """Allocate only final reachable new nodes, children before parents."""
    pages = []

    def visit(ref):
        if not ref or (isinstance(ref, int) and read is None):
            return ref
        node = read(ref) if isinstance(ref, int) else ref
        if node.level:
            node = Node(node.level, tuple((visit(key), rect) for key, rect in node.entries))
        key = first + len(pages)
        pages.append(encode(key, node))
        return key

    return visit(root), pages
