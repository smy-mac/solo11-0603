"""Online backup of one committed map version into a standalone directory.

The backup captures the root that was committed when the request started and
pins its source generation for the duration, so concurrent applies and the
generation switch of a later compaction cannot remove or mutate the pages the
snapshot reads. The captured logical tree is rewritten as a compact checkpoint
in a private staging directory (the same DRC1 format produced by ``compact``),
durable files and the authoritative ROOT are fsynced, and only then is the
staging directory atomically renamed onto the caller-supplied destination.
The destination path therefore never exists before a successful publication
and a killed process can never leave a half-published finished directory at
that path.
"""
import os
from pathlib import Path
import secrets
import shutil

from ._disk import Disk, FRAME_SIZE, Root
from ._tree import IndexErrorBase, layout

STAGING_PREFIX = '.drt-backup-staging-'


def fsync_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def regular_bytes(directory):
    total = 0
    with os.scandir(directory) as entries:
        for entry in entries:
            try:
                if entry.is_file(follow_symlinks=False):
                    total += entry.stat(follow_symlinks=False).st_size
            except FileNotFoundError:
                # A peer may have just published or removed the entry.
                continue
    return total


def backup_directory(index, destination, barrier):
    """Write a version-consistent backup of ``index`` into ``destination``.

    ``destination`` must not exist. Returns the response fields, including the
    backed-up logical ``version``. Raises IndexErrorBase/OSError on failure;
    the source index is never modified by a backup.
    """
    if type(destination) is not str and not isinstance(destination, os.PathLike):
        raise IndexErrorBase('backup destination must be a directory path', 'input')
    dest = Path(destination)
    if os.path.lexists(dest):
        raise IndexErrorBase('backup destination already exists', 'input')

    with index._state:
        index._ready()
        root = index._root
        # Keep the source generation's files alive until the snapshot has been
        # built and published; mirrors the pin held by open views.
        index._pins[root.generation] += 1

    staging = None
    staging_disk = None
    try:
        parent = dest.parent
        parent.mkdir(parents=True, exist_ok=True)
        if os.path.lexists(dest):
            raise IndexErrorBase('backup destination already exists', 'input')

        staging = parent / f'{STAGING_PREFIX}{os.getpid()}-{secrets.token_hex(8)}'
        staging.mkdir(mode=0o700)
        staging_disk = Disk(staging)

        source = index._disk
        with source.path('pages', root.generation).open('rb') as src_file:
            page, pages = layout(
                root.page, 1,
                lambda key: source.read(src_file.fileno(), key, root.pages))

        # A fresh checkpoint at the captured logical version. The checkpoint
        # frame binds before == after == root.version and a zero previous
        # page range, exactly like Index.compact's checkpoint root.
        checkpoint = Root(root.generation, root.version, page, len(pages),
                          FRAME_SIZE, root.count, root.height)
        checkpoint_previous = Root(root.generation, root.version, 0, 0, 0,
                                   root.count, root.height)
        staging_disk.prepare(checkpoint, checkpoint_previous, pages, True, barrier)

        # Private instrumentation seam: all backup data is durable in the
        # staging area, while the caller-named destination is still absent.
        barrier('backup_data')

        staging_disk.publish(checkpoint)

        # Publish the finished directory atomically inside its parent. From
        # this point the destination is a complete, independently openable
        # backup even if the caller is killed before the response is sent.
        os.close(staging_disk.dir_fd)
        staging_disk = None
        os.rename(staging, dest)
        staging = None
        fsync_directory(parent)

        barrier('backup_published')

        return {'version': root.version, 'generation': root.generation,
                'dir': str(dest), 'objects': root.count,
                'pages': checkpoint.pages, 'backup_bytes': regular_bytes(dest)}
    except BaseException:
        if staging_disk is not None:
            try:
                os.close(staging_disk.dir_fd)
            except OSError:
                pass
        if staging is not None:
            # Our own unpublished staging garbage must not be mistaken for a
            # finished backup; the caller destination was never created.
            shutil.rmtree(staging, ignore_errors=True)
        raise
    finally:
        with index._state:
            index._unpin(root)
