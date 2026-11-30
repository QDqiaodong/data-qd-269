"""Shared/exclusive byte-range locks for clients of one file coordinator."""

import json
import os
from dataclasses import dataclass
from pathlib import Path
from threading import Lock


class LockUnavailable(RuntimeError):
    pass


class BackupSpaceUnavailable(RuntimeError):
    pass


BLOCK_SIZE = 4096
MAX_FILE_BLOCKS = 131072
MAX_RETENTION_BLOCKS = 4096
MAX_OPEN_BACKUPS = 8
MAX_SEGMENTS = 64
MAX_BATCH_BLOCKS = 64
MAX_BACKUP_STEP_BLOCKS = 16

BEFORE_COMMIT = 'before_commit'
AFTER_COMMIT = 'after_commit'


@dataclass(frozen=True, eq=False)
class Ticket:
    start: int
    stop: int
    exclusive: bool

    def conflicts(self, other):
        return (self.exclusive or other.exclusive) and self.start < other.stop and other.start < self.stop


def _fsync_dir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _write_atomic(path, payload):
    tmp = path.with_name(path.name + '.tmp')
    with tmp.open('wb') as file:
        file.write(payload)
        file.flush()
        os.fsync(file.fileno())
    os.replace(tmp, path)
    _fsync_dir(path.parent)


class RangeFile:
    def __init__(self, path, backup_dir=None, *, block_size=BLOCK_SIZE,
                 retention_blocks=None, write_checkpoint=None):
        self._path = Path(path)
        self._size = self._path.stat().st_size
        self._guard = Lock()
        self._pending = []
        self._active = set()
        self._managed = backup_dir is not None
        if not self._managed:
            if block_size != BLOCK_SIZE or retention_blocks is not None or write_checkpoint is not None:
                raise ValueError('managed options require backup_dir')
            return
        if block_size != BLOCK_SIZE:
            raise ValueError('managed mode uses 4096-byte blocks')
        if type(retention_blocks) is not int or not 0 <= retention_blocks <= MAX_RETENTION_BLOCKS:
            raise ValueError('retention_blocks must be an int in [0, 4096]')
        if self._size % BLOCK_SIZE or not 1 <= self._size // BLOCK_SIZE <= MAX_FILE_BLOCKS:
            raise ValueError('managed files hold 1..131072 complete 4096-byte blocks')
        if write_checkpoint is not None and not callable(write_checkpoint):
            raise ValueError('write_checkpoint must be callable')
        self._retention_limit = retention_blocks
        self._write_checkpoint = write_checkpoint
        self._blocks = self._size // BLOCK_SIZE
        self._dir = Path(backup_dir)
        self._dir.mkdir(parents=True, exist_ok=True)
        (self._dir / 'retention').mkdir(exist_ok=True)
        self._load_meta()
        self._load_state()
        self._recover()
        self._gc_retention()

    # --- ticket protocol -------------------------------------------------

    def request(self, start, stop, *, exclusive=False):
        if (type(start) is not int or type(stop) is not int or not 0 <= start < stop <= self._size
                or type(exclusive) is not bool):
            raise ValueError('expected a nonempty in-bounds interval and Boolean mode')
        ticket = Ticket(start, stop, exclusive)
        with self._guard:
            self._pending.append(ticket)
            self._grant()
        return ticket

    def _grant(self):
        waiting = []
        for ticket in self._pending:
            if any(ticket.conflicts(other) for other in self._active) or any(ticket.conflicts(other) for other in waiting):
                waiting.append(ticket)
            else:
                self._active.add(ticket)
        self._pending = waiting

    def granted(self, ticket):
        with self._guard:
            return ticket in self._active

    def release(self, ticket):
        """Release an active ticket or cancel a queued request."""
        with self._guard:
            if ticket in self._active:
                self._active.remove(ticket)
            elif ticket in self._pending:
                self._pending.remove(ticket)
            else:
                raise LockUnavailable('ticket does not belong to an active or waiting request')
            self._grant()

    def _check_active(self, ticket, *, write=False):
        if ticket not in self._active or (write and not ticket.exclusive):
            raise LockUnavailable('active ticket with compatible mode required')

    # --- live I/O --------------------------------------------------------

    def read(self, ticket):
        with self._guard:
            self._check_active(ticket)
            if self._managed:
                self._recover()
            with self._path.open('rb') as file:
                file.seek(ticket.start)
                payload = file.read(ticket.stop - ticket.start)
            if len(payload) != ticket.stop - ticket.start:
                raise IOError('backing file was truncated')
            return payload

    def write(self, ticket, payload):
        with self._guard:
            self._check_active(ticket, write=True)
            if not isinstance(payload, bytes) or len(payload) != ticket.stop - ticket.start:
                raise ValueError('payload must cover exactly the locked interval')
            if not self._managed:
                with self._path.open('r+b') as file:
                    file.seek(ticket.start)
                    file.write(payload)
                return
            self._managed_write(((ticket.start, payload),))

    def writev(self, ticket, segments):
        """Commit a batch of scattered (offset, bytes) writes under one exclusive ticket."""
        with self._guard:
            if not self._managed:
                raise ValueError('writev requires managed mode')
            self._check_active(ticket, write=True)
            self._managed_write(self._validate_segments(ticket, segments))

    def _validate_segments(self, ticket, segments):
        if isinstance(segments, (bytes, str)):
            raise ValueError('segments must be a sequence of (offset, bytes) pairs')
        try:
            items = list(segments)
        except TypeError:
            raise ValueError('segments must be a sequence of (offset, bytes) pairs') from None
        if not 1 <= len(items) <= MAX_SEGMENTS:
            raise ValueError('expected 1..64 segments')
        normalized = []
        for item in items:
            try:
                offset, data = item
            except (TypeError, ValueError):
                raise ValueError('each segment must be an (offset, bytes) pair') from None
            if type(offset) is not int or not isinstance(data, bytes) or not data:
                raise ValueError('each segment needs an int offset and nonempty bytes')
            if offset < ticket.start or offset + len(data) > ticket.stop:
                raise ValueError('segment escapes the ticket interval')
            normalized.append((offset, data))
        normalized.sort(key=lambda segment: segment[0])
        blocks = set()
        previous_end = None
        for offset, data in normalized:
            if previous_end is not None and offset < previous_end:
                raise ValueError('segments must not overlap')
            previous_end = offset + len(data)
            blocks.update(range(offset // BLOCK_SIZE, (offset + len(data) - 1) // BLOCK_SIZE + 1))
        if len(blocks) > MAX_BATCH_BLOCKS:
            raise ValueError('a batch may touch at most 64 blocks')
        return normalized

    # --- managed writes --------------------------------------------------

    def _managed_write(self, segments):
        self._recover()
        touched = sorted({block for offset, data in segments
                          for block in range(offset // BLOCK_SIZE, (offset + len(data) - 1) // BLOCK_SIZE + 1)})
        if len(touched) > MAX_BATCH_BLOCKS:
            raise ValueError('a batch may touch at most 64 blocks')
        old_images = {}
        with self._path.open('rb') as file:
            for block in touched:
                file.seek(block * BLOCK_SIZE)
                old_images[block] = file.read(BLOCK_SIZE)
        images = {block: bytearray(old_images[block]) for block in touched}
        for offset, data in segments:
            end = offset + len(data)
            pos = offset
            while pos < end:
                block = pos // BLOCK_SIZE
                base = block * BLOCK_SIZE
                count = min(end - pos, BLOCK_SIZE - (pos - base))
                images[block][pos - base:pos - base + count] = data[pos - offset:pos - offset + count]
                pos += count
        changed = {block: bytes(images[block]) for block in touched if bytes(images[block]) != old_images[block]}
        if not changed:
            return
        additions = []
        for block in sorted(changed):
            version = self._block_version.get(block, 0)
            needers = sorted(bid for bid, backup in self._backups.items()
                             if backup['start'] <= block * BLOCK_SIZE < backup['stop']
                             and block * BLOCK_SIZE >= backup['pos']
                             and backup['snapshot'].get(block, 0) == version)
            if needers:
                additions.append({'block': block, 'version': version, 'needers': needers})
        if len(self._retention) + len(additions) > self._retention_limit:
            raise BackupSpaceUnavailable('retention space exhausted; confirm or close backups to free slots')
        payload_dir = self._dir / 'wal_payload'
        payload_dir.mkdir(exist_ok=True)
        for addition in additions:
            self._write_block(self._retention_path(addition['block'], addition['version']),
                              old_images[addition['block']])
        for block, image in changed.items():
            self._write_block(payload_dir / f'{block}.bin', image)
        self._write_wal(False, additions, changed)
        self._checkpoint(BEFORE_COMMIT)
        self._write_wal(True, additions, changed)
        self._checkpoint(AFTER_COMMIT)
        with self._path.open('r+b') as file:
            for block, image in changed.items():
                file.seek(block * BLOCK_SIZE)
                file.write(image)
            file.flush()
            os.fsync(file.fileno())
        for addition in additions:
            self._retention.setdefault((addition['block'], addition['version']), set()).update(addition['needers'])
        for block in changed:
            self._block_version[block] = self._block_version.get(block, 0) + 1
        self._save_state()
        self._cleanup_wal()

    def _checkpoint(self, phase):
        if self._write_checkpoint is not None:
            self._write_checkpoint(phase)

    @staticmethod
    def _write_block(path, data):
        with path.open('wb') as file:
            file.write(data)
            file.flush()
            os.fsync(file.fileno())

    def _write_wal(self, committed, additions, changed):
        wal = {'committed': committed,
               'additions': additions,
               'changed': {str(block): self._block_version.get(block, 0) + 1 for block in changed},
               'payload': sorted(changed)}
        _write_atomic(self._dir / 'wal.json', json.dumps(wal).encode())

    # --- backup operations -----------------------------------------------

    def begin_backup(self, backup_id, start, stop):
        """Pin the committed bytes of the half-open block-aligned interval for a new backup."""
        with self._guard:
            self._require_managed()
            self._recover()
            if type(backup_id) is not str or not 1 <= len(backup_id) <= 64 or not backup_id.isascii():
                raise ValueError('backup_id must be a nonempty ASCII string of at most 64 characters')
            if backup_id in self._backups:
                raise ValueError(f'backup {backup_id!r} already exists')
            if len(self._backups) >= MAX_OPEN_BACKUPS:
                raise ValueError('at most 8 backups may be open at once')
            if (type(start) is not int or type(stop) is not int
                    or start % BLOCK_SIZE or stop % BLOCK_SIZE
                    or not 0 <= start < stop <= self._size):
                raise ValueError('expected a nonempty block-aligned in-bounds interval')
            snapshot = {}
            for block in range(start // BLOCK_SIZE, stop // BLOCK_SIZE):
                version = self._block_version.get(block, 0)
                if version:
                    snapshot[block] = version
            self._backups[backup_id] = {'start': start, 'stop': stop, 'pos': start, 'snapshot': snapshot}
            self._save_state()

    def read_backup(self, backup_id, max_blocks):
        """Return (start_offset, bytes) for up to max_blocks blocks from the confirmed position."""
        with self._guard:
            self._require_managed()
            backup = self._backups.get(backup_id)
            if backup is None:
                raise KeyError(backup_id)
            if type(max_blocks) is not int or not 1 <= max_blocks <= MAX_BACKUP_STEP_BLOCKS:
                raise ValueError('max_blocks must be an int in [1, 16]')
            pos = backup['pos']
            if pos >= backup['stop']:
                return (backup['stop'], b'')
            count = min(max_blocks, (backup['stop'] - pos) // BLOCK_SIZE)
            payload = bytearray()
            with self._path.open('rb') as file:
                for index in range(count):
                    block = pos // BLOCK_SIZE + index
                    key = (block, backup['snapshot'].get(block, 0))
                    if key in self._retention:
                        payload += self._retention_path(*key).read_bytes()
                    else:
                        file.seek(block * BLOCK_SIZE)
                        payload += file.read(BLOCK_SIZE)
            return (pos, bytes(payload))

    def confirm_backup(self, backup_id, next_offset):
        """Persistently advance the confirmed position to the next block boundary."""
        with self._guard:
            self._require_managed()
            backup = self._backups.get(backup_id)
            if backup is None:
                raise KeyError(backup_id)
            if type(next_offset) is not int or next_offset % BLOCK_SIZE:
                raise ValueError('next_offset must be a block-aligned int')
            pos = backup['pos']
            if next_offset == pos:
                return
            if next_offset < pos or next_offset > backup['stop']:
                raise ValueError('next_offset must move forward and stay within the backup interval')
            if (next_offset - pos) // BLOCK_SIZE > MAX_BACKUP_STEP_BLOCKS:
                raise ValueError('a confirm may advance at most 16 blocks')
            freed = []
            for block in range(pos // BLOCK_SIZE, next_offset // BLOCK_SIZE):
                self._release_need(backup, backup_id, block, freed)
            backup['pos'] = next_offset
            self._save_state()
            self._unlink_retained(freed)

    def close_backup(self, backup_id):
        """Finish or abandon a backup and release its remaining retention needs."""
        with self._guard:
            self._require_managed()
            backup = self._backups.get(backup_id)
            if backup is None:
                raise KeyError(backup_id)
            freed = []
            for block in range(backup['pos'] // BLOCK_SIZE, backup['stop'] // BLOCK_SIZE):
                self._release_need(backup, backup_id, block, freed)
            del self._backups[backup_id]
            self._save_state()
            self._unlink_retained(freed)

    def _release_need(self, backup, backup_id, block, freed):
        key = (block, backup['snapshot'].get(block, 0))
        needers = self._retention.get(key)
        if needers is not None:
            needers.discard(backup_id)
            if not needers:
                del self._retention[key]
                freed.append(key)

    def _unlink_retained(self, freed):
        if not freed:
            return
        for block, version in freed:
            self._retention_path(block, version).unlink(missing_ok=True)
        _fsync_dir(self._dir / 'retention')

    def _require_managed(self):
        if not self._managed:
            raise ValueError('backup operations require managed mode')

    def _retention_path(self, block, version):
        return self._dir / 'retention' / f'{block}_{version}.bin'

    # --- persistence -----------------------------------------------------

    def _load_meta(self):
        meta = {'format': 1, 'block_size': BLOCK_SIZE, 'blocks': self._blocks,
                'retention_blocks': self._retention_limit}
        meta_path = self._dir / 'meta.json'
        if meta_path.exists():
            if json.loads(meta_path.read_bytes()) != meta:
                raise ValueError('backup directory serves a different file or configuration')
        else:
            _write_atomic(meta_path, json.dumps(meta).encode())

    def _load_state(self):
        self._block_version = {}
        self._backups = {}
        self._retention = {}
        state_path = self._dir / 'state.json'
        if not state_path.exists():
            return
        state = json.loads(state_path.read_bytes())
        self._block_version = {int(block): version for block, version in state['block_version'].items()}
        self._backups = {
            bid: {'start': entry['start'], 'stop': entry['stop'], 'pos': entry['pos'],
                  'snapshot': {int(block): version for block, version in entry['snapshot'].items()}}
            for bid, entry in state['backups'].items()}
        for key, needers in state['retention'].items():
            block, version = key.split('_')
            self._retention[(int(block), int(version))] = set(needers)

    def _save_state(self):
        state = {
            'block_version': {str(block): version for block, version in sorted(self._block_version.items())},
            'backups': {bid: {'start': backup['start'], 'stop': backup['stop'], 'pos': backup['pos'],
                              'snapshot': {str(block): version for block, version in sorted(backup['snapshot'].items())}}
                        for bid, backup in sorted(self._backups.items())},
            'retention': {f'{block}_{version}': sorted(needers)
                          for (block, version), needers in sorted(self._retention.items())},
        }
        _write_atomic(self._dir / 'state.json', json.dumps(state).encode())

    def _recover(self):
        wal_path = self._dir / 'wal.json'
        if not wal_path.exists():
            return
        wal = json.loads(wal_path.read_bytes())
        if wal['committed']:
            payload_dir = self._dir / 'wal_payload'
            with self._path.open('r+b') as file:
                for block in wal['payload']:
                    file.seek(block * BLOCK_SIZE)
                    file.write((payload_dir / f'{block}.bin').read_bytes())
                file.flush()
                os.fsync(file.fileno())
            for addition in wal['additions']:
                self._retention.setdefault((addition['block'], addition['version']), set()).update(addition['needers'])
            for block, version in wal['changed'].items():
                self._block_version[int(block)] = version
            self._save_state()
        else:
            for addition in wal['additions']:
                self._retention_path(addition['block'], addition['version']).unlink(missing_ok=True)
        self._cleanup_wal()

    def _cleanup_wal(self):
        (self._dir / 'wal.json').unlink(missing_ok=True)
        payload_dir = self._dir / 'wal_payload'
        if payload_dir.exists():
            for file in payload_dir.iterdir():
                file.unlink()
            payload_dir.rmdir()
        _fsync_dir(self._dir)

    def _gc_retention(self):
        keep = {f'{block}_{version}.bin' for block, version in self._retention}
        removed = False
        for file in (self._dir / 'retention').iterdir():
            if file.name not in keep:
                file.unlink()
                removed = True
        if removed:
            _fsync_dir(self._dir / 'retention')
