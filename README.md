# Byte-range locking for local storage clients

`RangeFile` coordinates storage clients accessing one existing, fixed-size file through one instance. `request(start, stop, exclusive=False)` issues an opaque ticket for a half-open interval. Shared readers may overlap. An exclusive writer conflicts with every overlapping ticket, and a waiting writer blocks later incompatible requests. Disjoint requests can progress. Poll `granted` for eligibility, use `read` or `write` for the locked range, then `release` to unlock or cancel a waiting request.

Writes cover exactly their requested bytes. I/O and ticket state changes are serialized within one coordinator; the protocol assumes all file writes go through that coordinator. Tickets are local to an instance. The demo uses a self-made eight-byte temporary file.

Python 3.9+ using the standard library. Run locally with:

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -m unittest -v
.venv/bin/python demo.py
```

```text
Writer waits: True
File: b'ABCD1234'
```

## Managed online backup with bounded retention

`RangeFile(path, backup_dir=dir, retention_blocks=n)` opens an existing file of 1..131072 complete 4096-byte blocks in managed mode and keeps backup state in a caller-provided persistent directory (one directory serves one fixed-size file; reopen with the same file, directory, and configuration). Tickets, waiting, and cancellation behave as above, and `write` still covers its ticket but may touch at most 64 blocks. `writev(ticket, segments)` commits 1..64 disjoint `(offset, bytes)` segments touching at most 64 blocks atomically under one active exclusive ticket.

`begin_backup(backup_id, start, stop)` pins the committed bytes of a block-aligned interval for up to 8 concurrent backups without copying them. `read_backup(backup_id, max_blocks)` returns `(start_offset, bytes)` for 1..16 blocks from the confirmed position without moving it, always serving the pinned version; `confirm_backup(backup_id, next_offset)` durably advances the position (up to 16 blocks per call); `close_backup(backup_id)` releases the rest. Unknown or closed ids raise `KeyError`.

A live write whose batch would need more than `retention_blocks` old block versions raises `BackupSpaceUnavailable` before touching anything; the ticket stays active and the same batch can be retried once confirms or closes free slots. Each old block version costs one slot no matter how many backups share it. An optional `write_checkpoint` callback fires once with `before_commit` (recovery state staged, commit not yet decided) and once with `after_commit` (commit persisted); a process exiting at `before_commit` is rolled back on reopen, one exiting at `after_commit` is rolled forward, and confirmed backup progress survives both. One in-flight batch stages at most 128 blocks of payload, reclaimed on return or recovery.

```python
"""Minimal managed-backup demo: retry after a confirm frees space, resume after reopen."""

from pathlib import Path
from tempfile import TemporaryDirectory

from range_lock import BackupSpaceUnavailable, RangeFile

with TemporaryDirectory() as tmp:
    path = Path(tmp) / 'data'
    backup_dir = Path(tmp) / 'backup'
    path.write_bytes(b'a' * 4096 + b'b' * 4096)

    file = RangeFile(path, backup_dir=backup_dir, retention_blocks=1)
    file.begin_backup('A', 0, 8192)

    ticket = file.request(0, 8192, exclusive=True)
    batch = [(0, b'A' * 4096), (4096, b'B' * 4096)]
    try:
        file.writev(ticket, batch)  # needs 2 old versions, only 1 slot
    except BackupSpaceUnavailable:
        print('Full: confirm a delivered block to free a slot')
    offset, data = file.read_backup('A', 1)  # deliver block 0, then confirm it
    assert (offset, data) == (0, b'a' * 4096)
    file.confirm_backup('A', 4096)
    file.writev(ticket, batch)  # retry fits now
    file.release(ticket)
    print('Live after retry:', path.read_bytes()[:1], path.read_bytes()[4096:4097])

    reopened = RangeFile(path, backup_dir=backup_dir, retention_blocks=1)
    offset, data = reopened.read_backup('A', 1)  # resumes at the confirmed position
    print('Resumed at', offset, 'with old byte', data[:1])
    assert (offset, data) == (4096, b'b' * 4096)
    reopened.close_backup('A')
```

Run it with `.venv/bin/python demo_backup.py`:

```text
Full: confirm a delivered block to free a slot
Live after retry: b'A' b'B'
Resumed at 4096 with old byte b'b'
```
