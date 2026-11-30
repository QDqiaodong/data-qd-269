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
