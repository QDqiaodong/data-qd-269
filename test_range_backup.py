import os
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from range_lock import BackupSpaceUnavailable, LockUnavailable, RangeFile

ROOT = Path(__file__).resolve().parent
B = 4096


def blocks(*fills):
    return b''.join(fill * B for fill in fills)


CRASH_WRITER = '''
import os
import sys

sys.path.insert(0, {root!r})
from range_lock import RangeFile

phase = os.environ['EXIT_PHASE']

def checkpoint(name):
    if name == phase:
        os._exit(1)

file = RangeFile(sys.argv[1], backup_dir=sys.argv[2], retention_blocks=2, write_checkpoint=checkpoint)
ticket = file.request(0, 12288, exclusive=True)
file.writev(ticket, [(0, b'X' * 4096), (8192, b'Y' * 4096)])
'''.format(root=str(ROOT))

SPARSE_SCENARIO = '''
import os
import resource
import sys

resource.setrlimit(resource.RLIMIT_AS, (160 * 1024 * 1024,) * 2)
sys.path.insert(0, {root!r})
from range_lock import RangeFile

path, backup_dir = sys.argv[1], sys.argv[2]
size = 512 * 1024 * 1024
with open(path, 'wb') as target:
    target.truncate(size)
with open(path, 'r+b') as target:
    target.seek(size - 4096)
    target.write(b'L' * 4096)

file = RangeFile(path, backup_dir=backup_dir, retention_blocks=8)
file.begin_backup('A', 0, size)
file.begin_backup('B', size - 4096, size)
ticket = file.request(size - 4096, size, exclusive=True)
file.writev(ticket, [(size - 4096, b'M' * 4096)])
file.release(ticket)
ticket = file.request(5 * 4096, 6 * 4096, exclusive=True)
file.writev(ticket, [(5 * 4096, b'H' * 4096)])
file.release(ticket)

offset, data = file.read_backup('B', 1)
assert offset == size - 4096 and data == b'L' * 4096, 'old last-block bytes'
offset, data = file.read_backup('A', 1)
assert offset == 0 and data == bytes(4096)
ticket = file.request(size - 4096, size)
assert file.read(ticket) == b'M' * 4096
file.release(ticket)

total = os.stat(path).st_blocks * 512
for root, _, names in os.walk(backup_dir):
    for name in names:
        total += os.stat(os.path.join(root, name)).st_blocks * 512
assert total <= 8 * 1024 * 1024, total
print('allocated', total)
'''.format(root=str(ROOT))


class ManagedBackupTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.path = self.dir / 'data'
        self.bdir = self.dir / 'backup'
        self.path.write_bytes(blocks(b'a', b'b', b'c', b'd'))

    def open_managed(self, checkpoint=None, retention=2):
        return RangeFile(self.path, backup_dir=self.bdir, retention_blocks=retention,
                         write_checkpoint=checkpoint)

    def run_child(self, code, *args, env_extra=None):
        env = dict(os.environ)
        env.update(env_extra or {})
        return subprocess.run([sys.executable, '-I', '-c', code, *map(str, args)],
                              capture_output=True, text=True, env=env)

    def prepare_retry_point(self):
        """A covers the file, live rewrites block 0, B covers three blocks, A confirms block 0."""
        file = self.open_managed()
        file.begin_backup('A', 0, 4 * B)
        ticket = file.request(0, B, exclusive=True)
        file.writev(ticket, [(0, b'A' * B)])
        file.release(ticket)
        file.begin_backup('B', 0, 3 * B)
        ticket = file.request(0, 3 * B, exclusive=True)
        with self.assertRaises(BackupSpaceUnavailable):
            file.writev(ticket, [(0, b'X' * B), (2 * B, b'Y' * B)])
        file.confirm_backup('A', B)
        file.release(ticket)

    def test_two_generations_share_retained_blocks(self):
        file = self.open_managed()
        file.begin_backup('A', 0, 4 * B)
        ticket = file.request(0, B, exclusive=True)
        file.writev(ticket, [(0, b'A' * B)])
        file.release(ticket)
        file.begin_backup('B', 0, 3 * B)

        ticket = file.request(0, 3 * B, exclusive=True)
        batch = [(0, b'X' * B), (2 * B, b'Y' * B)]
        with self.assertRaises(BackupSpaceUnavailable):
            file.writev(ticket, batch)
        self.assertEqual(self.path.read_bytes(), blocks(b'A', b'b', b'c', b'd'))
        self.assertEqual(file.read_backup('A', 1), (0, b'a' * B))
        with self.assertRaises(BackupSpaceUnavailable):
            file.writev(ticket, batch)

        file.confirm_backup('A', B)
        file.writev(ticket, batch)
        file.release(ticket)
        self.assertEqual(self.path.read_bytes(), blocks(b'X', b'b', b'Y', b'd'))
        self.assertEqual(file.read_backup('A', 2), (B, b'b' * B + b'c' * B))
        self.assertEqual(file.read_backup('B', 3), (0, b'A' * B + b'b' * B + b'c' * B))

        file.confirm_backup('A', 3 * B)
        ticket = file.request(B, 2 * B, exclusive=True)
        with self.assertRaises(BackupSpaceUnavailable):
            file.writev(ticket, [(B, b'Z' * B)])
        self.assertEqual(file.read_backup('B', 3), (0, b'A' * B + b'b' * B + b'c' * B))
        file.confirm_backup('B', 3 * B)
        file.writev(ticket, [(B, b'Z' * B)])
        file.release(ticket)
        self.assertEqual(self.path.read_bytes(), blocks(b'X', b'Z', b'Y', b'd'))
        self.assertEqual(file.read_backup('A', 1), (3 * B, b'd' * B))
        file.confirm_backup('A', 4 * B)
        self.assertEqual(file.read_backup('A', 1), (4 * B, b''))
        file.close_backup('A')
        file.close_backup('B')
        with self.assertRaises(KeyError):
            file.read_backup('A', 1)

    def test_partial_segments_of_one_block_share_a_slot(self):
        file = self.open_managed(retention=1)
        file.begin_backup('A', 0, 2 * B)
        ticket = file.request(0, B, exclusive=True)
        file.writev(ticket, [(128, b'PQ'), (300, b'rs')])
        file.release(ticket)
        expect = bytearray(b'a' * B)
        expect[128:130] = b'PQ'
        expect[300:302] = b'rs'
        self.assertEqual(self.path.read_bytes()[:B], bytes(expect))
        self.assertEqual(file.read_backup('A', 1), (0, b'a' * B))
        ticket = file.request(B, 2 * B, exclusive=True)
        with self.assertRaises(BackupSpaceUnavailable):
            file.writev(ticket, [(B, b'Z' * B)])
        file.confirm_backup('A', B)
        file.writev(ticket, [(B, b'Z' * B)])
        file.release(ticket)
        self.assertEqual(file.read_backup('A', 1), (B, b'b' * B))

    def test_legacy_write_enters_the_same_capacity_check(self):
        file = self.open_managed(retention=1)
        file.begin_backup('A', 0, 2 * B)
        ticket = file.request(0, B, exclusive=True)
        file.write(ticket, b'A' * B)
        file.release(ticket)
        ticket = file.request(B, 2 * B, exclusive=True)
        with self.assertRaises(BackupSpaceUnavailable):
            file.write(ticket, b'B' * B)
        self.assertEqual(self.path.read_bytes()[:2 * B], b'A' * B + b'b' * B)
        file.confirm_backup('A', B)
        file.write(ticket, b'B' * B)
        file.release(ticket)
        self.assertEqual(self.path.read_bytes()[:2 * B], b'A' * B + b'B' * B)

    def test_managed_lock_queue_and_independent_regions(self):
        file = self.open_managed(retention=0)
        file.begin_backup('A', 0, B)
        ticket = file.request(0, B, exclusive=True)
        with self.assertRaises(BackupSpaceUnavailable):
            file.writev(ticket, [(0, b'X' * B)])
        file.release(ticket)
        independent = file.request(2 * B, 3 * B, exclusive=True)
        file.writev(independent, [(2 * B, b'C' * B)])
        file.release(independent)
        file.close_backup('A')

        first = file.request(0, B)
        writer = file.request(0, B, exclusive=True)
        late = file.request(2048, B)
        far = file.request(3 * B, 4 * B, exclusive=True)
        self.assertEqual(file.read(first), b'a' * B)
        self.assertFalse(file.granted(writer))
        self.assertFalse(file.granted(late))
        with self.assertRaises(LockUnavailable):
            file.read(late)
        file.write(far, b'D' * B)
        file.release(first)
        file.write(writer, b'W' * B)
        self.assertFalse(file.granted(late))
        file.release(writer)
        self.assertEqual(file.read(late), b'W' * 2048)
        self.assertEqual(self.path.read_bytes(), blocks(b'W', b'b', b'C', b'D'))

    def test_writev_validation(self):
        file = self.open_managed()
        ticket = file.request(0, 2 * B, exclusive=True)
        for bad in ([], [(0, b'')], [(0, b'x'), (0, b'y')], [(2 * B, b'x')],
                    [(B - 1, b'xy'), (B, b'z')], [(i, b'x') for i in range(65)],
                    [(0, b'x', 1)], [('0', b'x')], [(0, 'x')]):
            with self.assertRaises(ValueError, msg=repr(bad)):
                file.writev(ticket, bad)
        shared = file.request(0, B)
        with self.assertRaises(LockUnavailable):
            file.writev(shared, [(0, b'x')])
        file.release(shared)
        waiting = file.request(0, B, exclusive=True)
        self.assertFalse(file.granted(waiting))
        with self.assertRaises(LockUnavailable):
            file.writev(waiting, [(0, b'x')])
        file.release(waiting)
        foreign = RangeFile(self.path).request(0, B, exclusive=True)
        with self.assertRaises(LockUnavailable):
            file.writev(foreign, [(0, b'x')])
        file.writev(ticket, [(0, b'xy'), (2, b'z')])
        file.release(ticket)
        with self.assertRaises(LockUnavailable):
            file.writev(ticket, [(0, b'x')])
        self.assertEqual(self.path.read_bytes()[:4], b'xyza')

    def test_backup_positions_and_errors(self):
        file = self.open_managed()
        with self.assertRaises(KeyError):
            file.read_backup('nope', 1)
        with self.assertRaises(KeyError):
            file.confirm_backup('nope', 0)
        with self.assertRaises(KeyError):
            file.close_backup('nope')
        file.begin_backup('A', 0, 3 * B)
        with self.assertRaises(ValueError):
            file.read_backup('A', 0)
        with self.assertRaises(ValueError):
            file.read_backup('A', 17)
        with self.assertRaises(ValueError):
            file.confirm_backup('A', 1)
        with self.assertRaises(ValueError):
            file.confirm_backup('A', 4 * B)
        file.confirm_backup('A', B)
        file.confirm_backup('A', B)
        with self.assertRaises(ValueError):
            file.confirm_backup('A', 0)
        file.confirm_backup('A', 3 * B)
        self.assertEqual(file.read_backup('A', 16), (3 * B, b''))
        file.close_backup('A')
        with self.assertRaises(KeyError):
            file.confirm_backup('A', 3 * B)

    def test_begin_backup_validation(self):
        file = self.open_managed()
        for bad_id in ('', 'x' * 65, 'ümlaut', 5):
            with self.assertRaises(ValueError):
                file.begin_backup(bad_id, 0, B)
        with self.assertRaises(ValueError):
            file.begin_backup('A', 1, B)
        with self.assertRaises(ValueError):
            file.begin_backup('A', B, B)
        with self.assertRaises(ValueError):
            file.begin_backup('A', 0, 5 * B)
        file.begin_backup('A', 0, B)
        with self.assertRaises(ValueError):
            file.begin_backup('A', 0, B)
        for index in range(7):
            file.begin_backup(f'B{index}', 0, B)
        with self.assertRaises(ValueError):
            file.begin_backup('C', 0, B)
        file.close_backup('A')
        file.begin_backup('C', 0, B)

    def test_reopen_preserves_positions_versions_and_capacity(self):
        file = self.open_managed(retention=1)
        file.begin_backup('A', 0, 2 * B)
        ticket = file.request(0, B, exclusive=True)
        file.writev(ticket, [(0, b'A' * B)])
        file.release(ticket)

        reopened = self.open_managed(retention=1)
        self.assertEqual(reopened.read_backup('A', 2), (0, b'a' * B + b'b' * B))
        ticket = reopened.request(B, 2 * B, exclusive=True)
        with self.assertRaises(BackupSpaceUnavailable):
            reopened.writev(ticket, [(B, b'Q' * B)])
        reopened.confirm_backup('A', B)
        reopened.writev(ticket, [(B, b'Q' * B)])
        reopened.release(ticket)
        self.assertEqual(reopened.read_backup('A', 1), (B, b'b' * B))
        self.assertEqual(self.path.read_bytes()[:2 * B], b'A' * B + b'Q' * B)

    def test_no_change_and_rejected_writes_skip_checkpoints(self):
        calls = []
        file = self.open_managed(checkpoint=calls.append, retention=1)
        file.begin_backup('A', 0, B)
        ticket = file.request(0, B, exclusive=True)
        file.writev(ticket, [(0, b'a' * B)])
        self.assertEqual(calls, [])
        file.writev(ticket, [(100, b'z')])
        self.assertEqual(calls, ['before_commit', 'after_commit'])
        calls.clear()
        file.begin_backup('B', 0, B)
        with self.assertRaises(BackupSpaceUnavailable):
            file.writev(ticket, [(200, b'q')])
        self.assertEqual(calls, [])
        file.release(ticket)

    def test_crash_before_commit_rolls_back(self):
        self.prepare_retry_point()
        result = self.run_child(CRASH_WRITER, self.path, self.bdir,
                                env_extra={'EXIT_PHASE': 'before_commit'})
        self.assertEqual(result.returncode, 1, result.stderr)

        calls = []
        reopened = self.open_managed(checkpoint=calls.append)
        self.assertEqual(self.path.read_bytes(), blocks(b'A', b'b', b'c', b'd'))
        self.assertEqual(reopened.read_backup('A', 2), (B, b'b' * B + b'c' * B))
        self.assertEqual(reopened.read_backup('B', 3), (0, b'A' * B + b'b' * B + b'c' * B))
        ticket = reopened.request(0, 3 * B, exclusive=True)
        reopened.writev(ticket, [(0, b'X' * B), (2 * B, b'Y' * B)])
        reopened.release(ticket)
        self.assertEqual(calls, ['before_commit', 'after_commit'])
        self.assertEqual(self.path.read_bytes(), blocks(b'X', b'b', b'Y', b'd'))
        self.assertEqual(reopened.read_backup('B', 3), (0, b'A' * B + b'b' * B + b'c' * B))

    def test_crash_after_commit_rolls_forward(self):
        self.prepare_retry_point()
        result = self.run_child(CRASH_WRITER, self.path, self.bdir,
                                env_extra={'EXIT_PHASE': 'after_commit'})
        self.assertEqual(result.returncode, 1, result.stderr)

        reopened = self.open_managed()
        self.assertEqual(self.path.read_bytes(), blocks(b'X', b'b', b'Y', b'd'))
        self.assertEqual(reopened.read_backup('A', 2), (B, b'b' * B + b'c' * B))
        self.assertEqual(reopened.read_backup('B', 3), (0, b'A' * B + b'b' * B + b'c' * B))
        ticket = reopened.request(B, 2 * B, exclusive=True)
        with self.assertRaises(BackupSpaceUnavailable):
            reopened.writev(ticket, [(B, b'Z' * B)])
        reopened.release(ticket)
        reopened.confirm_backup('B', 3 * B)
        ticket = reopened.request(B, 2 * B, exclusive=True)
        reopened.writev(ticket, [(B, b'Z' * B)])
        reopened.release(ticket)
        self.assertEqual(self.path.read_bytes(), blocks(b'X', b'Z', b'Y', b'd'))

    def test_batch_block_and_confirm_step_limits(self):
        path = self.dir / 'big'
        path.write_bytes(bytes(100 * B))
        file = RangeFile(path, backup_dir=self.dir / 'bigbackup', retention_blocks=100)
        file.begin_backup('A', 0, 100 * B)
        with self.assertRaises(ValueError):
            file.confirm_backup('A', 17 * B)
        file.confirm_backup('A', 16 * B)
        ticket = file.request(0, 100 * B, exclusive=True)
        with self.assertRaises(ValueError):
            file.writev(ticket, [(0, b'x' * 65 * B)])
        file.writev(ticket, [(0, b'x' * 64 * B)])
        file.release(ticket)
        self.assertEqual(path.read_bytes()[:64 * B], b'x' * 64 * B)

    def test_managed_open_validation(self):
        with self.assertRaises(ValueError):
            RangeFile(self.path, backup_dir=self.bdir, block_size=8192, retention_blocks=1)
        with self.assertRaises(ValueError):
            RangeFile(self.path, backup_dir=self.bdir, retention_blocks=4097)
        with self.assertRaises(ValueError):
            RangeFile(self.path, backup_dir=self.bdir, retention_blocks=-1)
        with self.assertRaises(ValueError):
            RangeFile(self.path, backup_dir=self.bdir)
        odd = self.dir / 'odd'
        odd.write_bytes(b'x' * 100)
        with self.assertRaises(ValueError):
            RangeFile(odd, backup_dir=self.dir / 'b2', retention_blocks=1)
        self.open_managed(retention=2)
        with self.assertRaises(ValueError):
            self.open_managed(retention=3)
        other = self.dir / 'other'
        other.write_bytes(b'z' * 2 * B)
        with self.assertRaises(ValueError):
            RangeFile(other, backup_dir=self.bdir, retention_blocks=2)

    def test_unmanaged_mode_rejects_managed_options_and_ops(self):
        path = self.dir / 'plain'
        path.write_bytes(b'abcdefgh')
        with self.assertRaises(ValueError):
            RangeFile(path, retention_blocks=1)
        file = RangeFile(path)
        ticket = file.request(0, 4, exclusive=True)
        file.write(ticket, b'ABCD')
        with self.assertRaises(ValueError):
            file.writev(ticket, [(0, b'xy')])
        with self.assertRaises(ValueError):
            file.begin_backup('A', 0, B)
        file.release(ticket)
        self.assertEqual(path.read_bytes(), b'ABCDefgh')

    def test_sparse_file_stays_within_resource_bounds(self):
        path = self.dir / 'sparse'
        bdir = self.dir / 'sparsebackup'
        result = self.run_child(SPARSE_SCENARIO, path, bdir)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('allocated', result.stdout)


if __name__ == '__main__':
    unittest.main()
