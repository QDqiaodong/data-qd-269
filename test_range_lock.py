import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from range_lock import LockUnavailable, RangeFile


class RangeFileTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / 'blocks'
        self.path.write_bytes(b'abcdefgh')
        self.file = RangeFile(self.path)

    def test_waiting_writer_blocks_later_overlapping_reader_only(self):
        first = self.file.request(0, 4)
        writer = self.file.request(0, 4, exclusive=True)
        late = self.file.request(2, 4)
        independent = self.file.request(4, 8, exclusive=True)
        self.assertEqual(self.file.read(first), b'abcd')
        self.assertFalse(self.file.granted(writer))
        self.assertFalse(self.file.granted(late))
        with self.assertRaises(LockUnavailable):
            self.file.read(late)
        self.file.write(independent, b'1234')
        self.file.release(first)
        self.file.write(writer, b'ABCD')
        self.assertFalse(self.file.granted(late))
        self.file.release(writer)
        self.assertEqual(self.file.read(late), b'CD')
        self.assertEqual(self.path.read_bytes(), b'ABCD1234')

    def test_cancel_releases_queue_and_rejects_old_or_foreign_tickets(self):
        first = self.file.request(0, 2)
        cancel = self.file.request(0, 2, exclusive=True)
        late = self.file.request(0, 2)
        self.file.release(cancel)
        self.assertEqual(self.file.read(late), b'ab')
        with self.assertRaises(LockUnavailable):
            self.file.write(late, b'XX')
        remote = RangeFile(self.path).request(0, 2)
        for ticket in (cancel, remote):
            with self.assertRaises(LockUnavailable):
                self.file.read(ticket)
        self.file.release(first)
        self.assertEqual(self.path.read_bytes(), b'abcdefgh')
