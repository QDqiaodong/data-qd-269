"""Shared/exclusive byte-range locks for clients of one file coordinator."""

from dataclasses import dataclass
from pathlib import Path
from threading import Lock


class LockUnavailable(RuntimeError):
    pass


@dataclass(frozen=True, eq=False)
class Ticket:
    start: int
    stop: int
    exclusive: bool

    def conflicts(self, other):
        return (self.exclusive or other.exclusive) and self.start < other.stop and other.start < self.stop


class RangeFile:
    def __init__(self, path):
        self._path = Path(path)
        self._size = self._path.stat().st_size
        self._guard = Lock()
        self._pending = []
        self._active = set()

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

    def read(self, ticket):
        with self._guard:
            self._check_active(ticket)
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
            with self._path.open('r+b') as file:
                file.seek(ticket.start)
                file.write(payload)
