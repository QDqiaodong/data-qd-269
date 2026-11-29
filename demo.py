from pathlib import Path
from tempfile import TemporaryDirectory

from range_lock import RangeFile

with TemporaryDirectory() as tmp:
    path = Path(tmp) / 'blocks'
    path.write_bytes(b'abcdefgh')
    file = RangeFile(path)
    read = file.request(0, 4)
    write = file.request(0, 4, exclusive=True)
    independent = file.request(4, 8, exclusive=True)
    print('Writer waits:', not file.granted(write))
    file.write(independent, b'1234')
    file.release(read)
    file.write(write, b'ABCD')
    file.release(write)
    print('File:', path.read_bytes())
