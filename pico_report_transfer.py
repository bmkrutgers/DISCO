"""Transport completed experiment files over a worker's existing text pipe."""
import base64
import hashlib
import json
import zlib


BLOCK = 128 * 1024


def send_file(path, stream):
    digest = hashlib.sha256()
    size = 0
    with path.open('rb') as src:
        while True:
            block = src.read(BLOCK)
            if not block:
                break
            digest.update(block)
            size += len(block)
            stream.write(base64.b64encode(zlib.compress(block, 3)).decode('ascii') + '\n')
    stream.write(json.dumps({'bytes': size, 'sha256': digest.hexdigest()}) + '\n')
    stream.flush()


def receive_file(stream, path):
    digest = hashlib.sha256()
    size = 0
    partial = path.with_suffix(path.suffix + '.part')
    with partial.open('xb') as dst:
        while True:
            line = stream.readline(2 * BLOCK)
            if not line.endswith('\n'):
                raise ValueError(f'Incomplete transfer of {path.name} after {size} bytes')
            if line.startswith('{'):
                if json.loads(line) != {'bytes': size, 'sha256': digest.hexdigest()}:
                    raise ValueError(f'Integrity check failed for {path.name}')
                break
            block = zlib.decompress(base64.b64decode(line.rstrip('\r\n'), validate=True))
            dst.write(block)
            digest.update(block)
            size += len(block)
    partial.replace(path)
