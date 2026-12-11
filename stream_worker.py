"""Worker entry points for the streaming acceptance tests.

Run as ``python3 stream_worker.py <mode> ...`` from test_stream.py.  The
product (``store``) is imported INSIDE each worker so that the RSS budget
modes can measure the process from before the import onwards.  Only small
standard-library imports live at module level.
"""

import hashlib
import os
import sys
import threading
import time
from pathlib import Path

CHUNK = 256 * 1024


def rss_now():
    with open("/proc/self/statm", "rb") as handle:
        return int(handle.read().split()[1]) * os.sysconf("SC_PAGE_SIZE")


class RssSampler:
    """Track the process's true peak RSS from a background thread.

    ``getrusage(RUSAGE_SELF).ru_maxrss`` cannot be used here: Linux carries
    the high-water mark across fork+exec, so a child of a large parent
    would inherit the parent's peak.  Sampling the current RSS from
    ``/proc/self/statm`` measures this process only.
    """

    def __init__(self, interval=0.001):
        self.baseline = rss_now()
        self.peak = self.baseline
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, args=(interval,), daemon=True)

    def _run(self, interval):
        while not self._stop.is_set():
            value = rss_now()
            if value > self.peak:
                self.peak = value
            self._stop.wait(interval)

    def start(self):
        self._thread.start()
        return self

    def stop(self):
        self._stop.set()
        self._thread.join()
        return self.peak - self.baseline


def deterministic_chunks(seed, size, chunk=CHUNK):
    """Yield ``size`` bytes of deterministic, incompressible data.

    The byte stream is a prefix of one SHA-256 counter chain, so it does
    not depend on the chunking: any ``chunk`` value yields the same bytes.
    """
    counter = 0
    buf = bytearray()
    produced = 0
    while produced < size:
        want = min(chunk, size - produced)
        while len(buf) < want:
            buf += hashlib.sha256(seed + counter.to_bytes(8, "big")).digest()
            counter += 1
        piece = bytes(buf[:want])
        del buf[:want]
        produced += len(piece)
        yield piece


def deterministic_digest(seed, size):
    hasher = hashlib.sha256()
    for piece in deterministic_chunks(seed, size):
        hasher.update(piece)
    return hasher.digest()


def _wait_for(path, timeout=120):
    deadline = time.monotonic() + timeout
    while not Path(path).exists() and time.monotonic() < deadline:
        time.sleep(0.02)
    if not Path(path).exists():
        raise TimeoutError(f"marker {path} never appeared")


def _report(result, text):
    Path(result).write_text(text)


def worker_paused_commit(argv):
    """put_stream whose source pauses mid-stream until released.

    argv: db name base size digest_hex seed pause_marker release_marker result
    The generator yields half the chunks, drops the pause marker, waits for
    the release marker, then yields the rest.  The outcome is written to
    the result file as ``ok <rev>`` or ``exc <ClassName>``.
    """
    (db, name, base, size, digest_hex, seed,
     pause_marker, release_marker, result) = argv
    import store
    size = int(size)
    pieces = list(deterministic_chunks(seed.encode(), size, 64 * 1024))
    half = max(1, len(pieces) // 2)

    def source():
        for piece in pieces[:half]:
            yield piece
        Path(pause_marker).write_text("paused")
        _wait_for(release_marker)
        for piece in pieces[half:]:
            yield piece

    try:
        revision = store.Store(db).put_stream(
            name, int(base), source(), size=size,
            expected_digest=bytes.fromhex(digest_hex),
        )
        _report(result, f"ok {revision}")
    except Exception as exc:  # noqa: BLE001 - reported to the parent
        _report(result, f"exc {type(exc).__name__}")


def worker_commit_big(argv):
    """Commit a 64 MiB stream, report the RSS delta, then sleep for SIGKILL.

    argv: db name size digest_hex seed result
    The result file gets ``ok <rev> <rss_delta_bytes>``; the process then
    sleeps so the parent can force-stop it right after the confirmation.
    """
    db, name, size, digest_hex, seed, result = argv
    sampler = RssSampler().start()
    try:
        import store
        size = int(size)
        revision = store.Store(db).put_stream(
            name, 0, deterministic_chunks(seed.encode(), size),
            size=size, expected_digest=bytes.fromhex(digest_hex),
        )
        _report(result, f"ok {revision} {sampler.stop()}")
    except Exception as exc:  # noqa: BLE001 - reported to the parent
        sampler.stop()
        _report(result, f"exc {type(exc).__name__} {exc}")
        return
    while True:
        time.sleep(3600)


def worker_read_big(argv):
    """Stream a whole record out, pausing after the first chunk.

    argv: db name expected_rev digest_hex first_marker release_marker result
    Verifies the revision and an independent SHA-256 over every byte read,
    then reports ``ok <rss_delta_bytes>``.
    """
    db, name, expected_rev, digest_hex, first_marker, release_marker, result = argv
    sampler = RssSampler().start()
    try:
        import store
        hasher = hashlib.sha256()
        with store.Store(db).open_stream(name) as (revision, body):
            assert revision == int(expected_rev), (revision, expected_rev)
            first = body.read(CHUNK)
            assert first, "expected a non-empty first chunk"
            hasher.update(first)
            Path(first_marker).write_text("first")
            _wait_for(release_marker)
            while True:
                piece = body.read(CHUNK)
                if not piece:
                    break
                hasher.update(piece)
        assert hasher.hexdigest() == digest_hex, "streamed body digest mismatch"
        _report(result, f"ok {sampler.stop()}")
    except Exception as exc:  # noqa: BLE001 - reported to the parent
        sampler.stop()
        _report(result, f"exc {type(exc).__name__} {exc}")


def worker_view_driver(argv):
    """Open a retained view, then follow read/finish commands from files.

    argv: db name expected_rev ready digest_hex

    The view is opened with ``retained=True``; ``ready`` is dropped once it
    is open and paused.  A reporter thread continuously writes the peak RSS
    delta measured from BEFORE the product import to ``ready + ".peak"`` so
    the parent can check the budget even if this process is force-stopped.
    Commands arrive as files:

    * ``ready + ".cmd.<token>"`` holding ``read <N>``: read N more bytes,
      then drop ``ready + ".done.<token>"``.
    * ``ready + ".cmd.finish"``: read to EOF, verify the SHA-256 of every
      byte handed out, write ``ready + ".result"`` and exit.
    """
    db, name, expected_rev, ready, digest_hex = argv
    sampler = RssSampler().start()
    stop = threading.Event()

    def report_peak():
        while not stop.is_set():
            Path(ready + ".peak").write_text(str(sampler.peak - sampler.baseline))
            stop.wait(0.02)

    threading.Thread(target=report_peak, daemon=True).start()
    try:
        import store
        hasher = hashlib.sha256()
        with store.Store(db).open_stream(name, retained=True) as (revision, body):
            assert revision == int(expected_rev), (revision, expected_rev)
            Path(ready).write_text("open")
            while True:
                for cmd in sorted(Path(ready).parent.glob(Path(ready).name + ".cmd.*")):
                    token = cmd.name.rsplit(".cmd.", 1)[1]
                    parts = cmd.read_text().split()
                    cmd.unlink()
                    if parts[0] == "read":
                        remaining = int(parts[1])
                        while remaining > 0:
                            piece = body.read(min(CHUNK, remaining))
                            if not piece:
                                break
                            hasher.update(piece)
                            remaining -= len(piece)
                        Path(ready + ".done." + token).write_text("read")
                    elif parts[0] == "finish":
                        while True:
                            piece = body.read(CHUNK)
                            if not piece:
                                break
                            hasher.update(piece)
                        assert hasher.hexdigest() == digest_hex, "retained digest mismatch"
                        _report(ready + ".result", f"ok {sampler.peak - sampler.baseline}")
                        Path(ready + ".done." + token).write_text("finish")
                if Path(ready + ".result").exists():
                    return
                time.sleep(0.02)
    except Exception as exc:  # noqa: BLE001 - reported to the parent
        _report(ready + ".result", f"exc {type(exc).__name__} {exc}")
    finally:
        stop.set()
        Path(ready + ".peak").write_text(str(sampler.peak - sampler.baseline))


def main():
    mode = sys.argv[1]
    if mode == "paused-commit":
        worker_paused_commit(sys.argv[2:])
    elif mode == "commit-big":
        worker_commit_big(sys.argv[2:])
    elif mode == "read-big":
        worker_read_big(sys.argv[2:])
    elif mode == "view-driver":
        worker_view_driver(sys.argv[2:])
    else:
        raise SystemExit(f"unknown worker mode: {mode}")


if __name__ == "__main__":
    main()
