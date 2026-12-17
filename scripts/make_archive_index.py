"""
Build the archive member indexes of a dataset (a maintainer step).

```
python scripts/make_archive_index.py --dataset abide2         # all archives
python scripts/make_archive_index.py --dataset corr --source nitrc \\
    --archive BMB_1_0003001_0003042.tar.gz
python scripts/make_archive_index.py --dataset ixi --local /data/IXI-T1.tar
python scripts/make_archive_index.py --dataset abide2 --check  # stale report
python scripts/make_archive_index.py --url https://host/a.tar.gz --out DIR
```

The archives are those of the dataset's sources that it knows without a
listing (`Source.archives`: static URLs, NITRC, Dataverse). Each one is
streamed over HTTP into `tarfile` ("r|*": tar, tar.gz, tgz, tar.bz2,
tar.xz), or, for a zip, its central directory is read by range
requests; the archive is never written to disk. Each index is written
atomically to `<out>/<archive name>.json.gz` (`--out`, else the
`index/<dataset name>/` folder of the dataset's package in this
checkout: `Dataset.index_folder`), in the format of
`brainspresso.sources.index`.

* Resumable per archive: an archive whose index still matches its host
  copy (a HEAD request: size and ETag, else Last-Modified) is skipped
  (`--force` rebuilds it). An archive whose stream is cut is restarted
  from its start (`--retries`): there is no partial index.
* `--check`: HEAD requests only. Prints, per archive, `ok`, `stale`,
  `missing` (no index), `unknown` (the host answers without a size) or
  `error` (the request failed: host down, 404, refused login), and the
  index files of no archive of the dataset (`orphan`). Exit status (for
  a scheduled job): 2 if a request failed, else 1 if an index is stale
  or orphan (or missing, with `--strict`), else 0.
* `--local PATH`: index an archive that the maintainer holds (IXI
  tarballs, ADNI, a decrypted PRIME-DE archive): keyed by name and size
  only.
* Credentials: those of the sources (`--user`/`--password` or
  `NITRC_USER`/`NITRC_PASS`, `--token` or `DATAVERSE_TOKEN`, else a
  prompt), asked for only when a host answers 401/403 (NITRC) or
  sent with every request (a Dataverse token).

Exit status: 0, or 1 if an archive could not be indexed (`--check`:
see above).
"""

import argparse
import asyncio
import datetime
import importlib.metadata
import inspect
import io
import logging
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))  # (this checkout, not an installed copy)

import aiohttp  # noqa: E402

from brainspresso.download.constants import (  # noqa: E402
    CHUNK_SIZE,
    RETRY_STATUSES,
)
from brainspresso.download.remote import RemoteFile  # noqa: E402
from brainspresso.sources.base import (  # noqa: E402
    CompositeSource,
    DownloadOptions,
    Source,
)
from brainspresso.sources.index import (  # noqa: E402
    ASSUMED,
    MATCH,
    STALE,
    SUFFIX,
    UNKNOWN,
    ArchiveIndex,
    IndexFileError,
    archive_format,
    index_path,
    tar_members,
    zip_members,
)

lg = logging.getLogger("make_archive_index")

BY = "scripts/make_archive_index.py"


class CutStream(ConnectionError):
    """The stream of an archive ended before its last byte."""


class NoRanges(RuntimeError):
    """The host does not answer range requests (needed for a zip)."""


# ----------------------------------------------------------------------
#   HTTP, from synchronous readers
# ----------------------------------------------------------------------


class Loop:
    """An event loop in a thread of its own: `run(coro)` from any thread."""

    def __init__(self):
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(
            target=self.loop.run_forever, daemon=True
        )
        self.thread.start()

    def run(self, coro):
        """Run a coroutine in the loop, wait for its result."""
        return asyncio.run_coroutine_threadsafe(coro, self.loop).result()

    def close(self):
        """Stop the loop."""
        self.loop.call_soon_threadsafe(self.loop.stop)
        self.thread.join(10)


async def _open(remote: RemoteFile) -> RemoteFile:
    """Send the request of `remote` (its session closed on failure)."""
    try:
        return await remote.__aenter__()
    except BaseException:
        if remote.session_is_mine and remote.session is not None:
            await remote.session.close()
        raise


async def _next(iterator):
    try:
        return await iterator.__anext__()
    except StopAsyncIteration:
        return None


class RemoteStream(io.RawIOBase):
    """
    The bytes of a GET response, read forward (never stored).

    Parameters
    ----------
    loop : Loop
        Event loop of the requests
    url : str
        Archive
    **opts
        `RemoteFile` options (`auth`, `insecure`, `get_opt`)
    """

    def __init__(self, loop: Loop, url: str, **opts):
        super().__init__()
        self.loop = loop
        self._buf = memoryview(b"")
        self.total = 0
        self.done = False
        self.remote = RemoteFile(url, chunk_size=CHUNK_SIZE, **opts)
        self._open = False
        loop.run(_open(self.remote))
        self._open = True
        self.info = loop.run(self.remote.stat())
        self._iter = self.remote.__aiter__()

    def readable(self) -> bool:
        """Return True (a readable stream)."""
        return True

    def readinto(self, buffer) -> int:
        """Read the next bytes of the response."""
        while not len(self._buf):
            if self.done:
                return 0
            chunk = self.loop.run(_next(self._iter))
            if chunk is None:
                self.done = True
                return 0
            self._buf = memoryview(chunk)
        n = min(len(buffer), len(self._buf))
        buffer[:n] = self._buf[:n]
        self._buf = self._buf[n:]
        self.total += n
        return n

    def drain(self) -> None:
        """Read (and drop) the rest of the response."""
        while self.read(CHUNK_SIZE):
            pass

    def close(self) -> None:
        """Release the response (closed if it was not read to its end)."""
        if not self.closed:
            exc = None if self.done else ConnectionAbortedError
            try:
                if self._open:
                    self._open = False
                    self.loop.run(self.remote.__aexit__(exc, None, None))
            finally:
                super().close()


class RangeFile(io.RawIOBase):
    """
    A remote file read by range requests (a zip's central directory).

    Parameters
    ----------
    loop : Loop
        Event loop of the requests
    url : str
        Archive
    size : int
        Its size (HEAD)
    **opts
        `RemoteFile` options (`auth`, `insecure`, `get_opt`)
    """

    def __init__(self, loop: Loop, url: str, size: int, **opts):
        super().__init__()
        self.loop, self.url, self.size = loop, url, size
        self.opts = dict(opts)
        self.pos = 0
        self.requests = 0

    def readable(self) -> bool:
        """Return True (a readable file)."""
        return True

    def seekable(self) -> bool:
        """Return True (a seekable file)."""
        return True

    def tell(self) -> int:
        """Return the position."""
        return self.pos

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        """Move the position."""
        base = {io.SEEK_SET: 0, io.SEEK_CUR: self.pos, io.SEEK_END: self.size}[
            whence
        ]
        self.pos = max(0, base + offset)
        return self.pos

    async def _get(self, start: int, stop: int) -> bytes:
        opts = dict(self.opts)
        get_opt = dict(opts.pop("get_opt", None) or {})
        get_opt["headers"] = {
            **get_opt.get("headers", {}),
            "Range": f"bytes={start}-{stop - 1}",
        }
        f = await _open(RemoteFile(self.url, get_opt=get_opt, **opts))
        try:
            if f.response.status != 206:
                raise NoRanges(
                    f"{self.url}: no range requests (status "
                    f"{f.response.status}): a zip cannot be "
                    f"indexed without downloading it"
                )
            data = b"".join([chunk async for chunk in f])
        except BaseException as e:
            await f.__aexit__(type(e), e, None)
            raise
        await f.__aexit__(None, None, None)
        return data

    def _read(self, n: int) -> bytes:
        n = min(n, self.size - self.pos)
        if n <= 0:
            return b""
        self.requests += 1
        data = self.loop.run(self._get(self.pos, self.pos + n))
        self.pos += len(data)
        return data

    def readinto(self, buffer) -> int:
        """Read bytes at the position (one range request)."""
        data = self._read(len(buffer))
        buffer[: len(data)] = data
        return len(data)

    def readall(self) -> bytes:
        """Read to the end (one range request)."""
        return self._read(self.size - self.pos)


class LazyAuth:
    """The authentication hook of a source, made on the first 401/403."""

    def __init__(self, source: Source):
        self.source = source
        self.hook = None

    async def __call__(self, session):
        """Authenticate `session` with the hook of the source."""
        if self.hook is None:
            self.hook = self.source.auth()
        if self.hook is not None:
            result = self.hook(session)
            if inspect.isawaitable(result):
                await result
        return session


def request_options(source: Source | None) -> dict:
    """`RemoteFile` options of a source (credentials, TLS)."""
    if source is None:
        return {}
    if type(source).download_options is not Source.download_options:
        # (e.g. a Dataverse token, in a header of every request)
        opts = source.download_options(DownloadOptions())
    else:
        opts = source.download_options(DownloadOptions(dry_run=True))
        if type(source).auth is not Source.auth:
            opts["auth"] = LazyAuth(source)
    return {k: opts[k] for k in ("auth", "insecure", "get_opt") if k in opts}


async def _stat(url: str, opts: dict, strict: bool = False) -> dict:
    return await RemoteFile(url, **opts).stat(strict=strict)


def retryable(error: BaseException) -> bool:
    """Whether an error is a cut stream or a transient failure."""
    if isinstance(error, aiohttp.ClientResponseError):
        return error.status in RETRY_STATUSES
    return isinstance(
        error,
        (
            CutStream,
            aiohttp.ClientPayloadError,
            aiohttp.ClientConnectionError,
            asyncio.TimeoutError,
            ConnectionError,
        ),
    )


# ----------------------------------------------------------------------
#   Archives
# ----------------------------------------------------------------------


@dataclass
class Target:
    """An archive to index: its name, URL and source (credentials)."""

    name: str
    url: str | None = None
    source: Source | None = None
    path: Path | None = None
    opts: dict = field(default_factory=dict)


def built() -> dict:
    """`built` field of a new index."""
    try:
        version = importlib.metadata.version("brainspresso")
    except importlib.metadata.PackageNotFoundError:
        version = "unknown"
    return {
        "date": datetime.date.today().isoformat(),
        "brainspresso": version,
        "by": BY,
    }


def leaf_sources(source: Source) -> list[Source]:
    """The source, or the parts of a composite source."""
    if isinstance(source, CompositeSource):
        return [leaf for part in source.parts for leaf in leaf_sources(part)]
    return [source]


def dataset_targets(
    dataset, names=(), sources=(), **credentials
) -> list[Target]:
    """
    The archives of a dataset's sources (`Source.archives`).

    Parameters
    ----------
    dataset : Dataset
    names : list[str]
        Only these archives (`--archive`)
    sources : list[str]
        Only these sources (`--source`)
    **credentials
        Per-run options of the sources (`user`, `password`, `token`)

    Returns
    -------
    list[Target]
    """
    available = dataset.sources()
    unknown = [s for s in sources if s not in available]
    if unknown:
        raise SystemExit(f"Unknown sources {unknown}: {', '.join(available)}")
    credentials = {k: v for k, v in credentials.items() if v is not None}
    out: dict[str, Target] = {}
    for name, source in available.items():
        if sources and name not in sources:
            continue
        source = source.configure(**credentials)
        for leaf in leaf_sources(source):
            for entry in leaf.archives():
                if entry.url is None:
                    continue
                if entry.name in out:
                    if out[entry.name].url != entry.url:
                        lg.warning(
                            f"{entry.name}: also at {entry.url} "
                            f"(indexed from {out[entry.name].url})"
                        )
                    continue
                out[entry.name] = Target(entry.name, entry.url, leaf)
    missing = [n for n in names if n not in out]
    if missing:
        raise SystemExit(f"Not archives of {dataset.name}: {missing}")
    return [t for n, t in out.items() if not names or n in names]


def index_remote(target: Target, loop: Loop) -> ArchiveIndex:
    """Index a remote archive, once (`build` retries a cut stream)."""
    if archive_format(target.name) == "zip":
        info = loop.run(_stat(target.url, target.opts, strict=True))
        if info["size"] is None:
            raise NoRanges(f"{target.url}: no size (HEAD)")
        with io.BufferedReader(
            RangeFile(loop, target.url, info["size"], **target.opts)
        ) as f:
            members = zip_members(f)
        size = info["size"]
    else:
        stream = RemoteStream(loop, target.url, **target.opts)
        # (kept until the stream is drained: a reader that is collected
        # closes its stream, which aborts the response)
        reader = io.BufferedReader(stream, CHUNK_SIZE)
        try:
            info = stream.info
            try:
                members = tar_members(reader)
            except Exception as e:
                # a cut stream, or an archive that cannot be read?
                stream.drain()  # (raises if the stream is cut)
                if info["size"] is not None and stream.total != info["size"]:
                    raise CutStream(
                        f"{stream.total} of {info['size']} bytes"
                    ) from e
                raise
            stream.drain()
            size = info["size"] if info["size"] is not None else stream.total
            if stream.total != size:
                raise CutStream(f"{stream.total} of {size} bytes")
        finally:
            reader.detach()
            stream.close()
    return ArchiveIndex(
        target.name,
        size,
        members,
        url=target.url,
        etag=info["etag"],
        last_modified=info["last_modified"],
        built=built(),
    )


def index_local(path: Path) -> ArchiveIndex:
    """Index an archive that is on disk (keyed by name and size)."""
    with open(path, "rb") as f:
        if archive_format(path.name) == "zip":
            members = zip_members(f)
        else:
            members = tar_members(f)
    return ArchiveIndex(path.name, path.stat().st_size, members, built=built())


def read_index(folder: Path, name: str) -> ArchiveIndex | None:
    """The index of an archive in `folder` (None: none, or unreadable)."""
    path = index_path(folder, name)
    if not path.exists():
        return None
    try:
        return ArchiveIndex.load(path)
    except (IndexFileError, OSError) as e:
        lg.warning(f"{name}: unreadable index, rebuilt ({e})")
        return None


def build(
    target: Target,
    folder: Path,
    loop: Loop,
    *,
    retries: int = 3,
    force: bool = False,
) -> str:
    """
    Index one archive, unless its index is up to date.

    Parameters
    ----------
    target : Target
        A remote archive (`url`) or a local one (`path`)
    folder : Path
        Index folder
    loop : Loop
        Event loop of the requests
    retries : int
        Restarts of a cut stream
    force : bool
        Rebuild an index that is up to date

    Returns
    -------
    str
        What was done (one line)
    """
    old = None if force else read_index(folder, target.name)
    if target.path is not None:
        if old is not None and old.match_file(target.path) in (MATCH, ASSUMED):
            return f"up to date  {target.name}"
        index = index_local(target.path)
    else:
        if old is not None:
            info = loop.run(_stat(target.url, target.opts))
            if old.match(**info) in (MATCH, ASSUMED):
                return f"up to date  {target.name}"
        for attempt in range(retries + 1):
            try:
                index = index_remote(target, loop)
                break
            except Exception as e:
                if attempt == retries or not retryable(e):
                    raise
                lg.warning(
                    f"{target.name}: {type(e).__name__}: {e}; "
                    f"restarting it ({attempt + 1}/{retries})"
                )
    index.dump(folder)
    unsafe = len(index.unsafe)
    return (
        f"indexed     {target.name}: {len(index.members)} members, "
        f"{index.uncompressed} bytes uncompressed"
        + (
            f" ({unsafe} of unsafe names, which a roast skips)"
            if unsafe
            else ""
        )
    )


def check(
    targets: list[Target],
    folder: Path,
    loop: Loop,
    orphans: bool = True,
    strict: bool = False,
) -> tuple[list[str], int]:
    """
    Compare the indexes with the host copies (HEAD requests only).

    Parameters
    ----------
    targets : list[Target]
        Archives
    folder : Path
        Index folder
    loop : Loop
        Event loop of the requests
    orphans : bool
        Report the index files of no archive of `targets`
    strict : bool
        A missing index is a failure

    Returns
    -------
    lines : list[str]
        One per archive (and per orphan index): `ok`, `stale`, `missing`,
        `unknown` (the host answers without a size), `error` (the HEAD
        request failed: host down, 404, refused login), `orphan`
    status : int
        2 if a request failed; else 1 if an index is stale or orphan (or
        missing, with `strict`); else 0
    """
    lines, failed, errors = [], False, False
    for target in targets:
        index = read_index(folder, target.name)
        if index is None:
            lines.append(f"missing     {target.name}")
            failed |= strict
            continue
        if target.path is not None:
            status = index.match_file(target.path)
            why = "local copy"
        else:
            try:
                info = loop.run(_stat(target.url, target.opts, strict=True))
            except Exception as e:
                lines.append(
                    f"error       {target.name} ({type(e).__name__}: {e})"
                )
                errors = True
                continue
            status, why = index.compare(**info)
        word = {
            MATCH: "ok",
            ASSUMED: "ok",
            STALE: "stale",
            UNKNOWN: "unknown",
        }[status]
        failed |= status == STALE
        lines.append(f"{word:<11} {target.name} ({why})")
    if orphans and folder.is_dir():
        names = {t.name for t in targets}
        for path in sorted(folder.glob(f"*{SUFFIX}")):
            name = path.name[: -len(SUFFIX)]
            if name not in names:
                lines.append(f"orphan      {name} (no archive of that name)")
                failed = True
    return lines, 2 if errors else int(failed)


# ----------------------------------------------------------------------
#   Command line
# ----------------------------------------------------------------------


def load_dataset(name: str):
    """The dataset of a catalog name (a function: tests patch it)."""
    from brainspresso.datasets.catalog import load  # noqa: PLC0415

    try:
        return load(name)
    except KeyError:
        raise SystemExit(f"Unknown dataset {name!r}") from None


def dataset_folder(dataset) -> Path:
    """The index folder of a dataset in this checkout."""
    folder = dataset.index_folder()
    if folder is None:
        raise SystemExit(f"{dataset.name}: no package folder: use --out")
    return Path(str(folder))


def parser() -> argparse.ArgumentParser:
    """The command line."""
    p = argparse.ArgumentParser(
        description=__doc__.strip().splitlines()[0],
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("--dataset", help="catalog name (`bx <name>`)")
    p.add_argument(
        "--archive",
        nargs="+",
        default=[],
        metavar="NAME",
        help="only these archives (file names)",
    )
    p.add_argument(
        "--source",
        nargs="+",
        default=[],
        metavar="NAME",
        help="only the archives of these sources",
    )
    p.add_argument(
        "--local",
        nargs="+",
        default=[],
        type=Path,
        metavar="PATH",
        help="index archives on disk",
    )
    p.add_argument(
        "--url",
        nargs="+",
        default=[],
        metavar="URL",
        help="index these URLs (no dataset needed)",
    )
    p.add_argument(
        "--out",
        type=Path,
        help="index folder (default: the dataset's `index/<name>/`)",
    )
    p.add_argument(
        "--check",
        action="store_true",
        help="compare the indexes with the hosts (HEAD only)",
    )
    p.add_argument(
        "--strict",
        action="store_true",
        help="--check: a missing index is a failure",
    )
    p.add_argument(
        "--force",
        action="store_true",
        help="rebuild indexes that are up to date",
    )
    p.add_argument(
        "--jobs",
        type=int,
        default=1,
        help="archives indexed at once (default: 1)",
    )
    p.add_argument(
        "--retries",
        type=int,
        default=3,
        help="restarts of a cut stream (default: 3)",
    )
    p.add_argument("--user", help="NITRC user (else NITRC_USER)")
    p.add_argument("--password", help="NITRC password (else NITRC_PASS)")
    p.add_argument("--token", help="API token (else DATAVERSE_TOKEN)")
    p.add_argument(
        "--insecure",
        action="store_true",
        default=None,
        help="do not verify TLS certificates",
    )
    return p


def main(argv=None) -> int:
    """Run the command line; return the exit status."""
    args = parser().parse_args(argv)
    logging.basicConfig(
        format="%(levelname)s | %(message)s", level=logging.INFO
    )
    dataset = load_dataset(args.dataset) if args.dataset else None
    if dataset is None and args.out is None:
        raise SystemExit("--dataset or --out is needed")
    folder = args.out or dataset_folder(dataset)
    targets = []
    local_only = bool(args.local or args.url) and not (
        args.archive or args.source
    )
    if dataset is not None and not local_only:
        targets += dataset_targets(
            dataset,
            args.archive,
            args.source,
            user=args.user,
            password=args.password,
            token=args.token,
        )
    for url in args.url:
        targets.append(Target(PurePosixPath(urlparse(url).path).name, url))
    known = None
    for path in args.local:
        if not path.is_file():
            raise SystemExit(f"{path}: no such file")
        if dataset is not None:
            if known is None:
                known = {t.name for t in dataset_targets(dataset)}
            if path.name not in known:
                lg.warning(
                    f"{path.name}: not an archive of the sources "
                    f"of {dataset.name}"
                )
        targets.append(Target(path.name, path=path))
    per_source = {}  # (one login per source)
    for target in targets:
        if target.url is not None:
            key = id(target.source)
            if key not in per_source:
                per_source[key] = request_options(target.source)
            target.opts = dict(per_source[key])
            if args.insecure is not None:
                target.opts["insecure"] = args.insecure
    loop = Loop()
    try:
        if args.check:
            lines, status = check(
                targets,
                folder,
                loop,
                orphans=dataset is not None
                and not (args.archive or local_only),
                strict=args.strict,
            )
            for line in lines:
                print(line)
            return status

        def one(target):
            try:
                return build(
                    target,
                    folder,
                    loop,
                    retries=args.retries,
                    force=args.force,
                ), True
            except Exception as e:
                return (
                    f"FAILED      {target.name}: {type(e).__name__}: {e}"
                ), False

        ok = True
        with ThreadPoolExecutor(max(1, args.jobs)) as pool:
            for line, done in pool.map(one, targets):
                print(line, flush=True)
                ok &= done
        return 0 if ok else 1
    finally:
        loop.close()


if __name__ == "__main__":
    sys.exit(main())
