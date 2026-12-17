"""
OpenNeuro listing.

Two routes are supported:

* **GraphQL** (`https://openneuro.org/crn/graphql`), through openneurofs
  (the fsspec filesystem `openneuro://<dataset>@<tag>/<path>`): lists the
  files of a given snapshot (tag), or of the draft (`--tag draft`, which
  needs a token), with sizes and download URLs that point to the exact
  S3 object version of that snapshot. For annexed files, the file `id`
  is the git-annex key (`SHA256E-s<size>--<sha256>.ext` or `MD5E-...`),
  from which the checksum is recovered.
* **S3** (`s3://openneuro.org/<dsid>/`): anonymous listing of the bucket,
  which mirrors the **latest** snapshot. Checksums come from single-part
  ETags (MD5). The snapshot tag is read from the first line of `CHANGES`
  (best effort).

`list_snapshot(..., source="auto")` tries GraphQL first and falls back to
S3 when the API cannot be reached and no specific tag was requested.

**Pruned listing.** With a selection that can rule subjects out (`--sub`,
`--exclude-sub`, `--where`), the GraphQL route lists the top level of
the snapshot, then each top-level folder that the selection may keep
(`Selection.could_keep`; `phenotype/`, the optional folders it asks
for, whole), recursively: one request for the tag, one for the top
level, one per folder kept. A filter on a few subjects of a large
dataset never lists the others. Without such a filter (`--ses` alone
rules no subject folder out), or when it keeps more than 8 subject
folders and more than a quarter of them (`--exclude-sub`), the snapshot
is listed in one recursive request. Sizes,
URLs and checksums come from the listings, never from a request per
file. `Selection.select` then picks the files.

`OpenNeuro` is the source of a dataset (see `sources.base`): it lists a
snapshot and places the selected files with hybrid placement
(`roast.hosted.harvest_hosted`: selection with inheritance, `--where`;
images directly in the BIDS dataset, metadata in
`sourcedata/openneuro/` then roasted, trimmed tables, manifest).
"""

from __future__ import annotations

import asyncio
import copy
import json
import re
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from logging import getLogger
from typing import Callable, Iterable
from urllib.parse import quote

import aiohttp

from brainspresso.bids.harvest import resolve_participants
from brainspresso.bids.select import OPTIONAL_FOLDERS, Selection
from brainspresso.download.session import new_session
from brainspresso.errors import UsageError
from brainspresso.roast.hosted import harvest_hosted
from brainspresso.sources.base import (
    DownloadOptions,
    RemoteEntry,
    Source,
    SourceUnavailable,
)
from brainspresso.sources.s3 import S3Bucket

lg = getLogger(__name__)

GRAPHQL_URL = "https://openneuro.org/crn/graphql"
BUCKET = "openneuro.org"
DATASET_ID = re.compile(r"^ds\d{6}$")
ANNEX_KEY = re.compile(
    r"^(?P<backend>SHA256E?|SHA512E?|SHA1E?|MD5E?)"
    r"-s(?P<size>\d+)(?:-[^-]+)*--(?P<hash>[0-9a-fA-F]+)"
)
_ANNEX_ALGO = {
    "SHA256": "sha256",
    "SHA512": "sha512",
    "SHA1": "sha1",
    "MD5": "md5",
}
_VERSION = re.compile(r"^\s*(\d+\.\d+\.\d+)\b")
#: Attempts of each request to the API, and the first wait between two
#: (doubled each time)
MAX_ATTEMPTS = 4
BACKOFF = 1.0
#: Folders listed at once (pruned listing)
LIST_JOBS = 4
#: Subject folders that are always listed one by one (`_per_folder`)
PER_FOLDER = 8
#: Timeouts of the requests to the API: none on the whole of a request (a
#: recursive listing of a large dataset is long), on the connection and
#: on each read
TIMEOUT = aiohttp.ClientTimeout(total=None, sock_connect=20, sock_read=180)


class OpenNeuroError(UsageError):
    """An error of the OpenNeuro API."""


class APIUnavailable(OpenNeuroError, SourceUnavailable):
    """The OpenNeuro API cannot be reached."""


@dataclass
class Snapshot:
    """A listed snapshot: dataset, tag, listing route and files."""

    dataset: str
    tag: str | None
    source: str  # "graphql" | "s3"
    files: list[RemoteEntry]

    @property
    def size(self) -> int:
        """Total size of the files, in bytes."""
        return sum(f.size or 0 for f in self.files)


def check_dataset_id(dataset: str) -> str:
    """Return `dataset` if it is an accession number (else `ValueError`)."""
    if not DATASET_ID.match(dataset):
        raise ValueError(
            f"Invalid OpenNeuro accession {dataset!r} (expected dsXXXXXX)"
        )
    return dataset


def digests_from_annex_key(key: str | None) -> dict[str, str]:
    """`SHA256E-s123--abcd.nii.gz` -> {"sha256": "abcd"}."""
    match = ANNEX_KEY.match(key or "")
    if not match:
        return {}
    algo = _ANNEX_ALGO[match["backend"].rstrip("E")]
    return {algo: match["hash"].lower()}


# ----------------------------------------------------------------------
#   GraphQL
# ----------------------------------------------------------------------


class OpenNeuroAPI:
    """
    Minimal async client for the OpenNeuro GraphQL API.

    Only `snapshots` (`bx openneuro info`) queries it directly; snapshots
    are listed through openneurofs (`list_snapshot`).
    """

    def __init__(
        self,
        url: str = GRAPHQL_URL,
        token: str | None = None,
        session: aiohttp.ClientSession | None = None,
        max_attempts: int = MAX_ATTEMPTS,
    ):
        self.url = url
        self.token = token
        self.session = session
        self.max_attempts = max_attempts

    async def query(self, query: str) -> dict:
        """Run a GraphQL query.

        Parameters
        ----------
        query : str
            GraphQL query.

        Returns
        -------
        dict
            The `data` field of the answer.
        """
        headers = {"Content-Type": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        payload = json.dumps({"query": query})
        session = self.session
        own = session is None or session.closed
        if own:
            session = new_session(timeout=TIMEOUT)
        try:
            for attempt in range(self.max_attempts):
                try:
                    async with session.post(
                        self.url, data=payload, headers=headers
                    ) as r:
                        if r.status >= 500 and (
                            attempt + 1 < self.max_attempts
                        ):
                            await asyncio.sleep(BACKOFF * 2**attempt)
                            continue
                        r.raise_for_status()
                        body = await r.json(content_type=None)
                    break
                except (
                    aiohttp.ClientConnectionError,
                    asyncio.TimeoutError,
                ) as e:
                    if attempt + 1 >= self.max_attempts:
                        raise APIUnavailable(
                            f"Cannot reach {self.url}: "
                            f"[{type(e).__name__}] {e}"
                        ) from e
                    await asyncio.sleep(BACKOFF * 2**attempt)
        except aiohttp.ClientResponseError as e:
            raise APIUnavailable(f"{self.url}: {e.status} {e.message}")
        finally:
            if own:
                await session.close()
        if body.get("errors"):
            messages = "; ".join(
                str(e.get("message", e)) for e in body["errors"]
            )
            raise OpenNeuroError(messages)
        return body.get("data") or {}

    async def snapshots(self, dataset: str) -> list[dict]:
        """List snapshots of a dataset: [{tag, created}, ...]."""
        check_dataset_id(dataset)
        data = await self.query(
            f'query {{ dataset(id: "{dataset}") {{ '
            f"latestSnapshot {{ tag }} snapshots {{ tag created }} }} }}"
        )
        if not data.get("dataset"):
            raise OpenNeuroError(f"Dataset {dataset} not found")
        return data["dataset"]["snapshots"] or []


def _call(url: str, what: str, fn: Callable, *args, **kwargs):
    """
    Call the API through openneurofs, with brainspresso's errors.

    Connection errors, timeouts, 5xx and 429 answers are retried
    (`MAX_ATTEMPTS`, waits from `BACKOFF` doubled each time), then raise
    `APIUnavailable` (which falls back to S3 when no tag was asked for).
    A 4xx answer raises `APIUnavailable` at once; an error of the API
    (an unknown snapshot) and a missing dataset or snapshot raise
    `OpenNeuroError`.
    """
    from openneurofs import (  # noqa: PLC0415 (startup time of bx --help)
        OpenNeuroError as GraphQLError,
    )

    error = None
    for attempt in range(MAX_ATTEMPTS):
        try:
            return fn(*args, **kwargs)
        except GraphQLError as e:
            raise OpenNeuroError(f"{what}: {e}") from e
        except FileNotFoundError as e:
            raise OpenNeuroError(f"{what}: not found ({e})") from e
        except aiohttp.ClientResponseError as e:
            if e.status < 500 and e.status != 429:  # (429: rate limit)
                raise APIUnavailable(f"{url}: {e.status} {e.message}") from e
            error = e
        except (aiohttp.ClientError, asyncio.TimeoutError, TimeoutError) as e:
            error = e
        if attempt + 1 < MAX_ATTEMPTS:
            time.sleep(BACKOFF * 2**attempt)
    raise APIUnavailable(
        f"Cannot reach {url}: [{type(error).__name__}] {error}"
    ) from error


def _prunes(selection: Selection | None, where: Iterable[str]) -> bool:
    """
    Whether a selection may rule subject folders out.

    `--sub`, `--exclude-sub` and `--where` may; `--ses` alone never rules
    a subject folder out (its sessions are below it).
    """
    return selection is not None and bool(
        selection.sub or selection.exclude_sub or list(where or ())
    )


def _per_folder(kept: int, subjects: int) -> bool:
    """
    Whether to list the subject folders kept one by one.

    Rather than the snapshot in one recursive request: when few are kept
    (`PER_FOLDER`), or at most a quarter of them.
    """
    return kept < subjects and (kept <= PER_FOLDER or 4 * kept <= subjects)


def _lists(selection: Selection, folder: str) -> bool:
    """Whether a top-level folder of the snapshot is listed (pruning)."""
    if folder.startswith("sub-"):
        return selection.could_keep(folder)
    if folder in OPTIONAL_FOLDERS:
        return folder in selection.folders and selection.could_keep(folder)
    return folder == "phenotype"


def _list_api(
    dataset: str,
    tag: str | None,
    url: str = GRAPHQL_URL,
    token: str | None = None,
    selection: Selection | None = None,
    where: Iterable[str] = (),
) -> Snapshot:
    """
    List a snapshot through openneurofs (the pruned listing).

    Synchronous (fsspec's own event loop): `list_snapshot` runs it in a
    thread.

    Parameters
    ----------
    dataset : str
        Accession number
    tag : str | None
        Snapshot tag, "draft", or None for the latest snapshot
    url : str
        GraphQL endpoint
    token : str | None
        API key (default: `OPENNEURO_API_KEY`, then the keyring)
    selection : Selection | None
        Prunes the listing (see the module)
    where : list[str]
        Participant queries (`--where`): prune too

    Returns
    -------
    Snapshot
    """
    import fsspec  # noqa: PLC0415 (startup time of bx --help)

    fs = fsspec.filesystem(
        "openneuro", url=url, token=token, skip_instance_cache=True
    )
    _open(fs)
    try:
        return _list_fs(fs, dataset, tag, url, selection, where)
    finally:
        _close(fs)


def _open(fs) -> None:
    """
    Give a filesystem of openneurofs brainspresso's HTTP session.

    Its timeouts (`TIMEOUT`: aiohttp's default ends a request after 5
    minutes) and the proxies of the environment; openneurofs 0.1 takes
    no session options (its private `_session`, hence `openneurofs <
    0.2`; left alone if it is not there).
    """
    from fsspec.asyn import sync  # noqa: PLC0415 (startup time of bx --help)

    if not hasattr(fs, "_session"):
        return

    async def session():
        return new_session(timeout=TIMEOUT)

    fs._session = sync(fs.loop, session)


def _close(fs) -> None:
    """Close the HTTP session of a filesystem of openneurofs."""
    from fsspec.asyn import sync  # noqa: PLC0415 (startup time of bx --help)

    # (openneurofs closes it when the filesystem is collected, which an
    # event loop may not outlive: closed here, at once)
    session = getattr(fs, "_session", None)
    if session is not None and not session.closed:
        sync(fs.loop, session.close)


def _list_fs(fs, dataset, tag, url, selection, where) -> Snapshot:
    """`_list_api` on a filesystem of openneurofs."""
    if tag is None:
        tag = _call(url, dataset, fs.info, dataset)["name"].partition("@")[2]
    root = f"{dataset}@{tag}"
    where = list(where or ())

    def find(path):
        return list(_call(url, path, fs.find, path, detail=True).values())

    if not _prunes(selection, where):
        infos = find(root)
    else:
        top = _call(url, root, fs.ls, root, detail=True)
        infos = [i for i in top if i["type"] == "file"]
        folders = [
            i["name"][len(root) + 1 :] for i in top if i["type"] == "directory"
        ]
        if where:
            selection = _with_participants(
                dataset, tag, url, root, infos, selection, where
            )
        listed = [f for f in folders if _lists(selection, f)]
        subjects = [f for f in folders if f.startswith("sub-")]
        kept = [f for f in listed if f.startswith("sub-")]
        if not _per_folder(len(kept), len(subjects)):
            infos = find(root)  # (one request: most subjects are kept)
        else:
            with ThreadPoolExecutor(LIST_JOBS) as pool:
                for found in pool.map(find, [f"{root}/{f}" for f in listed]):
                    infos += found
    files = [
        _entry(dataset, tag, url, root, i)
        for i in infos
        if i.get("type", "file") == "file"
    ]
    return Snapshot(dataset, tag, "graphql", files)


def _with_participants(dataset, tag, url, root, infos, selection, where):
    """Restrict a selection to the participants of `--where`."""
    table = [
        _entry(dataset, tag, url, root, i)
        for i in infos
        if i["name"] == f"{root}/participants.tsv"
    ]
    if not table:
        return selection  # (the harvest reports it)
    return resolve_participants(table, copy.deepcopy(selection), where)


def _entry(
    dataset: str, tag: str, url: str, root: str, info: dict
) -> RemoteEntry:
    """Make the entry of a file of a listing of openneurofs."""
    path = info["name"][len(root) + 1 :]
    urls = [u for u in (info.get("urls") or []) if u]
    if urls:
        link = urls[0]
    else:
        crn = url.rsplit("/graphql", 1)[0]
        snapshot = "" if tag == "draft" else f"snapshots/{tag}/"
        link = (
            f"{crn}/datasets/{dataset}/{snapshot}files/"
            f"{quote(path.replace('/', ':'))}"
        )
    size = info.get("size")
    return RemoteEntry(
        path=path,
        url=link,
        size=int(size) if size is not None else None,
        digests=digests_from_annex_key(info.get("id"))
        if info.get("annexed")
        else {},
    )


# ----------------------------------------------------------------------
#   S3
# ----------------------------------------------------------------------


async def list_s3(
    dataset: str,
    bucket: S3Bucket | None = None,
) -> Snapshot:
    """List the latest snapshot of a dataset from the public bucket."""
    check_dataset_id(dataset)
    bucket = bucket or S3Bucket(BUCKET)
    prefix = f"{dataset}/"
    files = []
    async for obj in bucket.list(prefix):
        if obj.key.endswith("/"):
            continue
        files.append(obj.entry(bucket.url(obj.key), obj.key[len(prefix) :]))
    if not files:
        raise OpenNeuroError(
            f"{dataset} not found in s3://{bucket.bucket} "
            f"(private, deleted, or not yet published?)"
        )
    tag = None
    changes = next((f for f in files if f.path == "CHANGES"), None)
    if changes is not None:
        tag = await _read_tag(changes.url)
    return Snapshot(dataset, tag, "s3", files)


async def _read_tag(url: str) -> str | None:
    try:
        async with new_session() as session:
            headers = {"Range": "bytes=0-1023"}
            async with session.get(url, headers=headers) as r:
                r.raise_for_status()
                head = (await r.read()).decode("utf-8", "replace")
    except Exception as e:  # best effort
        lg.debug(f"Could not read snapshot tag from CHANGES: {e}")
        return None
    for line in head.splitlines():
        match = _VERSION.match(line)
        if match:
            return match[1]
    return None


# ----------------------------------------------------------------------
#   Entry point
# ----------------------------------------------------------------------


async def list_snapshot(
    dataset: str,
    tag: str | None = None,
    source: str = "auto",
    bucket: S3Bucket | None = None,
    *,
    url: str | None = None,
    token: str | None = None,
    selection: Selection | None = None,
    where: Iterable[str] = (),
) -> Snapshot:
    """
    List the files of an OpenNeuro snapshot.

    Parameters
    ----------
    dataset : str
        Accession number (e.g. "ds000224")
    tag : str, optional
        Snapshot tag (e.g. "1.0.4"), or "draft". Default: latest.
    source : {"auto", "graphql", "s3"}
        Listing route. "auto" tries GraphQL, then falls back to S3 if the
        API is unreachable (only when `tag` is not specified, since the
        bucket only mirrors the latest snapshot).
    bucket : S3Bucket, optional
        The bucket (S3 route)
    url : str, optional
        GraphQL endpoint (default: `GRAPHQL_URL`)
    token : str, optional
        API key (default: `OPENNEURO_API_KEY`, then the keyring)
    selection : Selection, optional
        Prunes the GraphQL listing (see the module); S3 lists everything
    where : list[str]
        Participant queries (`--where`)
    """
    check_dataset_id(dataset)
    if source not in ("auto", "graphql", "s3"):
        raise ValueError(f"Unknown source {source!r}")

    if source in ("auto", "graphql"):
        try:
            return await asyncio.to_thread(
                _list_api,
                dataset,
                tag,
                url or GRAPHQL_URL,
                token,
                selection,
                where,
            )
        except APIUnavailable as e:
            if source == "graphql":
                raise
            if tag:
                raise OpenNeuroError(
                    f"{e}. A specific snapshot ({tag}) can only be listed "
                    f"through the OpenNeuro API. Retry later, or drop "
                    f"--tag (with --source s3) to get the latest snapshot "
                    f"from S3."
                ) from e
            lg.warning(
                f"{e}. Falling back to the S3 bucket (latest snapshot)."
            )

    snapshot = await list_s3(dataset, bucket)
    if tag and snapshot.tag and snapshot.tag != tag:
        raise OpenNeuroError(
            f"S3 holds snapshot {snapshot.tag}, not {tag}. Use the API "
            f"(--source graphql) for older snapshots."
        )
    return snapshot


# ----------------------------------------------------------------------
#   Source
# ----------------------------------------------------------------------


class OpenNeuro(Source):
    """
    Source: an OpenNeuro dataset, hosted as BIDS.

    `list(selection)` lists the snapshot, pruned to the subject folders
    that the selection may keep (see the module: the selection itself
    needs the listing of every kept file, for inheritance); `fetch(entries,
    layout, options, selection=, where=, trim=, listing=, provenance=,
    sidecars=)` selects and places files with
    `roast.hosted.harvest_hosted` (pristine metadata in
    `sourcedata/openneuro/`, under their path in the snapshot).

    Parameters
    ----------
    dataset : str
        Accession number (e.g. "ds000224")
    tag : str, optional
        Snapshot tag (default: latest), or "draft"
    route : {"auto", "graphql", "s3"}
        Listing route (see `list_snapshot`)
    token : str, optional
        API key (private datasets, the draft; default:
        `OPENNEURO_API_KEY`, then the keyring)
    url : str, optional
        GraphQL endpoint (default: `GRAPHQL_URL`)
    """

    name = "openneuro"
    title = "OpenNeuro"
    provides = frozenset({"bids"})
    jobs = 8
    #: Sub-folder of `sourcedata/` for the pristine metadata
    folder = "openneuro"

    def __init__(
        self,
        dataset: str,
        tag: str | None = None,
        route: str = "auto",
        token: str | None = None,
        *,
        url: str | None = None,
        bucket: S3Bucket | None = None,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.dataset = check_dataset_id(dataset)
        self.tag = tag
        self.route = route
        self.token = token
        self.url = url
        self.bucket = bucket
        self._snapshots = {}
        self._snapshot = None

    def snapshot(
        self, selection: Selection | None = None, where: Iterable[str] = ()
    ) -> Snapshot:
        """
        Return the snapshot, listed (once) for a selection.

        Parameters
        ----------
        selection : Selection, optional
            Prunes the listing (None: every file)
        where : list[str]
            Participant queries (`--where`)

        Returns
        -------
        Snapshot
        """
        key = (repr(selection), tuple(where or ()))
        if key not in self._snapshots:
            self._snapshots[key] = asyncio.run(
                list_snapshot(
                    self.dataset,
                    self.tag,
                    self.route,
                    bucket=self.bucket,
                    url=self.url,
                    token=self.token,
                    selection=selection,
                    where=where,
                )
            )
        self._snapshot = self._snapshots[key]
        return self._snapshot

    def list(
        self, selection=None, keys=None, where: Iterable[str] = ()
    ) -> list[RemoteEntry]:
        """List the snapshot, pruned to a selection (see class docstring).

        Parameters
        ----------
        selection : Selection | None
            Subject selection.
        keys : Wants | list[str] | None
            Wanted keys.
        where : list[str]
            Participant queries (`--where`)

        Returns
        -------
        list[RemoteEntry]
        """
        return self.snapshot(selection, where).files

    def provenance(self) -> dict:
        """Provenance of the harvest (dataset, tag, listing route)."""
        snapshot = self._snapshot or self.snapshot()
        return {
            "source": "openneuro",
            "dataset": self.dataset,
            "tag": snapshot.tag,
            "listing": snapshot.source,
        }

    def fetch(
        self,
        entries,
        layout,
        options=None,
        *,
        selection=None,
        where=(),
        trim: bool = True,
        listing: bool = False,
        repair: bool = True,
        provenance: dict | None = None,
        sidecars: str = "yes",
        fill=(),
    ):
        """Select files and place them (`roast.hosted.harvest_hosted`).

        Parameters
        ----------
        entries : iterable[RemoteEntry]
            Files of the snapshot.
        layout : Layout
            Layout of the dataset.
        options : DownloadOptions | Mapping | None
            Options of the harvest.
        selection : Selection, optional
            Subject selection.
        where : list
            Other filters of the selection.
        trim : bool
            Trim tables and `IntendedFor` to the selection.
        listing : bool
            Print the selected files.
        repair : bool
            Repair the metadata (`bids.repair`) when it is roasted (the
            pristine copies are never changed).
        provenance : dict, optional
            Provenance to record (default: `provenance()`).
        sidecars : {"yes", "no", "only"}
            Placement policy (`--sidecars`).
        fill : list[FillTemplate]
            Fill-in sidecar templates (`bids.hosted`).

        Returns
        -------
        list
            The entries fetched.
        """
        options = DownloadOptions.from_any(options)
        return harvest_hosted(
            list(entries),
            layout,
            selection or Selection(),
            folder=self.folder,
            where=where,
            trim=trim,
            if_exists=options.ifexists,
            jobs=options.jobs or self.jobs,
            dry_run=options.dry_run,
            listing=listing,
            repair=repair,
            insecure=bool(options.insecure),
            provenance=provenance or self.provenance(),
            chunk_size=options.chunk_size,
            sidecars=sidecars,
            fill=fill,
        )

    def harvest(
        self, layout, selection=None, keys=None, options=None, **kwargs
    ):
        """List and fetch (keyword arguments are passed to `fetch`)."""
        return self.fetch(
            self.list(selection, keys, kwargs.get("where", ())),
            layout,
            options,
            selection=selection,
            **kwargs,
        )
