r"""
Archive member indexes (design doc, §4 "Archive member index").

An **index** lists the members of one archive of a host (a NITRC
tarball, an OASIS disc, a GSP part, a PRIME-DE collection), so that
`info` and `harvest --dry-run` can say what an archive holds before it
is downloaded. It is built by a maintainer
(`scripts/make_archive_index.py`, which streams the archive and never
stores it) and bundled with the dataset, one gzipped JSON file per
archive, in `index/<dataset name>/` in the dataset's package
(`Dataset.index_folder`):

```json
{"schema": 1,
 "archive": {"name": "ABIDEII-KUL_3.tar.gz", "url": "https://...",
             "size": 3776905385, "etag": "\"e11f00a9-535fba089c480\"",
             "last_modified": "2016-06-24T00:55:30Z", "format": "tar.gz"},
 "built": {"date": "2026-11-29", "brainspresso": "0.1",
           "by": "scripts/make_archive_index.py"},
 "members": [["ABIDEII-KUL_3/29658/session_1/anat_1/anat.nii.gz",
              5242880, 1536], ...]}
```

A member is `[path as stored, size, offset]`: the offset of its header
in the uncompressed stream of a tarball, of its local header in a zip.
Regular files only (no folders, no links), in archive order. There is
no subject field: the dataset maps a member to a subject when the index
is used (`Dataset.index_subject`), so one format serves every dataset.

**Keying.** An index applies to a copy of its archive when the names
and sizes match and, when both sides have one, the ETags match (else,
when both sides have one, the Last-Modified times): `match` is "match"
(size and a validator agree), "assumed" (the sizes agree, no validator
to compare: a local copy, a host without ETag), "stale" (they differ:
the host copy was replaced) or "unknown" (nothing to compare: no size,
no ETag). A stale index is reported once per archive and not used:
the archive behaves as without an index. The others are attached to
the entry with how they were checked (`attach_indexes`), which says
what they may decide. Without an index, nothing changes.

**Decisions** (`plan_archives`). With a subject selection, an index
that is trusted (`trusted`: "match", or "assumed" for a local copy that
the harvest keeps) may decide two things before anything is downloaded:
an archive that holds no selected subject, and no member of no subject
that the harvest needs (`ArchiveIndexes.needs`), is skipped; and, when
every archive of a source's listing is indexed and trusted (and the
source says that its subjects are all in its archives), a `--sub` that
none of them holds is an error, as for a hosted listing. A real harvest
asks the host for the archives whose index may decide something
(`decisive`; one HEAD each, as a dry run does), and only then.

```python
indexes = CoRR().archive_indexes()        # index/corr/ of its package
index = indexes.get("BMB_1_0003001_0003042.tar.gz")
index.match(size=2_700_000_000, etag='"abc"')      # "match" or "stale"
```
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import copy
import datetime
import gzip
import json
import os
import secrets
import stat
import tarfile
import time
import zipfile
from dataclasses import dataclass, field
from email.utils import parsedate_to_datetime
from logging import getLogger
from pathlib import Path
from typing import IO, Callable, Iterable, Iterator, NamedTuple
from urllib.parse import urlparse

import aiohttp
from humanize import naturalsize

from brainspresso.bids.select import match_labels
from brainspresso.utils.archive import is_unsafe, member_parts

lg = getLogger(__name__)

__all__ = [
    "SCHEMA",
    "SUFFIX",
    "MATCH",
    "ASSUMED",
    "STALE",
    "UNKNOWN",
    "IndexMember",
    "ArchiveIndex",
    "ArchiveIndexes",
    "IndexFileError",
    "LOCAL",
    "archive_format",
    "is_archive",
    "index_path",
    "tar_members",
    "zip_members",
    "host_metadata",
    "attach_indexes",
    "probe_entries",
    "trusted",
    "selects_subjects",
    "holds_selected",
    "decisive",
    "plan_archives",
    "unchecked_note",
    "is_archive_entry",
    "SKIPPED",
    "skip_record",
    "skipped_archives",
    "dry_run_lines",
    "info_lines",
]

#: Version of the file format
SCHEMA = 1
#: Suffix of an index file (`<archive name>.json.gz`)
SUFFIX = ".json.gz"

#: `ArchiveIndex.match` results
MATCH, ASSUMED, STALE, UNKNOWN = "match", "assumed", "stale", "unknown"
#: Archives that harvests skipped, in the state folder of a dataset
#: (`skipped_archives`)
SKIPPED = "skipped_archives.json"
#: `meta["index_copy"]` of an entry whose index was checked against the
#: local copy that the harvest keeps (not the host copy)
LOCAL = "local"

# archive suffix -> format
FORMATS = {
    ".tar.gz": "tar.gz",
    ".tgz": "tar.gz",
    ".tar": "tar",
    ".tar.bz2": "tar.bz2",
    ".tbz2": "tar.bz2",
    ".tar.xz": "tar.xz",
    ".txz": "tar.xz",
    ".zip": "zip",
}

# HEAD requests of `probe_entries`: per request, at once, in all
PROBE_TIMEOUT = aiohttp.ClientTimeout(total=20, sock_connect=10, sock_read=15)
PROBE_JOBS = 8
PROBE_BUDGET = 60.0

#: A subject function: `(normalised member parts, archive name) -> label`
SubjectOf = Callable[[tuple, str], "str | None"]
#: Whether a harvest needs a member of no subject:
#: `(normalised member parts, archive name, wants) -> bool`
NeedsOf = Callable[[tuple, str, Callable], bool]


class IndexFileError(ValueError):
    """An index file that cannot be read (format, schema, name)."""


class TruncatedArchive(ValueError):
    """An archive whose data ends before its end-of-archive marker."""


def archive_format(name: str) -> str | None:
    """
    Format of an archive, from its name.

    Parameters
    ----------
    name : str
        File name (`ABIDEII-KUL_3.tar.gz`)

    Returns
    -------
    str | None
        "tar", "tar.gz", "tar.bz2", "tar.xz" or "zip"; None if the name
        is not that of an archive
    """
    lower = name.lower()
    for suffix in sorted(FORMATS, key=len, reverse=True):
        if lower.endswith(suffix):
            return FORMATS[suffix]
    return None


def is_archive(name: str) -> bool:
    """Whether a file name is that of an archive (`archive_format`)."""
    return archive_format(name) is not None


def index_path(folder: str | os.PathLike, name: str) -> Path:
    """Path of the index of archive `name` in `folder`."""
    return Path(folder) / f"{name}{SUFFIX}"


# ----------------------------------------------------------------------
#   Format
# ----------------------------------------------------------------------


class IndexMember(NamedTuple):
    """A member of an archive: path as stored, size, offset."""

    path: str
    size: int
    offset: int

    @property
    def parts(self) -> tuple[str, ...] | None:
        """Normalised parts of the path (`utils.archive.member_parts`)."""
        return member_parts(self.path)

    @property
    def unsafe(self) -> bool:
        """Whether its name may point outside a folder (`is_unsafe`).

        A roast never extracts such a member: it is listed in the index
        (as stored) but counted in no subject and no selection.
        """
        return is_unsafe(self.path)


def _utc(value) -> datetime.datetime | None:
    """Read an ISO or HTTP date as an aware UTC datetime (to the second)."""
    if value is None or value == "":
        return None
    if isinstance(value, str):
        try:
            value = datetime.datetime.fromisoformat(
                value.replace("Z", "+00:00")
            )
        except ValueError:
            try:
                value = parsedate_to_datetime(value)
            except (TypeError, ValueError):
                return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=datetime.timezone.utc)
    return value.astimezone(datetime.timezone.utc).replace(microsecond=0)


def _iso(value: datetime.datetime | None) -> str | None:
    value = _utc(value)
    return None if value is None else value.strftime("%Y-%m-%dT%H:%M:%SZ")


def _etag(value: str | None) -> str | None:
    """ETag without its weak prefix and quotes (None if empty)."""
    if not value:
        return None
    value = value.strip()
    if value.startswith("W/"):
        value = value[2:]
    return value.strip('"') or None


@dataclass
class ArchiveIndex:
    """
    The members of one archive (see the module docstring).

    Parameters
    ----------
    name : str
        File name of the archive
    size : int
        Size of the archive, in bytes
    members : list[IndexMember]
        Regular files, in archive order
    url : str, optional
        Where it was read from (None: a local copy)
    etag : str, optional
        ETag of the host copy (as sent, quotes included)
    last_modified : datetime, optional
        Last-Modified time of the host copy
    format : str, optional
        "tar", "tar.gz", "zip"... (`archive_format`)
    built : dict
        `{"date", "brainspresso", "by"}`: when and how it was built
    """

    name: str
    size: int
    members: list[IndexMember] = field(default_factory=list)
    url: str | None = None
    etag: str | None = None
    last_modified: datetime.datetime | None = None
    format: str | None = None
    built: dict = field(default_factory=dict)

    def __post_init__(self):
        """Normalise members and dates."""
        self.members = [
            m if isinstance(m, IndexMember) else IndexMember(*m)
            for m in self.members
        ]
        self.last_modified = _utc(self.last_modified)
        if self.format is None:
            self.format = archive_format(self.name)

    # ------------------------------------------------------------------
    #   Serialisation
    # ------------------------------------------------------------------
    def to_json(self) -> dict:
        """Return the JSON document of the index."""
        archive = {
            "name": self.name,
            "url": self.url,
            "size": self.size,
            "etag": self.etag,
            "last_modified": _iso(self.last_modified),
            "format": self.format,
        }
        return {
            "schema": SCHEMA,
            "archive": archive,
            "built": dict(self.built),
            "members": [list(m) for m in self.members],
        }

    @classmethod
    def from_json(cls, doc: dict) -> "ArchiveIndex":
        """
        Read the JSON document of an index.

        Parameters
        ----------
        doc : dict
            Parsed JSON

        Returns
        -------
        ArchiveIndex

        Raises
        ------
        IndexFileError
            If the document is not an index of a known schema.
        """
        if not isinstance(doc, dict) or "archive" not in doc:
            raise IndexFileError("not an archive index")
        schema = doc.get("schema")
        if schema != SCHEMA:
            raise IndexFileError(
                f"index schema {schema!r}, this brainspresso reads "
                f"{SCHEMA} (built by a newer version?)"
            )
        try:
            archive = doc["archive"]
            members = [
                IndexMember(str(p), int(s), int(o))
                for p, s, o in doc.get("members", [])
            ]
            return cls(
                name=str(archive["name"]),
                size=int(archive["size"]),
                members=members,
                url=archive.get("url"),
                etag=archive.get("etag"),
                last_modified=archive.get("last_modified"),
                format=archive.get("format"),
                built=dict(doc.get("built") or {}),
            )
        except (KeyError, TypeError, ValueError) as e:
            raise IndexFileError(f"malformed index ({e})") from e

    def dumps(self) -> bytes:
        """
        Return the index file: gzipped JSON, reproducible.

        The same index gives the same bytes (no gzip time stamp, sorted
        keys, one member per line), so that a rebuild that finds the
        same members leaves the bundled file unchanged.
        """
        doc = self.to_json()
        members = doc.pop("members")
        head = json.dumps(doc, sort_keys=True, separators=(",", ":"))
        lines = ",\n".join(
            json.dumps(m, separators=(",", ":")) for m in members
        )
        text = f'{head[:-1]},"members":[\n{lines}\n]}}\n'
        return gzip.compress(text.encode(), mtime=0)

    @classmethod
    def loads(cls, data: bytes) -> "ArchiveIndex":
        """Read an index file (`dumps`); raises `IndexFileError`."""
        try:
            doc = json.loads(gzip.decompress(data))
        except (OSError, EOFError, ValueError) as e:
            raise IndexFileError(f"not a gzipped JSON file ({e})") from e
        return cls.from_json(doc)

    @classmethod
    def load(cls, path) -> "ArchiveIndex":
        """
        Read an index file.

        Parameters
        ----------
        path : path | importlib.resources.abc.Traversable
            `<archive name>.json.gz`

        Returns
        -------
        ArchiveIndex

        Raises
        ------
        IndexFileError
            If the file is not an index, or names another archive.
        OSError
            If it cannot be read.
        """
        if isinstance(path, (str, os.PathLike)):
            path = Path(path)
        with path.open("rb") as f:
            index = cls.loads(f.read())
        filename = path.name
        if filename != f"{index.name}{SUFFIX}":
            raise IndexFileError(f"{filename}: index of {index.name!r}")
        return index

    def dump(self, folder: str | os.PathLike) -> Path:
        """
        Write the index to `<folder>/<name>.json.gz`, atomically.

        Parameters
        ----------
        folder : path
            Index folder (created if needed)

        Returns
        -------
        Path
            The index file
        """
        dst = index_path(folder, self.name)
        dst.parent.mkdir(parents=True, exist_ok=True)
        tmp = dst.with_name(f".{dst.name[:40]}.{secrets.token_hex(8)}.part")
        try:
            tmp.write_bytes(self.dumps())
            os.replace(tmp, dst)
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise
        return dst

    # ------------------------------------------------------------------
    #   Keying
    # ------------------------------------------------------------------
    def match(
        self,
        size: int | None = None,
        etag: str | None = None,
        last_modified=None,
    ) -> str:
        """
        Whether the index describes a copy of its archive.

        Parameters
        ----------
        size : int, optional
            Size of the copy
        etag : str, optional
            Its ETag (host copy)
        last_modified : datetime | str, optional
            Its Last-Modified time (host copy)

        Returns
        -------
        {"match", "assumed", "stale", "unknown"}
            "match": the sizes and the ETags (else the Last-Modified
            times) agree; "assumed": the sizes agree and there is no
            validator on both sides; "stale": they differ; "unknown":
            no size
        """
        return self.compare(size, etag, last_modified)[0]

    def compare(
        self,
        size: int | None = None,
        etag: str | None = None,
        last_modified=None,
    ) -> tuple[str, str]:
        """`match`, with the reason (for messages)."""
        if size is None:
            # (an ETag alone identifies a host copy)
            mine, theirs = _etag(self.etag), _etag(etag)
            if mine and theirs:
                if mine != theirs:
                    return STALE, f"ETag {etag} instead of {self.etag}"
                return MATCH, "ETag"
            return UNKNOWN, "size of the copy unknown"
        if int(size) != self.size:
            return STALE, f"size {size} instead of {self.size}"
        mine, theirs = _etag(self.etag), _etag(etag)
        if mine and theirs:
            if mine != theirs:
                return STALE, f"ETag {etag} instead of {self.etag}"
            return MATCH, "size and ETag"
        mine, theirs = self.last_modified, _utc(last_modified)
        if mine and theirs:
            if mine != theirs:
                return STALE, (
                    f"modified {_iso(theirs)} instead of {_iso(mine)}"
                )
            return MATCH, "size and Last-Modified"
        return ASSUMED, "size only"

    def match_file(self, path: str | os.PathLike) -> str:
        """`match` for a local copy (name and size)."""
        path = Path(path)
        if path.name != self.name:
            return STALE
        try:
            return self.match(path.stat().st_size)
        except OSError:
            return UNKNOWN

    def verify_file(self, path: str | os.PathLike) -> str:
        """
        `match` for a local copy, by name, size and modification time.

        Stricter than `match_file` (name and size: "assumed", enough to
        keep a copy instead of downloading it again): "match" only if
        the copy's mtime is the `last_modified` of the indexed host copy,
        as a harvest leaves a downloaded file (the downloader sets the
        host's Last-Modified). A copy of another content with the same
        size (an archive re-packed with a subject more) has another
        mtime: "stale"; "assumed" without an indexed `last_modified`.

        Parameters
        ----------
        path : path
            The local copy

        Returns
        -------
        {"match", "assumed", "stale", "unknown"}
        """
        path = Path(path)
        if path.name != self.name:
            return STALE
        try:
            stat = path.stat()
        except OSError:
            return UNKNOWN
        mtime = datetime.datetime.fromtimestamp(
            stat.st_mtime, datetime.timezone.utc
        )
        return self.match(stat.st_size, last_modified=mtime)

    # ------------------------------------------------------------------
    #   Queries
    # ------------------------------------------------------------------
    @property
    def uncompressed(self) -> int:
        """Sum of the member sizes."""
        return sum(m.size for m in self.members)

    @property
    def unsafe(self) -> list[IndexMember]:
        """Members whose names a roast refuses (`IndexMember.unsafe`)."""
        return [m for m in self.members if m.unsafe]

    def subjects(
        self, subject: SubjectOf
    ) -> dict[str | None, list[IndexMember]]:
        """
        Members per subject (members of unsafe names left out).

        Parameters
        ----------
        subject : callable(parts, archive) -> str | None
            Subject label of a member (its normalised parts, and the
            name of this archive), None for files of no subject
            (`Dataset.index_subject`)

        Returns
        -------
        dict[str | None, list[IndexMember]]
            Members of each label (None: of no subject), in archive
            order
        """
        out: dict[str | None, list[IndexMember]] = {}
        for member in self.members:
            if member.unsafe:
                continue
            parts = member.parts
            label = subject(parts, self.name) if parts else None
            out.setdefault(label, []).append(member)
        return out

    def select(self, subject: SubjectOf, selection=None) -> list[IndexMember]:
        """
        Members of the selected subjects, and those of no subject.

        Members of unsafe names are never selected.

        Parameters
        ----------
        subject : callable(parts, archive) -> str | None
            Subject label of a member
        selection : Selection, optional
            `keeps_subject(label)`; None: every subject

        Returns
        -------
        list[IndexMember]
        """
        if selection is None:
            return [m for m in self.members if not m.unsafe]
        out = []
        for label, members in self.subjects(subject).items():
            if label is None or selection.keeps_subject(label):
                out += members
        out.sort(key=lambda m: m.offset)
        return out


# ----------------------------------------------------------------------
#   Bundled indexes of a dataset
# ----------------------------------------------------------------------


def _no_subject(parts: tuple[str, ...], archive: str) -> str | None:
    return None


def _needed(parts: tuple[str, ...], archive: str, wants) -> bool:
    return True


class ArchiveIndexes:
    """
    The bundled indexes of a dataset (one file per archive).

    Files are read when first asked for. An unreadable file is reported
    once and ignored (the archive behaves as without an index).

    Parameters
    ----------
    folder : path | Traversable | None
        Index folder (`<dataset package>/index`); None or missing: no
        index
    subject : callable(parts, archive) -> str | None
        Subject of a member (`Dataset.index_subject`); None: subjects
        unknown (`knows_subjects` false: the indexes decide nothing for
        a subject selection)
    needs : callable(parts, archive, wants) -> bool
        Whether a harvest of the wanted keys needs a member of no
        subject, whatever subjects are selected (`Dataset.index_needs`;
        default: yes, so that an archive with such members is never
        skipped)
    skip : bool
        Whether a harvest may skip an archive that holds nothing it
        needs (`Dataset.index_skip`); `--sub` errors do not depend on it
    """

    def __init__(
        self,
        folder=None,
        subject: SubjectOf | None = None,
        needs: NeedsOf | None = None,
        skip: bool = True,
    ):
        self.folder = folder
        self.knows_subjects = subject is not None
        self.subject = subject or _no_subject
        self.needs = needs or _needed
        self.skip = skip
        self._cache: dict[str, ArchiveIndex | None] = {}
        self._names: dict[str, object] | None = None
        self._subjects: dict[str, tuple] = {}

    def __repr__(self):
        """Represent the indexes by their folder and number."""
        return f"ArchiveIndexes({str(self.folder)!r}, {len(self)} archives)"

    def _files(self) -> dict[str, object]:
        if self._names is None:
            names = {}
            folder = self.folder
            if folder is not None and not hasattr(folder, "iterdir"):
                folder = Path(folder)
            try:
                if folder is not None and folder.is_dir():
                    for item in folder.iterdir():
                        if item.name.endswith(
                            SUFFIX
                        ) and not item.name.startswith("."):
                            names[item.name[: -len(SUFFIX)]] = item
            except OSError as e:
                lg.warning(f"Archive indexes in {folder}: {e}")
            self._names = dict(sorted(names.items()))
        return self._names

    def names(self) -> list[str]:
        """Names of the archives that have an index."""
        return list(self._files())

    def __len__(self) -> int:
        """Return the number of indexed archives."""
        return len(self._files())

    def __bool__(self) -> bool:
        """Whether any archive has an index."""
        return bool(self._files())

    def __contains__(self, name: str) -> bool:
        """Whether archive `name` has an index."""
        return name in self._files()

    def get(self, name: str) -> ArchiveIndex | None:
        """
        Index of an archive.

        Parameters
        ----------
        name : str
            File name of the archive

        Returns
        -------
        ArchiveIndex | None
            None if it has none, or if its file cannot be read
        """
        if name not in self._cache:
            item = self._files().get(name)
            index = None
            if item is not None:
                try:
                    index = ArchiveIndex.load(item)
                except (IndexFileError, OSError) as e:
                    lg.warning(f"{name}: archive index ignored ({e})")
            self._cache[name] = index
        return self._cache[name]

    def __iter__(self) -> Iterator[ArchiveIndex]:
        """Iterate over the readable indexes, by archive name."""
        for name in self.names():
            index = self.get(name)
            if index is not None:
                yield index

    def for_file(self, path: str | os.PathLike) -> ArchiveIndex | None:
        """Index of a local archive, if its name and size match."""
        index = self.get(Path(path).name)
        if index is None or index.match_file(path) not in (MATCH, ASSUMED):
            return None
        return index

    def subjects_of(self, index: ArchiveIndex) -> dict[str | None, list]:
        """`index.subjects(self.subject)`, computed once per archive."""
        cached = self._subjects.get(index.name)
        if cached is None or cached[0] is not index:
            cached = (index, index.subjects(self.subject))
            self._subjects[index.name] = cached
        return cached[1]

    def labels_of(self, index: ArchiveIndex) -> set[str]:
        """Subject labels of an archive (`subjects_of`, without None)."""
        return {k for k in self.subjects_of(index) if k is not None}


# ----------------------------------------------------------------------
#   Building (`scripts/make_archive_index.py`)
# ----------------------------------------------------------------------


def _magic(fileobj: IO[bytes], n: int) -> bytes:
    """Return the first bytes of a stream, without consuming them."""
    peek = getattr(fileobj, "peek", None)
    if peek is not None:
        return peek(n)[:n]
    if fileobj.seekable():
        pos = fileobj.tell()
        data = fileobj.read(n)
        fileobj.seek(pos)
        return data
    raise TypeError("tar_members needs a buffered or seekable stream")


def tar_members(fileobj: IO[bytes]) -> list[IndexMember]:
    """
    Members of a tarball read as a stream (`tarfile` "r|").

    A gzipped one is read through `gzip.GzipFile` (several gzip members,
    as `cat a.gz b.gz` makes, are one stream, as a roast reads them;
    zero padding after the last one is ignored); other compressions
    are detected by `tarfile` ("r|*"). The tar data must end with its
    end-of-archive block: a tarball that ends at a member boundary is
    truncated, not complete.

    Parameters
    ----------
    fileobj : file
        Readable binary stream (compressed or not), buffered (`peek`)
        or seekable; it is read forward only, to the end of the tar
        data, and left open

    Returns
    -------
    list[IndexMember]
        Regular files, in archive order (offset: of the member's header
        in the uncompressed stream)

    Raises
    ------
    TruncatedArchive
        If the tar data ends without an end-of-archive block.
    tarfile.ReadError, EOFError, OSError
        If the archive cannot be read.
    """
    out = []
    with contextlib.ExitStack() as stack:
        if _magic(fileobj, 2) == b"\x1f\x8b":
            fileobj = stack.enter_context(
                gzip.GzipFile(fileobj=fileobj, mode="rb")
            )
            mode = "r|"
        else:
            mode = "r|*"
        tar = stack.enter_context(tarfile.open(fileobj=fileobj, mode=mode))
        for info in tar:
            if info.isreg():
                out.append(IndexMember(info.name, info.size, info.offset))
        # the iteration ends on a zero block (read: the position is past
        # it) or at the end of the data (no block read)
        if tar.fileobj.tell() < tar.offset + tarfile.BLOCKSIZE:
            raise TruncatedArchive(
                f"the tar data ends at byte {tar.fileobj.tell()} without "
                f"an end-of-archive block"
            )
    return out


def zip_members(fileobj: IO[bytes]) -> list[IndexMember]:
    """
    Members of a zip file (from its central directory).

    Parameters
    ----------
    fileobj : file
        Seekable binary file (a range reader for a remote one)

    Returns
    -------
    list[IndexMember]
        Regular files, in archive order (offset: of the member's local
        header)
    """
    out = []
    with zipfile.ZipFile(fileobj) as zf:
        for info in zf.infolist():
            kind = stat.S_IFMT(info.external_attr >> 16)  # (0: unknown)
            if info.is_dir() or kind not in (0, stat.S_IFREG):
                continue  # (folders, links...)
            out.append(
                IndexMember(info.filename, info.file_size, info.header_offset)
            )
    out.sort(key=lambda m: m.offset)
    return out


# ----------------------------------------------------------------------
#   Use: entries of a listing
# ----------------------------------------------------------------------


def host_metadata(entry) -> dict:
    """`{size, etag, last_modified}` of a `RemoteEntry`."""
    return {
        "size": entry.size,
        "etag": entry.meta.get("etag"),
        "last_modified": entry.mtime,
    }


async def _probe(entries, insecure: bool, budget: float) -> list[dict | None]:
    # (imported here: download.remote imports requests and aiohttp
    # sessions, not needed until an index is checked)
    from brainspresso.download.remote import RemoteFile  # noqa: PLC0415
    from brainspresso.download.session import new_session  # noqa: PLC0415

    limit = asyncio.Semaphore(PROBE_JOBS)
    dead: set[str] = set()  # hosts that could not be reached
    deadline = time.monotonic() + budget
    out: list[dict | None] = [None] * len(entries)
    async with new_session(timeout=PROBE_TIMEOUT) as session:

        async def one(i, entry):
            host = urlparse(entry.url).netloc
            async with limit:
                if host in dead or time.monotonic() > deadline:
                    return
                try:
                    out[i] = await RemoteFile(
                        entry.url,
                        session=session,
                        insecure=insecure,
                    ).stat(strict=True)
                except (
                    aiohttp.ClientConnectionError,
                    asyncio.TimeoutError,
                ) as e:
                    if not isinstance(e, aiohttp.ServerDisconnectedError):
                        dead.add(host)  # (no other request to it)
                    lg.debug(f"HEAD {entry.url}: {e}")
                except Exception as e:  # (a probe never fails a run)
                    lg.debug(f"HEAD {entry.url}: {e}")

        tasks = [
            asyncio.ensure_future(one(i, e)) for i, e in enumerate(entries)
        ]
        done, pending = await asyncio.wait(tasks, timeout=budget)
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.wait(pending)
            lg.info(
                f"{len(pending)} indexed archives not checked in "
                f"{budget:.0f} s"
            )
    return out


def probe_entries(
    entries, insecure: bool = False, budget: float = PROBE_BUDGET
) -> list[dict | None]:
    """
    Size, ETag and Last-Modified of remote files (one HEAD each).

    No credentials are sent; at most `PROBE_JOBS` requests at once. A
    failed request gives None; after a host could not be reached, its
    other files are not asked for; whatever is not answered within
    `budget` seconds gives None.

    Parameters
    ----------
    entries : list[RemoteEntry]
        Entries with a URL
    insecure : bool
        Do not verify TLS certificates
    budget : float
        Seconds for all the requests

    Returns
    -------
    list[dict | None]
        `{size, etag, last_modified}` of each entry
    """
    entries = list(entries)
    if not entries:
        return []
    lg.info(
        f"Checking {len(entries)} indexed archive"
        f"{'s' if len(entries) != 1 else ''} against the host"
    )
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(_probe(entries, insecure, budget))
    # (called from a running loop: in a thread of its own)
    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        return pool.submit(
            asyncio.run, _probe(entries, insecure, budget)
        ).result()


def is_archive_entry(entry) -> bool:
    """Whether an entry is an archive file to download."""
    return (
        bool(entry.path)
        and not entry.path.endswith("/")
        and entry.meta.get("content") is None
        and is_archive(entry.name)
    )


def attach_indexes(
    entries: Iterable,
    indexes: ArchiveIndexes | None,
    *,
    probe: bool = False,
    insecure: bool = False,
    source: str = "",
    local: Callable | None = None,
    decide: Callable | None = None,
) -> list:
    """
    Attach their index to the entries of indexed archives.

    An entry whose name has an index that is not stale gets a copy with
    `meta["index"]` (the `ArchiveIndex`) and `meta["index_match"]`:
    "match" (size and a validator agree), "assumed" (the sizes agree, no
    validator to compare) or "unknown" (not checked: the listing gives
    no size, and no probe or a failed one). A stale index is reported
    once per archive and not attached: the archive is as without one.
    An index checked against the local copy that the harvest keeps
    (`local`) is "assumed", with `meta["index_copy"] = "local"`, and
    its host copy is not asked for.

    What may be decided from an index depends on how it was checked
    (`trusted`): a report (`--dry-run`) may show any of them, saying
    which; skipping an archive (no selected subject in it) and `--sub`
    errors rely only on "match", or on "assumed" for a local copy,
    never on "unknown" nor on "assumed" for a host copy.

    Parameters
    ----------
    entries : iterable[RemoteEntry]
        Entries of a listing
    indexes : ArchiveIndexes | None
        Bundled indexes of the dataset
    probe : bool
        Ask the host (one HEAD request, no credentials) for the size and
        validators of the indexed archives that the listing gives no
        size for (a dry run); the probe fills `size`, `mtime` and
        `meta["etag"]`
    decide : callable(entries, found) -> iterable[int], optional
        Positions of the indexed entries whose index may decide
        something (`found`: `{position: ArchiveIndex}`; `decisive`):
        those are asked for too (with or without `probe`) when the
        listing gives no size or no validator (ETag, Last-Modified), so
        that they can be "match"
    insecure : bool
        Do not verify TLS certificates (probe)
    source : str
        Name of the source (messages)
    local : callable(RemoteEntry) -> path | None, optional
        Local copy of an entry that the harvest keeps (not downloaded
        again, `--if-exists skip`), if any

    Returns
    -------
    list[RemoteEntry]
        The entries (indexed ones are copies)
    """
    entries = list(entries)
    if not indexes:
        return entries
    found = {}
    for i, entry in enumerate(entries):
        if (
            entry.path
            and not entry.path.endswith("/")
            and entry.name in indexes
        ):
            index = indexes.get(entry.name)
            if index is not None:
                entry = copy.copy(entry)
                entry.meta = dict(entry.meta)
                entry.digests = dict(entry.digests)
                entries[i] = entry
                found[i] = index
    on_disk = set()
    if local is not None:
        for i, index in found.items():
            path = local(entries[i])
            if path is not None and index.match_file(path) in (MATCH, ASSUMED):
                on_disk.add(i)
    asked = set(decide(entries, found)) if decide is not None else set()
    todo = []
    for i in found:
        entry = entries[i]
        if i in on_disk or not entry.url:
            continue
        validated = entry.meta.get("etag") or entry.mtime
        if (probe and entry.size is None) or (
            i in asked and (entry.size is None or not validated)
        ):
            todo.append(i)
    if todo:
        for i, info in zip(
            todo, probe_entries([entries[i] for i in todo], insecure)
        ):
            if not info:
                continue
            entry = entries[i]
            if info.get("size") is not None:
                entry.size = info["size"]
            entry.mtime = entry.mtime or info.get("last_modified")
            if info.get("etag"):
                entry.meta.setdefault("etag", info["etag"])
    prefix = f"{source}: " if source else ""
    warned = set()
    for i, index in found.items():
        entry = entries[i]
        if i in on_disk:
            entry.meta["index"] = index
            entry.meta["index_match"] = ASSUMED
            entry.meta["index_copy"] = LOCAL
            continue
        status, why = index.compare(**host_metadata(entry))
        if status != STALE:
            entry.meta["index"] = index
            entry.meta["index_match"] = status
            if status == UNKNOWN:
                lg.debug(
                    f"{prefix}{entry.name}: the bundled index is not "
                    f"checked against the host ({why})"
                )
        else:
            if entry.name not in warned:
                warned.add(entry.name)
                lg.warning(
                    f"{prefix}{entry.name}: the bundled index does not "
                    f"match the host copy ({why}); it is not used: what "
                    f"the archive holds is only known once it is "
                    f"downloaded"
                )
    return entries


# ----------------------------------------------------------------------
#   Decisions: archives to skip, `--sub` errors
# ----------------------------------------------------------------------


def trusted(entry) -> bool:
    """
    Whether the index attached to an entry may decide what is fetched.

    Parameters
    ----------
    entry : RemoteEntry
        An entry of `attach_indexes`

    Returns
    -------
    bool
        True if its index matches the host copy ("match": size and a
        validator), or the local copy that the harvest keeps; never for
        "unknown" (not checked) nor "assumed" for a host copy (a size
        alone does not tell a replaced archive)
    """
    if entry.meta.get("index") is None:
        return False
    return (
        entry.meta.get("index_match") == MATCH
        or entry.meta.get("index_copy") == LOCAL
    )


def selects_subjects(selection) -> bool:
    """Whether a selection keeps only some subjects (`--sub`...)."""
    return selection is not None and bool(
        getattr(selection, "sub", None)
        or getattr(selection, "exclude_sub", None)
    )


def _wants_all(key) -> bool:
    return True


def holds_selected(
    index: ArchiveIndex, indexes: ArchiveIndexes, selection=None, wants=None
) -> bool:
    """
    Whether an archive holds members that a harvest needs.

    Parameters
    ----------
    index : ArchiveIndex
        Index of the archive
    indexes : ArchiveIndexes
        Indexes of the dataset (`subject`, `needs`)
    selection : Selection, optional
        Subject selection (None: every subject)
    wants : callable(key) -> bool, optional
        Wanted keys of the harvest

    Returns
    -------
    bool
        True if a member is of a selected subject, or of no subject and
        needed for the wanted keys (`ArchiveIndexes.needs`); members of
        unsafe names never count (a roast does not extract them)
    """
    wants = wants or _wants_all
    for label, members in indexes.subjects_of(index).items():
        if label is None:
            if any(
                indexes.needs(m.parts or (), index.name, wants)
                for m in members
            ):
                return True
        elif selection is None or selection.keeps_subject(label):
            return True
    return False


def _complete(entries, indexed, selection) -> list[int] | None:
    """Positions of the archives, if they may decide `--sub` errors."""
    if not getattr(selection, "sub", None):
        return None
    archives = [i for i, e in enumerate(entries) if is_archive_entry(e)]
    if not archives or any(i not in indexed for i in archives):
        return None
    return archives


def decisive(
    entries: list,
    found: dict,
    indexes: ArchiveIndexes,
    selection=None,
    wants=None,
    *,
    complete: bool = False,
    named: Callable | None = None,
) -> list[int]:
    """
    Indexed entries whose check may change what a harvest fetches.

    It is what a harvest asks the host for (`attach_indexes`
    `decide`): nothing without a subject selection, or if the subjects
    of the indexes are unknown; else the archives that hold nothing the
    harvest needs (they may be skipped), and, when the indexes may
    decide `--sub` errors (`complete`, every archive of the listing
    indexed) and a selected subject is in none of them, every archive.

    Parameters
    ----------
    entries : list[RemoteEntry]
        Entries of the listing
    found : dict[int, ArchiveIndex]
        Index of the indexed entries, by position
    indexes : ArchiveIndexes
        Indexes of the dataset
    selection : Selection, optional
        Subject selection
    wants : callable(key) -> bool, optional
        Wanted keys
    complete : bool
        The source holds all its subjects in its archives
        (`Source.subjects_in_archives`)
    named : callable(RemoteEntry) -> bool, optional
        Archives that the user named (`Source.named_archive`): never
        skipped

    Returns
    -------
    list[int]
        Positions of the entries to check
    """
    if not selects_subjects(selection) or not indexes.knows_subjects:
        return []
    out = set()
    if indexes.skip:
        out = {
            i
            for i, index in found.items()
            if not (named and named(entries[i]))
            and not holds_selected(index, indexes, selection, wants)
        }
    archives = _complete(entries, found, selection) if complete else None
    if archives is not None:
        labels = set().union(*(indexes.labels_of(found[i]) for i in archives))
        # (a glob label is held if it matches a label of the archives)
        if any(not match_labels(labels, [label]) for label in selection.sub):
            out.update(archives)
    return sorted(out)


def plan_archives(
    entries: Iterable,
    indexes: ArchiveIndexes | None,
    selection=None,
    wants=None,
    *,
    complete: bool = False,
    named: Callable | None = None,
) -> tuple[list, list, set | None]:
    """
    Decide from the trusted indexes what a harvest fetches.

    Parameters
    ----------
    entries : iterable[RemoteEntry]
        Entries of the harvest (`attach_indexes`)
    indexes : ArchiveIndexes | None
        Indexes of the dataset
    selection : Selection, optional
        Subject selection
    wants : callable(key) -> bool, optional
        Wanted keys
    complete : bool
        The source holds all its subjects in its archives (the other
        files of its listing are dataset files: phenotypes, documents),
        so that the indexes of its archives tell its subjects
    named : callable(RemoteEntry) -> bool, optional
        Archives that the user named (`--discs`, `--parts`): never
        skipped

    Returns
    -------
    kept : list[RemoteEntry]
        Entries to fetch, in order
    skipped : list[RemoteEntry]
        Archives whose trusted index holds nothing the harvest needs
        (`holds_selected`); none without a subject selection, an
        unknown subject function or with `indexes.skip` false
    found : set[str] | None
        Subjects of the archives of the listing, if they may decide
        `--sub` errors (`check_selected_subjects`): `complete`, a
        `--sub`, and every archive indexed and trusted; else None
    """
    entries = list(entries)
    if (
        indexes is None
        or not indexes.knows_subjects
        or not selects_subjects(selection)
    ):
        return entries, [], None
    found = None
    trust = {i for i, e in enumerate(entries) if trusted(e)}
    archives = _complete(entries, trust, selection) if complete else None
    if archives is not None:
        found = set().union(
            *(indexes.labels_of(entries[i].meta["index"]) for i in archives)
        )
    kept, skipped = [], []
    for i, entry in enumerate(entries):
        if (
            indexes.skip
            and i in trust
            and not (named and named(entry))
            and not holds_selected(
                entry.meta["index"], indexes, selection, wants
            )
        ):
            skipped.append(entry)
        else:
            kept.append(entry)
    return kept, skipped, found


def unchecked_note(
    entries: Iterable,
    indexes: ArchiveIndexes | None,
    selection=None,
    *,
    complete: bool = False,
) -> str | None:
    """
    Say what a subject selection could not decide (one warning).

    Parameters
    ----------
    entries : iterable[RemoteEntry]
        Entries of the harvest (`attach_indexes`)
    indexes : ArchiveIndexes | None
        Indexes of the dataset
    selection : Selection, optional
        Subject selection
    complete : bool
        The source holds all its subjects in its archives

    Returns
    -------
    str | None
        None if every archive has a trusted index (or there is no
        subject selection, or the subjects of the indexes are unknown);
        else how many archives are downloaded whole, and, for a complete
        source, the selected subjects that no trusted index holds
    """
    if (
        indexes is None
        or not indexes.knows_subjects
        or not selects_subjects(selection)
    ):
        return None
    archives = [e for e in entries if is_archive_entry(e)]
    unchecked = [e for e in archives if not trusted(e)]
    if not unchecked:
        return None
    text = (
        f"the subject selection is not applied to "
        f"{_count(len(unchecked), 'archive', len(archives))} (no "
        f"bundled index, or one that does not match the host copy or "
        f"could not be checked against it): "
        f"{'they are' if len(unchecked) != 1 else 'it is'} "
        f"downloaded whole"
    )
    wanted = {str(s) for s in getattr(selection, "sub", None) or ()}
    if complete and wanted:
        labels = set().union(
            *(
                indexes.labels_of(e.meta["index"])
                for e in archives
                if trusted(e)
            )
        )
        missing = sorted(wanted - labels)
        if missing:
            text += (
                f"; selected subjects in none of the checked "
                f"indexes: {', '.join(missing)}"
            )
    return text


def skip_record(entry, labels: Iterable[str], source: str = "") -> dict:
    """
    Return the record of an archive that a harvest skipped.

    Parameters
    ----------
    entry : RemoteEntry
        The skipped archive (a trusted index attached)
    labels : iterable[str]
        Subjects of its index
    source : str
        Name of the source

    Returns
    -------
    dict
        `{"source", "size", "etag", "index", "subjects"}`
    """
    index = entry.meta["index"]
    return {
        "source": source,
        "size": index.size,
        "etag": index.etag,
        "index": index.built.get("date"),
        "subjects": sorted(labels),
    }


def skipped_archives(layout) -> dict[str, dict]:
    """
    Return the archives that harvests skipped (by their index).

    Harvest records them (`Source.record_skipped`) in
    `<state>/skipped_archives.json`, and forgets an archive when it
    downloads it; a roast that misses one of them says it was not
    harvested instead of warning, if it selects none of its subjects.

    Parameters
    ----------
    layout : Layout
        Layout of the dataset (its `state` folder)

    Returns
    -------
    dict[str, dict]
        `{archive name: skip_record}`; empty if none, or unreadable
    """
    state = getattr(layout, "state", None)
    if state is None:
        return {}
    try:
        doc = json.loads((Path(state) / SKIPPED).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return (
        {str(k): v for k, v in doc.items() if isinstance(v, dict)}
        if isinstance(doc, dict)
        else {}
    )


# ----------------------------------------------------------------------
#   Reports (`harvest --dry-run`, `info`)
# ----------------------------------------------------------------------


def _size(n: int | None) -> str:
    return "?" if n is None else naturalsize(n)


def _count(n: int, word: str, of: int | None = None) -> str:
    """`3 members`, `1 member`, `0 of 1 member`."""
    last = n if of is None else of
    plural = word if last == 1 else word + "s"
    return f"{n} {plural}" if of is None else f"{n} of {of} {plural}"


def _subjects(n: int, of: int | None = None) -> str:
    return _count(n, "subject", of)


def dry_run_lines(
    entries: Iterable,
    selection=None,
    subject: Callable | None = None,
    skipped: Iterable = (),
    indexes: ArchiveIndexes | None = None,
) -> list[str]:
    """
    Describe what a roast reads from the indexed archives of a harvest.

    Parameters
    ----------
    entries : iterable[RemoteEntry]
        Entries of the harvest (`attach_indexes`)
    selection : Selection, optional
        Subject selection of the harvest
    subject : callable(parts, archive) -> str | None
        Subject of a member (`ArchiveIndexes.subject`)
    skipped : iterable[RemoteEntry]
        Archives that the harvest skips (`plan_archives`)
    indexes : ArchiveIndexes, optional
        Indexes of the dataset: their subject function, and the members
        per subject that they computed already (`subjects_of`)

    Returns
    -------
    list[str]
        Lines to print (none if no entry has an index)
    """
    if indexes is not None:
        subject = indexes.subject
        subjects_of = indexes.subjects_of
    else:
        subject = subject or _no_subject

        def subjects_of(index):
            return index.subjects(subject)

    rows, total, members, nbytes = [], 0, 0, 0

    def checked(entry) -> str:
        match = entry.meta.get("index_match")
        if entry.meta.get("index_copy") == LOCAL:
            return " (local copy, size checked)"
        if match == ASSUMED:
            return " (size checked only)"
        if match == UNKNOWN:
            return " (not checked against the host)"
        return ""

    def built(index) -> str:
        date = index.built.get("date")
        return f"; index of {date}" if date else ""

    for entry in entries:
        index = entry.meta.get("index")
        if index is None:
            continue
        per = subjects_of(index)
        labels = [k for k in per if k is not None]
        kept_labels = {
            label
            for label in labels
            if selection is None or selection.keeps_subject(label)
        }
        kept = sorted(
            (
                m
                for label, ms in per.items()
                if label is None or label in kept_labels
                for m in ms
            ),
            key=lambda m: m.offset,
        )
        size = sum(m.size for m in kept)
        text = (
            f"  {entry.name} ({_size(index.size)}): "
            f"{_count(len(kept), 'member', len(index.members))}, "
            f"{_size(size)} uncompressed"
        )
        if labels:
            text += ", " + _subjects(len(kept_labels), len(labels))
            if not kept_labels:
                text += " (none selected)"
        text += built(index)
        unsafe = len(index.unsafe)
        if unsafe:
            text += f"; {_count(unsafe, 'member')} of unsafe names skipped"
        rows.append(text + checked(entry))
        total += index.size
        members += len(kept)
        nbytes += size
    count = len(rows)
    skipped = [e for e in skipped if e.meta.get("index") is not None]
    for entry in skipped:
        index = entry.meta["index"]
        labels = {k for k in subjects_of(index) if k is not None}
        rows.append(
            f"  {entry.name} ({_size(index.size)}): skipped, no "
            f"selected subject in its {_subjects(len(labels))}"
            f"{built(index)}{checked(entry)}"
        )
    if not rows:
        return []
    summary = (
        f"{_count(count, 'indexed archive')}, {_size(total)}: "
        f"{_count(members, 'member')}, {_size(nbytes)} "
        f"uncompressed"
    )
    if skipped:
        summary += (
            f"; {_count(len(skipped), 'archive')} skipped "
            f"({_size(sum(e.meta['index'].size for e in skipped))}"
            f" not downloaded)"
        )
    return ["Indexed archives (members for this selection):", *rows, summary]


def info_lines(
    indexes: ArchiveIndexes | None, archives: Iterable = ()
) -> list[str]:
    """
    Describe the bundled indexes of a dataset, per key and archive.

    No request is sent: the indexes are not checked against the hosts
    here (`harvest --dry-run` does).

    Parameters
    ----------
    indexes : ArchiveIndexes | None
        Bundled indexes
    archives : iterable[RemoteEntry]
        Archives of the sources (`Source.archives`, with `meta["keys"]`)

    Returns
    -------
    list[str]
        Lines to print (none if there is no index)
    """
    if not indexes:
        return []
    keys: dict[str, list[str]] = {}
    declared = {}
    for entry in archives:
        if entry.name in declared:
            continue
        declared[entry.name] = entry
        for key in entry.meta.get("keys") or ("?",):
            keys.setdefault(key, []).append(entry.name)
    indexed = {index.name: index for index in indexes}
    if not indexed:
        return []
    other = [name for name in indexed if name not in declared]
    if other:
        keys.setdefault("(no source)", []).extend(other)
    dates = sorted(
        {i.built.get("date") for i in indexed.values() if i.built.get("date")}
    )
    built = (
        f"built {dates[0]}"
        if len(dates) == 1
        else f"built {dates[0]} to {dates[-1]}"
        if dates
        else ""
    )
    head = "  archive indexes: " + (
        _count(len(indexed), "archive", len(declared))
        if declared
        else _count(len(indexed), "archive")
    )
    lines = [
        head
        + (f" ({built})" if built else "")
        + ", not checked against the hosts"
    ]

    def summary(index_list, labels) -> str:
        members = sum(len(i.members) for i in index_list)
        text = (
            f"{_size(sum(i.size for i in index_list))}, "
            f"{_count(members, 'member')}, "
            f"{_size(sum(i.uncompressed for i in index_list))} "
            f"uncompressed"
        )
        if labels:
            text += ", " + _subjects(len(labels))
        unsafe = sum(len(i.unsafe) for i in index_list)
        if unsafe:
            text += f" ({unsafe} of unsafe names)"
        return text

    labels_of = {}
    for name, index in indexed.items():
        labels_of[name] = {
            k for k in index.subjects(indexes.subject) if k is not None
        }
    for key, names in keys.items():
        mine = [indexed[n] for n in names if n in indexed]
        if not mine:
            continue
        labels = set().union(*(labels_of[i.name] for i in mine))
        count = (
            _count(len(mine), "archive", len(names))
            if key != "(no source)"
            else _count(len(mine), "archive")
        )
        lines.append(f"    {key}: {count}, {summary(mine, labels)}")
        for index in mine:
            lines.append(
                f"      {index.name}: "
                f"{summary([index], labels_of[index.name])}"
            )
    return lines
