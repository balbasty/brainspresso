"""
Simple writers wrapped in an `Action`.

```python
Tabular = Iterable[Iterable[str]]

WriteJSON(json: dict, dst: Path): ...       # Write a JSON dictionary
WriteTSV(tsv: Tabular, dst: Path): ...      # Write a TSV table
WriteBytes(io: IO|bytes, dst: Path): ...    # Write from a binary buffer
WriteText(io: IO|str, dst: Path): ...       # Write from a text buffer
CopyJSON(src: Path, dst: Path): ...         # Copy a JSON file
CopyBytes(io: IO, dst: Path): ...           # Copy a binary file
LinkOrCopy(src: Path, dst: Path): ...       # Hard link (else copy) a file
Unlink(dst: Path): ...                      # Remove a file
```

Converters of image formats are not here: `brainspresso.convert`
(`Convert`, `BabelConvert`) and `brainspresso.freesurfer.actions`
(`Freesurfer2Gifti`); `actions/` imports no format package.
"""
import os
import shutil
from datetime import datetime
from logging import getLogger
from pathlib import Path
from typing import BinaryIO, Iterable, Iterator, Mapping, TextIO

from brainspresso.actions.action import Action, IfExistsChoice, Kind
from brainspresso.actions.locks import FileLock
from brainspresso.utils.io import (
    copy_from_buffer,
    copy_json,
    write_from_buffer,
    write_json,
    write_text,
    write_tsv,
)

lg = getLogger(__name__)


def _check_source(action: Action) -> None:
    """Raise if a copy has no source (e.g. no `ctx.resource(name)`)."""
    if not action.src:
        raise FileNotFoundError(
            f"No source to copy to {Path(action.dst).name} "
            f"(missing input or resource)"
        )


class WriteJSON(Action):
    """Write a JSON dictionary."""

    def __init__(
        self,
        json: dict,
        dst: str | Path,
        *,
        src: str | Path | Iterable[str | Path] = tuple(),
        ifexists: IfExistsChoice | None = None,
        kind: Kind | None = None,
        tag: str | None = None,
        staging: bool = False,
        size: int | None = None,
        mtime: datetime | None = None,
        digests: Mapping[str, str] | None = None,
        compare: bool | None = None,
        **json_opt,
    ):
        """
        Build the action.

        Parameters
        ----------
        json : dict
            JSON dictionary
        dst : str | Path
            Path to output JSON file

        Other Parameters
        ----------------
        src : str | Path | sequence[str | Path]
            Dependencies (only used to compute mtime)
        ifexists : {'error', 'skip', 'overwrite', 'different', 'refresh',
                    'update'}
            Behaviour if destination file already exists
        kind : str
            Kind of output (default: set by the layer that runs it)
        tag : str
            Progress group (`actions.engine`)
        staging : bool
            Intermediate file, not subject to the JSON policy
        size : int
            Expected output size, in bytes
        mtime : datetime
            Expected last-modified time
        digests : dict | None
            Expected digest(s) of the file.
            Keys are algorithm names (e.g. "sha256") and values are the
            digests.
        compare : bool | None
            Regenerate and compare the output under "different"
            (`Action`; default: set by the layer that runs it)
        **json_opt : dict
            JSON options
        """
        self.json = json
        self.json_opt = json_opt

        super().__init__(
            src=src,
            dst=dst,
            action=self.action,
            mode="wt",
            input="file",
            ifexists=ifexists,
            kind=kind,
            tag=tag,
            staging=staging,
            size=size,
            mtime=mtime,
            digests=digests,
            compare=compare,
        )

    def action(self, file: TextIO):
        """Write the output (the actor of the action)."""
        return write_json(self.json, file, **self.json_opt)


class CopyJSON(Action):
    """Copy a JSON file."""

    def __init__(
        self,
        src: str,
        dst: str,
        *,
        ifexists: IfExistsChoice | None = None,
        kind: Kind | None = None,
        tag: str | None = None,
        staging: bool = False,
        size: int = None,
        mtime: datetime = None,
        digests: dict = None,
        compare: bool | None = None,
        **json_opt,
    ):
        """
        Build the action.

        Parameters
        ----------
        src : str | Path
            Path to input JSON file
        dst : str | Path
            Path to output JSON file

        Other Parameters
        ----------------
        ifexists : {'error', 'skip', 'overwrite', 'different', 'refresh',
                    'update'}
            Behaviour if destination file already exists
        kind : str
            Kind of output (default: set by the layer that runs it)
        tag : str
            Progress group (`actions.engine`)
        staging : bool
            Intermediate file, not subject to the JSON policy
        size : int
            Expected output size, in bytes
        mtime : datetime
            Expected last-modified time
        digests : dict | None
            Expected digest(s) of the file.
            Keys are algorithm names (e.g. "sha256") and values are the
            digests.
        compare : bool | None
            Regenerate and compare the output under "different"
            (`Action`; default: set by the layer that runs it)
        **json_opt : dict
            JSON options
        """
        self.json_opt = json_opt

        super().__init__(
            src=src,
            dst=dst,
            action=self.action,
            mode="wt",
            input="file",
            ifexists=ifexists,
            kind=kind,
            tag=tag,
            staging=staging,
            size=size,
            mtime=mtime,
            digests=digests,
            compare=compare,
        )

    def action(self, file: TextIO):
        """Write the output (the actor of the action)."""
        _check_source(self)
        return copy_json(self.src, file, **self.json_opt)


class WriteTSV(Action):
    """Write a TSV table."""

    def __init__(
        self,
        tsv: Iterable[Iterable[str]],
        dst: str,
        *,
        src: str = tuple(),
        ifexists: IfExistsChoice | None = None,
        kind: Kind | None = None,
        tag: str | None = None,
        staging: bool = False,
        size: int = None,
        mtime: datetime = None,
        digests: dict = None,
        compare: bool | None = True,
        **tsv_opt,
    ):
        """
        Build the action.

        Parameters
        ----------
        tsv : Iterable[Iterable[str]]
            Iterable or TSV rows
        dst : str | Path
            Path to output TSV file

        Other Parameters
        ----------------
        src : str | Path | sequence[str | Path]
            Dependencies (only used to compute mtime)
        ifexists : {'error', 'skip', 'overwrite', 'different', 'refresh',
                    'update'}
            Behaviour if destination file already exists
        kind : str
            Kind of output (default: set by the layer that runs it)
        tag : str
            Progress group (`actions.engine`)
        staging : bool
            Intermediate file, not subject to the JSON policy
        size : int
            Expected output size, in bytes
        mtime : datetime
            Expected last-modified time
        digests : dict | None
            Expected digest(s) of the file.
            Keys are algorithm names (e.g. "sha256") and values are the
            digests.
        compare : bool | None
            Regenerate and compare the output under "different"
            (`Action`; default: True: a table is cheap to make)
        **tsv_opt : dict
            TSV options
        """
        self.tsv = tsv
        self.tsv_opt = tsv_opt

        super().__init__(
            src=src,
            dst=dst,
            action=self.action,
            mode="wt",
            input="path",
            ifexists=ifexists,
            kind=kind,
            tag=tag,
            staging=staging,
            size=size,
            mtime=mtime,
            digests=digests,
            compare=compare,
        )

    def action(self, path: Path):
        """Write the output (the actor of the action)."""
        return write_tsv(self.tsv, path, **self.tsv_opt)


class WriteBytes(Action):
    """Write from a buffer."""

    def __init__(
        self,
        bytes: BinaryIO,
        dst: str,
        *,
        src: str = tuple(),
        ifexists: IfExistsChoice | None = None,
        kind: Kind | None = None,
        tag: str | None = None,
        staging: bool = False,
        size: int = None,
        mtime: datetime = None,
        digests: dict = None,
        compare: bool | None = None,
    ):
        """
        Build the action.

        Parameters
        ----------
        bytes : dict
            An opened file object, or bytes
        dst : str | Path
            Path to output TSV file

        Other Parameters
        ----------------
        src : str | Path | sequence[str | Path]
            Dependencies (only used to compute mtime)
        ifexists : {'error', 'skip', 'overwrite', 'different', 'refresh',
                    'update'}
            Behaviour if destination file already exists
        kind : str
            Kind of output (default: set by the layer that runs it)
        tag : str
            Progress group (`actions.engine`)
        staging : bool
            Intermediate file, not subject to the JSON policy
        size : int
            Expected output size, in bytes
        mtime : datetime
            Expected last-modified time
        digests : dict | None
            Expected digest(s) of the file.
            Keys are algorithm names (e.g. "sha256") and values are the
            digests.
        compare : bool | None
            Regenerate and compare the output under "different"
            (`Action`; default: set by the layer that runs it)
        """
        self.bytes = bytes

        super().__init__(
            src=src,
            dst=dst,
            action=self.action,
            mode="wb",
            input="file",
            ifexists=ifexists,
            kind=kind,
            tag=tag,
            staging=staging,
            size=size,
            mtime=mtime,
            digests=digests,
            compare=compare,
        )

    def action(self, file: BinaryIO):
        """Write the output (the actor of the action)."""
        return write_from_buffer(self.bytes, file)


class CopyBytes(Action):
    """Copy from a buffer."""

    def __init__(
        self,
        src: str,
        dst: str,
        *,
        ifexists: IfExistsChoice | None = None,
        kind: Kind | None = None,
        tag: str | None = None,
        staging: bool = False,
        size: int = None,
        mtime: datetime = None,
        digests: dict = None,
        compare: bool | None = None,
    ):
        """
        Build the action.

        Parameters
        ----------
        src : str | Path
            Path to input JSON file
        dst : str | Path
            Path to output JSON file

        Other Parameters
        ----------------
        ifexists : {'error', 'skip', 'overwrite', 'different', 'refresh',
                    'update'}
            Behaviour if destination file already exists
        kind : str
            Kind of output (default: set by the layer that runs it)
        tag : str
            Progress group (`actions.engine`)
        staging : bool
            Intermediate file, not subject to the JSON policy
        size : int
            Expected output size, in bytes
        mtime : datetime
            Expected last-modified time
        digests : dict | None
            Expected digest(s) of the file.
            Keys are algorithm names (e.g. "sha256") and values are the
            digests.
        compare : bool | None
            Regenerate and compare the output under "different"
            (`Action`; default: set by the layer that runs it)
        """
        super().__init__(
            src=src,
            dst=dst,
            action=self.action,
            mode="wb",
            input="file",
            ifexists=ifexists,
            kind=kind,
            tag=tag,
            staging=staging,
            size=size,
            mtime=mtime,
            digests=digests,
            compare=compare,
        )

    def action(self, file: BinaryIO):
        """Write the output (the actor of the action)."""
        _check_source(self)
        return copy_from_buffer(self.src, file)


#: Files that `LinkOrCopy` copies (never links): small text files,
#: which are relabelled or rewritten (sidecars, tables, gradients)
TEXT_SUFFIXES = (".json", ".tsv", ".bval", ".bvec", ".txt", ".md", ".csv",
                 ".rst", ".html", ".bidsignore")
#: ... and these names, with or without a suffix (`README.md`)
TEXT_NAMES = ("README", "CHANGES", "LICENSE", "CITATION")


def is_text_file(path: str | Path) -> bool:
    """
    Whether `LinkOrCopy` copies a file by its name (a small text file).

    Parameters
    ----------
    path : str | Path

    Returns
    -------
    bool
        True for `TEXT_SUFFIXES` and `TEXT_NAMES` (case-insensitive)
    """
    name = Path(path).name.lower()
    stem = name.split(".", 1)[0]
    return name.endswith(TEXT_SUFFIXES) or \
        stem.upper() in TEXT_NAMES


class LinkOrCopy(Action):
    """
    A file made a hard link of its source, else a copy.

    For large files that already are on disk, in the tree of another
    dataset (the images of the members of a merged layout, `bx prime
    --layout study|flat`): `os.link` stores them once. Small text files
    (`is_text_file`: sidecars, tables, `bval`/`bvec`, README) are
    always copied, so that they are files of their own (they are
    rewritten or relabelled, and tracked by digest, `roast.policy`).
    Any `OSError` of the link (another filesystem, FAT/exFAT, a system
    without hard links, a full link count) falls back to a real copy.

    It is an `Action` like `CopyBytes`: the link is made as the
    temporary file of the output (`actions.file`), renamed into place
    under the output's exclusive lock, so `IfExists` applies unchanged
    (`skip`, `different`/`update`, `refresh`, `overwrite`, `error`, size
    and digest checks, `compare`, `backup`, `keep_edit`). An output that
    replaces a file never writes into it: a rewrite is a new file
    renamed over the old name, which breaks a link (the source keeps its
    content). The times of a link are those of its source (it shares
    them): they are not set (`set_times`).

    An outside program that writes a linked output *in place*
    (truncates and rewrites it, as most image writers do) writes the
    source too: replace such a file instead (write a new one, rename it
    over the output), or edit a copy.

    Attributes
    ----------
    linked : bool | None
        Once run: whether the output is a hard link of the source (None:
        not written)
    """

    def __init__(
        self,
        src: str | Path,
        dst: str | Path,
        *,
        link: bool | None = None,
        ifexists: IfExistsChoice | None = None,
        kind: Kind | None = None,
        tag: str | None = None,
        staging: bool = False,
        size: int = None,
        digests: dict = None,
        compare: bool | None = None,
    ):
        """
        Build the action.

        Parameters
        ----------
        src : str | Path
            The file (on disk)
        dst : str | Path
            The output

        Other Parameters
        ----------------
        link : bool | None
            Make a hard link (None: unless `is_text_file(dst)`); False:
            copy
        ifexists : {'error', 'skip', 'overwrite', 'different', 'refresh',
                    'update'}
            Behaviour if destination file already exists
        kind : str
            Kind of output (default: set by the layer that runs it)
        tag : str
            Progress group (`actions.engine`)
        staging : bool
            Intermediate file, not subject to the JSON policy
        size : int
            Expected output size, in bytes
        digests : dict | None
            Expected digest(s) of the file.
        compare : bool | None
            Regenerate and compare the output under "different"
            (`Action`; default: set by the layer that runs it)
        """
        super().__init__(
            src=src,
            dst=dst,
            action=self.action,
            mode="wb",
            input="path",
            ifexists=ifexists,
            kind=kind,
            tag=tag,
            staging=staging,
            size=size,
            digests=digests,
            compare=compare,
        )
        self.link = (not is_text_file(dst) and not is_text_file(src)) \
            if link is None else bool(link)
        self.linked: bool | None = None

    def action(self, path: Path):
        """Link (else copy) the source to `path` (the temporary file)."""
        _check_source(self)
        src = Path(self.src)
        self.linked = False
        if self.link:
            try:
                os.link(src, path)
            except OSError as e:
                # (another filesystem, FAT/exFAT, no hard links...)
                lg.debug(f"{src}: no hard link to {self.dst} ({e}): "
                         f"copied")
            else:
                self.linked = True
                lg.info(f"link {Path(self.dst).name}")
                return
        lg.info(f"write {Path(self.dst).name}")
        shutil.copyfile(src, path)

    def set_times(self, path: Path, atime: float, mtime: float) -> None:
        """Set the times of a copy (a link shares its source's)."""
        if not self.linked:
            super().set_times(path, atime, mtime)


class WriteText(Action):
    """Write a string of text."""

    def __init__(
        self,
        text: str,
        dst: str,
        *,
        src: str = tuple(),
        ifexists: IfExistsChoice | None = None,
        kind: Kind | None = None,
        tag: str | None = None,
        staging: bool = False,
        size: int = None,
        mtime: datetime = None,
        digests: dict = None,
        compare: bool | None = None,
    ):
        """
        Build the action.

        Parameters
        ----------
        text : str
            Some text
        dst : str | Path
            Path to output text file

        Other Parameters
        ----------------
        src : str | Path | sequence[str | Path]
            Dependencies (only used to compute mtime)
        ifexists : {'error', 'skip', 'overwrite', 'different', 'refresh',
                    'update'}
            Behaviour if destination file already exists
        kind : str
            Kind of output (default: set by the layer that runs it)
        tag : str
            Progress group (`actions.engine`)
        staging : bool
            Intermediate file, not subject to the JSON policy
        size : int
            Expected output size, in bytes
        mtime : datetime
            Expected last-modified time
        digests : dict | None
            Expected digest(s) of the file.
            Keys are algorithm names (e.g. "sha256") and values are the
            digests.
        compare : bool | None
            Regenerate and compare the output under "different"
            (`Action`; default: set by the layer that runs it)
        """
        self.text = text

        super().__init__(
            src=src,
            dst=dst,
            action=self.action,
            mode="wt",
            input="file",
            ifexists=ifexists,
            kind=kind,
            tag=tag,
            staging=staging,
            size=size,
            mtime=mtime,
            digests=digests,
            compare=compare,
        )

    def action(self, file: TextIO):
        """Write the output (the actor of the action)."""
        return write_text(self.text, file)


class Unlink(Action):
    """
    Remove a file.

    The file is deleted under its exclusive lock (`actions.locks`), so
    that no reader of the file is interrupted.
    """

    def __init__(
        self,
        dst: str,
        *,
        missing_ok=True,
        tag: str | None = None,
    ):
        """
        Build the action.

        Parameters
        ----------
        dst : str | Path
            Path to file to remove/unlink
        missing_ok : bool
            Whether a missing file is not an error
        tag : str
            Progress group (`actions.engine`)
        """
        super().__init__(
            src=[],
            dst=dst,
            action=self.action,
            mode="w",
            input="path",
            ifexists="overwrite",
            tag=tag,
        )
        self.missing_ok = missing_ok

    def action(self, path: Path | None = None) -> None:
        """Delete the destination (`path` is ignored: it is `dst`)."""
        Path(self.dst).unlink(missing_ok=self.missing_ok)

    def __iter__(self) -> Iterator[dict]:
        """Delete the destination under its exclusive lock."""
        self.outputs = []
        try:
            with FileLock(self.dst, exclusive=True):
                self.action()
        except Exception as e:
            lg.error(f"Could not delete {self.dst}: {e}")
            yield {'status': 'error', 'message': str(e)}
            return
        yield {'status': 'done'}
