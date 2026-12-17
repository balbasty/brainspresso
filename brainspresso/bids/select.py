"""
Select a subset of a (remote) BIDS dataset from its file listing.

The selection works on relative paths only (`/`-separated, on every
platform), so it can be applied to any listing (OpenNeuro, S3, a local
directory...) before downloading anything. A `Selection` holds the
filters of the command line (`--sub`, `--ses`, `--datatype`...); the
files of the subject trees, and the top-level metadata they inherit, are
judged by brainfilter (`brainfilter.BidsFilter`, built from the fields,
`_filter_for`), the rest by brainspresso's own policy.

Kinds of files
--------------
brainfilter gives each file one kind (`PureBidsPath.kind`): *data*
(recordings, every file of a directory recording such as `*_meg.ds/` or
`*.ome.zarr/`, the parts of a BrainVision recording, `*_blood.tsv`,
`*_beh.tsv`, `*_motion.tsv`), *companion* (`events`, `channels`,
`electrodes`, `physio`, `.bval`/`.bvec`, MEG calibration and crosstalk
files...), *sidecar* (the JSON files that describe another file),
*table* (`participants.tsv`, `*_sessions.tsv`, `*_scans.tsv`,
`phenotype/*.tsv`), *dataset* (`dataset_description.json`, `README`...)
or *other*.

Selection rules
---------------
1. Files of the subject trees (`sub-*/...`) and the top-level sidecars
   and companions (`T1w.json`, `task-rest_bold.json`) are kept if the
   filters match their name (a file inside a directory recording has the
   recording's name), with the files they need: their sidecars at every
   level, their companions, the images of their group (`sbref`,
   `m0scan`, magnitudes, `mrsref`), the other parts of a recording, the
   `scans.tsv` of their session, the `sessions.tsv` of their subject
   (`BidsFilter.select(associated=True)`). A filter on what a name lacks
   fails: `--task rest` does not match `sub-01_T1w.nii.gz`, nor its
   sidecar. Labels may be globs (`--sub "0*"`). `include` tests every
   kind of file.
2. Dataset files are always kept: `TOP_LEVEL_FILES`, `phenotype/`, and
   the top-level files that are not inheritable metadata
   (`bold_group.html`). Other top-level folders (`models/`) are skipped.
3. `derivatives/`, `sourcedata/`, `code/`, `stimuli/`, `docs/`, `logs/`
   are skipped unless requested (`folders`). When requested, the subject
   and session filters still apply to their files. Hidden files and
   folders (`.datalad/`, `.gitattributes`...) are skipped, except inside
   directory-format recordings (`.zattrs` of an OME-Zarr).
4. Exclude globs are applied last, to every kept path but
   `dataset_description.json`, a directory recording being matched whole.
   They do not change which metadata comes along:
   `exclude=["*.nii.gz"]` keeps the sidecars of the images.

An empty selection therefore keeps every file of a valid BIDS dataset
outside of the optional folders. `keeps(path)` judges one path without a
listing, and `could_keep(claim)` a folder or the start of file names
(roast).
"""

from __future__ import annotations

import fnmatch
import functools
import re
from dataclasses import dataclass, field
from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Collection, Iterable, Mapping

if TYPE_CHECKING:
    from brainfilter import BidsFilter

OPTIONAL_FOLDERS = (
    "derivatives",
    "sourcedata",
    "code",
    "stimuli",
    "docs",
    "logs",
)
# Dataset-level files, always kept
TOP_LEVEL_FILES = frozenset(
    {
        "dataset_description.json",
        "participants.tsv",
        "participants.json",
        "samples.tsv",
        "samples.json",
        "genetic_info.json",
        "README",
        "README.md",
        "README.txt",
        "README.rst",
        "LICENSE",
        "LICENSE.md",
        "LICENSE.txt",
        "LICENSE.rst",
        "CHANGES",
        "CITATION.cff",
        ".bidsignore",
    }
)

_DIR_ENTITY = re.compile(r"(sub|ses)-([A-Za-z0-9]+)")

#: Former keyword names of the filters -> their names (those of the
#: BIDS entities and of the command line): a `TypeError` names the new
#: one (`check_former_names`)
FORMER_NAMES = {
    "subs": "sub",
    "exclude_subs": "exclude_sub",
    "sessions": "ses",
    "datatypes": "datatype",
    "suffixes": "suffix",
    "tasks": "task",
}


def match_labels(labels: Iterable[str], values: Iterable[str]) -> set[str]:
    """
    Return the labels that are one of `values`, or match a glob of them.

    A value with `*`, `?` or `[` is a glob on the whole label
    (`fnmatch.fnmatchcase`); another matches exactly. Used to restrict
    `sub` to the participants that match `--where`.
    """
    values = list(values)
    return {label for label in labels if _label_in(label, values)}


def check_former_names(function: str, kwargs) -> None:
    """
    Refuse a former name of a filter, naming the new one.

    Parameters
    ----------
    function : str
        Name of the function, in the message
    kwargs : Collection[str]
        Its keyword arguments

    Raises
    ------
    TypeError
        `<function>() got an unexpected keyword argument 'subs' (use
        'sub')`, for the first former name (in alphabetical order)
    """
    old = sorted(FORMER_NAMES.keys() & set(kwargs))
    if old:
        raise TypeError(
            f"{function}() got an unexpected keyword argument "
            f"{old[0]!r} (use {FORMER_NAMES[old[0]]!r})"
        )


def _strip(value, prefix: str) -> str:
    value = str(value)
    return value[len(prefix) :] if value.startswith(prefix) else value


@dataclass
class Selection:
    """
    Filters applied to a BIDS dataset. Empty filters select everything.

    Parameters
    ----------
    sub, exclude_sub, ses, task : list[str]
        Shortcuts for `entities={"sub": ..., "ses": ..., "task": ...}`
        (subjects to keep or drop, sessions and tasks to keep). Labels are
        given with or without their `sub-`/`ses-`/`task-` prefix. Named
        after the BIDS entities, as the command line (`--sub`...).
    datatype : list[str]
        Datatype directories to keep (`anat`, `eeg`, `micr`...).
    suffix : list[str]
        Suffixes of the files to keep (`T1w`, `bold`, `eeg`, `events`...).
    include, exclude : list[str]
        Glob patterns matched against the path relative to the dataset
        root (`*` matches `/`, case-sensitive on every platform). A file
        is kept only if it matches an `include` pattern (or comes along
        with one that does); any kept file that matches an `exclude`
        pattern is dropped. Files of a directory-format recording are
        matched through the path of the recording.
    folders : list[str]
        Optional top-level folders to keep (see `OPTIONAL_FOLDERS`).
    entities : dict[str, list[str]]
        Values to keep, per entity key as it appears in file names, e.g.
        `{"acq": ["mprage"], "run": ["1", "2"]}`. Index entities (`run`,
        `echo`...) compare as numbers: `"1"` matches `run-01`.

    Labels may be globs (`"0*"`, `"T?w"`), matched on the whole label
    (`fnmatch.fnmatchcase`); other labels match exactly. A selection holds
    nothing but its fields (the filter that brainfilter applies is cached
    by their values), so it pickles, copies and compares as a dataclass.
    """

    sub: Collection[str] = ()
    exclude_sub: Collection[str] = ()
    ses: Collection[str] = ()
    datatype: Collection[str] = ()
    suffix: Collection[str] = ()
    task: Collection[str] = ()
    include: Collection[str] = ()
    exclude: Collection[str] = ()
    folders: Collection[str] = ()  # subset of OPTIONAL_FOLDERS
    entities: Mapping[str, Collection[str]] = field(default_factory=dict)

    def __post_init__(self):
        """Normalize the entity filters."""
        entities = {}
        for key, values in dict(self.entities or {}).items():
            if isinstance(values, str):
                values = [values]
            values = {_strip(v, f"{key}-") for v in values}
            if values:
                entities[key] = values
        for key in ("sub", "ses", "task"):
            if key not in entities:
                continue
            if getattr(self, key):
                raise ValueError(
                    f"`{key}` and `entities['{key}']` are the same "
                    f"filter: give only one of them"
                )
            setattr(self, key, entities.pop(key))
        self.entities = entities
        self.sub = {_strip(s, "sub-") for s in self.sub}
        self.exclude_sub = {_strip(s, "sub-") for s in self.exclude_sub}
        self.ses = {_strip(s, "ses-") for s in self.ses}
        self.task = {_strip(s, "task-") for s in self.task}
        self.datatype = set(self.datatype)
        self.suffix = set(self.suffix)
        self.folders = set(self.folders)
        unknown = self.folders - set(OPTIONAL_FOLDERS)
        if unknown:
            raise ValueError(f"Unknown optional folders: {unknown}")

    # ------------------------------------------------------------------
    #   Per-path predicates
    # ------------------------------------------------------------------
    def keeps_subject(self, label: str) -> bool:
        """
        Whether files of subject `label` (with or without `sub-`) may be kept.

        Use it to prune a listing early (e.g. not to list or extract
        the members of a subject that is dropped anyway). Labels of
        `sub` and `exclude_sub` may be globs (`0*`), matched on the whole
        label (`fnmatch.fnmatchcase`); others match exactly.
        """
        label = _strip(label, "sub-")
        if self.sub and not _label_in(label, self.sub):
            return False
        return not _label_in(label, self.exclude_sub)

    keep_subject = keeps_subject  # backward compatibility

    def keeps(self, relpath: str) -> bool:
        """
        Whether a path relative to the BIDS dataset root is kept.

        This needs no listing. `relpath` is the path of a file (or of a
        directory-format recording):

        * data files, recordings and other files of a subject tree:
          whether the filters match their name, as in `select`;
        * the sidecar of a data file in a datatype folder (`.json`,
          `.bval`, `.bvec`; of an image, or of `*_blood.tsv`): the
          verdict of the file it names (but `include`). A sidecar that
          the other files of its folder inherit (`sub-01_bold.json`, for
          `sub-01_task-rest_bold.nii.gz`) gets the verdict of the file it
          names too: under `--task rest`, False. Only a listing tells
          which files inherit it (`select` keeps it with them);
        * other metadata (companions, tables, sidecars above the
          datatype folder): whether it *may* apply to a kept file
          (`may_apply`). Whether such a file exists can only be known
          from a listing (`select`);
        * dataset files: True; hidden files and skipped folders: False.

        `exclude` drops any of them (but `dataset_description.json`).
        """
        return _keeps(self, relpath)

    def could_keep(self, prefix: str) -> bool:
        """
        Whether a file below a claim may be kept.

        A claim is an output directory (`sub-01`, `sub-01/ses-2/anat`,
        `derivatives/fs/sub-01`), optionally followed by the known part
        of the file name, as key-value pairs and possibly the suffix
        (`sub-01/ses-2/anat/sub-01_ses-2_acq-mprage`). Anything not in the
        claim is unknown. Returns False if no file of the claim can be
        kept, True if one may.
        """
        return _could_keep(self, prefix)

    def may_apply(self, relpath: str) -> bool:
        """
        Whether a metadata file may apply to a file the selection keeps.

        Judged on the filters of what its name has (its entities, but
        `recording` and `space`; its datatype; its suffix if it is the
        sidecar of an image), without `include` and `exclude`.
        """
        return _may_apply(self, relpath)

    def matches(self, relpath: str) -> bool:
        """Whether the filters (but `exclude`) match a name."""
        return _matches(self, relpath)

    # ------------------------------------------------------------------
    #   Listing
    # ------------------------------------------------------------------
    def select(self, paths: Iterable[str]) -> list[str]:
        """
        Return the subset of `paths` to keep (sorted).

        The dataset files, and the files of the optional folders that the
        subject and session filters keep (brainspresso policy); the files
        of the subject trees and the top-level metadata that the filters
        match, with the files they need (brainfilter's association, every
        kind: sidecars, companions, the images of a group, tables); then
        `exclude`, on every kept file but `dataset_description.json`.
        """
        return _select(self, paths)

    def _keeps_folder_file(self, path: str, missing=True) -> bool | None:
        """
        Apply subject and session filters to files of optional folders.

        Files of optional folders: e.g.
        `derivatives/<pipeline>/sub-01/...`. Files that do not belong to
        a subject (or session) are kept (`missing`).
        """
        entities = {}
        for key, value in re.findall(
            r"(?:^|[/_])(sub|ses)-([A-Za-z0-9]+)", path
        ):
            entities.setdefault(key, value)
        verdicts = []
        if "sub" in entities:
            verdicts.append(self.keeps_subject(entities["sub"]))
        elif self.sub or self.exclude_sub:
            verdicts.append(missing)
        if self.ses:
            verdicts.append(
                _label_in(entities["ses"], self.ses)
                if "ses" in entities
                else missing
            )
        if False in verdicts:
            return False
        return None if None in verdicts else True


# ----------------------------------------------------------------------
#   On brainfilter
# ----------------------------------------------------------------------

#: The optional folders that brainfilter knows (`folders=`); `docs/` and
#: `logs/` are ordinary folders there
_BF_FOLDERS = ("derivatives", "sourcedata", "code", "stimuli")
#: Entities that only qualify a companion (`space-` of `_electrodes.tsv`,
#: `recording-` of `_physio.tsv.gz`): never compared by `may_apply`
_OWN_ENTITIES = frozenset({"recording", "space"})
_GLOB_CHARS = frozenset("*?[")
_DESCRIPTION = "dataset_description.json"

# Where a path of a listing goes (`_place`)
_SKIP, _KEEP, _FOLDER, _BIDS = range(4)


def _is_glob(label: str) -> bool:
    """Whether a label holds glob characters (`*`, `?`, `[`)."""
    return not _GLOB_CHARS.isdisjoint(str(label))


def _label_in(label: str, values: Iterable[str]) -> bool:
    """Whether a label is one of `values` (exact, or a glob of them)."""
    return any(
        fnmatch.fnmatchcase(label, v) if _is_glob(v) else label == v
        for v in values
    )


def _globs(patterns: Iterable[str]) -> list[re.Pattern]:
    """Globs as regexes matched as `fnmatch.fnmatchcase` (`*` matches `/`).

    brainfilter matches a glob string with `fnmatch.fnmatch`, which is
    case-insensitive on Windows; these keep brainspresso's case-sensitive
    match on every platform.
    """
    return [re.compile(r"\A" + fnmatch.translate(p)) for p in sorted(patterns)]


# ----------------------------------------------------------------------
#   The filter
# ----------------------------------------------------------------------


def _key(sel: Selection) -> tuple:
    """Return a frozen snapshot of the filters of a selection (cache key)."""
    return (
        frozenset(sel.sub),
        frozenset(sel.exclude_sub),
        frozenset(sel.ses),
        frozenset(sel.datatype),
        frozenset(sel.suffix),
        frozenset(sel.task),
        frozenset(sel.include),
        frozenset(sel.exclude),
        frozenset((k, frozenset(v)) for k, v in sel.entities.items() if v),
    )


@functools.lru_cache(maxsize=512)
def _filter_for(
    key: tuple,
    include: bool = True,
    only: frozenset | None = None,
    datatype: bool = True,
    suffix: bool = True,
) -> BidsFilter:
    """
    Build the `BidsFilter` of a selection (`_key`), without `exclude`.

    `exclude_sub` drops the files of its subjects: a file of no subject (a
    top-level sidecar) matches it, whatever the listing holds.

    Parameters
    ----------
    key : tuple
        `_key(selection)`
    include : bool
        Keep the `include` globs
    only : frozenset[str] | None
        Keep the filters of these entities only (`may_apply`, claims)
    datatype, suffix : bool
        Keep the datatype and suffix filters
    """
    from brainfilter import BidsFilter, Not  # noqa: PLC0415 (startup time of bx --help)

    sub, exclude_sub, ses, datatypes, suffixes, task, inc, _, ents = key
    entities = {k: sorted(v) for k, v in ents}
    if ses:
        entities["ses"] = sorted(ses)
    if task:
        entities["task"] = sorted(task)
    if only is not None:
        entities = {k: v for k, v in entities.items() if k in only}
        if "sub" not in only:
            sub = exclude_sub = frozenset()
    extra = []
    if sub and exclude_sub and any(map(_is_glob, sub | exclude_sub)):
        entities["sub"] = sorted(sub)
        extra.append(BidsFilter(sub=Not(sorted(exclude_sub))))
    elif sub:
        # (an empty difference keeps nothing, not everything)
        entities["sub"] = sorted(sub - exclude_sub) or Not(set())
    elif exclude_sub:
        entities["sub"] = Not(sorted(exclude_sub))
    out = BidsFilter(
        entities=entities or None,
        datatype=sorted(datatypes) if datatype and datatypes else None,
        suffix=sorted(suffixes) if suffix and suffixes else None,
        include=_globs(inc) if include and inc else None,
        bidsignore=False,
    )
    for f in extra:
        out = out & f
    return out


@functools.lru_cache(maxsize=64)
def _exclude_for(patterns: frozenset) -> BidsFilter:
    """Build the filter of `exclude` (a recording is matched whole)."""
    from brainfilter import BidsFilter  # noqa: PLC0415 (startup time of bx --help)

    return BidsFilter(exclude=_globs(patterns), bidsignore=False)


@functools.lru_cache(maxsize=1)
def _everything() -> BidsFilter:
    """Build the empty filter, with the optional folders it knows."""
    from brainfilter import BidsFilter  # noqa: PLC0415 (startup time of bx --help)

    return BidsFilter(folders=_BF_FOLDERS, bidsignore=False)


def _visible(paths: list[str]) -> list[str]:
    """Return the paths a listing considers (brainfilter's hidden rule)."""
    return _everything().select(paths)


def _excluded(sel: Selection, path: str) -> bool:
    """Whether `exclude` drops a kept path (never the description)."""
    return (
        bool(sel.exclude)
        and path != _DESCRIPTION
        and _exclude_for(frozenset(sel.exclude)).matches(path) is False
    )


# ----------------------------------------------------------------------
#   Policy: where a path goes
# ----------------------------------------------------------------------


def _inheritable(name: str) -> bool:
    """Whether a top-level file is metadata that subject files inherit."""
    from brainfilter import PureBidsPath  # noqa: PLC0415 (startup time of bx --help)

    return PureBidsPath(name).kind in ("sidecar", "companion")


def _place(path: str) -> int:
    """
    Where a path of a listing goes.

    `_KEEP`: a dataset file (`TOP_LEVEL_FILES`, `phenotype/`, top-level
    files that are not inheritable metadata); `_FOLDER`: a file of an
    optional folder; `_BIDS`: a file of a subject tree, or a top-level
    sidecar or companion, judged by brainfilter; `_SKIP`: other
    top-level folders (`models/`) and hidden top-level files.
    """
    if not path or path == ".":
        return _SKIP
    if path in TOP_LEVEL_FILES:
        return _KEEP
    top, sep, _ = path.partition("/")
    if sep:
        if top in OPTIONAL_FOLDERS:
            return _FOLDER
        if top.startswith("sub-"):
            return _BIDS
        return _KEEP if top == "phenotype" else _SKIP
    if top.startswith("."):
        return _SKIP
    return _BIDS if _inheritable(path) else _KEEP


def _hidden(path: str) -> bool:
    """Whether a path is hidden (brainfilter's rule: not in a recording)."""
    return ("/" + path).find("/.") >= 0 and not _visible([path])


# ----------------------------------------------------------------------
#   Predicates
# ----------------------------------------------------------------------


def _select(sel: Selection, paths: Iterable[str]) -> list[str]:
    """Return the subset of `paths` that a selection keeps (sorted)."""
    key = _key(sel)
    kept, rest, check = set(), [], []
    for path in paths:
        place = _place(path)
        if place == _BIDS:
            rest.append(path)
        elif place == _KEEP or (
            place == _FOLDER
            and path.partition("/")[0] in sel.folders
            and sel._keeps_folder_file(path)
        ):
            if "/." in path:
                check.append(path)  # (hidden: brainfilter tells)
            else:
                kept.add(path)
    if check:
        kept.update(_visible(check))
    kept.update(_select_bids(sel, key, rest))
    if sel.exclude:
        kept = {p for p in kept if not _excluded(sel, p)}
    return sorted(kept)


_SIDECAR_EXTENSIONS = (".json", ".bval", ".bvec")


def _select_bids(sel: Selection, key: tuple, rest: list[str]) -> set[str]:
    """
    Select the files of the subject trees and the top-level metadata.

    The files that match, with the files they need (`associated=True`).
    A sidecar of an image that the listing does not hold stands for its
    image, if the filters match the image: it brings what the image would
    (the sidecars above it, the companions).
    """
    from brainfilter import PureBidsPath  # noqa: PLC0415 (startup time of bx --help)

    f = _filter_for(key)
    kept = set(f.select(rest, associated=True))
    # sidecars of images that the listing does not hold
    stems = {
        p.partition(".")[0]
        for p in rest
        if not p.endswith(_SIDECAR_EXTENSIONS)
    }
    ghosts = []
    for path in kept:
        if (
            path.endswith(_SIDECAR_EXTENSIONS)
            and "/" in path
            and path.partition(".")[0] not in stems
        ):
            p = PureBidsPath(path)
            image = _image_of(p) if p.subject is not None else None
            if image is not None:
                ghosts.append(image)
    # (an image that the filters do not match brings nothing: `include`)
    ghosts = sorted(
        g for g in set(ghosts) - set(rest) if f.matches(g) is not False
    )
    if ghosts:
        kept = set(f.select([*rest, *ghosts], associated=True)) - set(ghosts)
    return kept


def _matches(sel: Selection, relpath: str) -> bool:
    """Whether the filters of a selection (but `exclude`) match a name."""
    return _filter_for(_key(sel)).matches(_normalize(relpath)) is not False


#: The extensions of the data files that a sidecar may describe: an
#: image, a tabular recording (`*_blood.tsv`, `*_beh.tsv`...)
_DATA_EXTENSIONS = (".nii.gz", ".tsv")


def _image_of(p) -> str | None:
    """
    Return the data file that a sidecar (or `.bval`, `.bvec`) describes.

    The same name with the extension of an image or of a tabular
    recording, if that is a data file (`*_bold.nii.gz`, `*_blood.tsv`);
    None for the sidecar of a companion (`*_events.json`) or of a table.
    """
    from brainfilter import PureBidsPath  # noqa: PLC0415 (startup time of bx --help)

    if not (p.kind == "sidecar" or p.extension in (".bval", ".bvec")):
        return None
    for extension in _DATA_EXTENSIONS:
        data = p.with_extension(extension)
        probe = (
            data
            if p.subject is not None
            else PureBidsPath(
                # (a top-level sidecar: as the file of a subject is named)
                f"sub-0/sub-0_{data.name}"
            )
        )
        if probe.kind == "data":
            return data.as_posix()
    return None


def _image_sidecar(p) -> bool:
    """Whether a sidecar (or `.bval`, `.bvec`) describes a data file."""
    return _image_of(p) is not None


def _may_apply(sel: Selection, relpath: str) -> bool:
    """
    Whether a metadata file may apply to a file the selection keeps.

    Judged on the filters of what its name has: the entities it has (but
    `recording` and `space`, which only qualify a companion), its
    datatype if it has one, and its suffix if it is the sidecar of an
    image. Neither `include` nor `exclude` is applied.
    """
    from brainfilter import PureBidsPath  # noqa: PLC0415 (startup time of bx --help)

    p = PureBidsPath(relpath)
    has = set(p.entities)
    if p.subject is not None:
        has.add("sub")
    if p.session is not None:
        has.add("ses")
    f = _filter_for(
        _key(sel),
        include=False,
        only=frozenset(has - _OWN_ENTITIES),
        datatype=p.datatype is not None,
        suffix=_image_sidecar(p),
    )
    return f.matches(relpath) is not False


def _keeps_bids(sel: Selection, key: tuple, relpath: str) -> bool:
    from brainfilter import PureBidsPath  # noqa: PLC0415 (startup time of bx --help)

    if _hidden(relpath):
        return False
    p = PureBidsPath(relpath)
    kind = p.kind
    if kind in ("data", "other"):
        return _filter_for(key).matches(relpath) is not False
    if p.datatype is not None and _image_sidecar(p):
        # the sidecar of an image takes the image's verdict
        return _filter_for(key, include=False).matches(relpath) is not False
    return _may_apply(sel, relpath)


def _normalize(relpath) -> str:
    relpath = str(PurePosixPath(str(relpath)))
    return "" if relpath == "." else relpath


def _keeps(sel: Selection, relpath: str) -> bool:
    """
    Whether a path relative to the dataset root is kept.

    Needs no listing. Data and other files of a subject tree: whether
    they match. The sidecar (`.json`, `.bval`, `.bvec`) of an image in a
    datatype folder: its image's verdict. Other metadata: whether it may
    apply to a kept file (`may_apply`). Dataset files: True; hidden
    files and skipped folders: False.
    """
    relpath = _normalize(relpath)
    place = _place(relpath)
    if place == _SKIP:
        return False
    if place == _FOLDER:
        ok = (
            relpath.partition("/")[0] in sel.folders
            and bool(sel._keeps_folder_file(relpath))
            and not _hidden(relpath)
        )
    elif place == _KEEP:
        ok = not _hidden(relpath)
    else:
        ok = _keeps_bids(sel, _key(sel), relpath)
    return ok and not _excluded(sel, relpath)


def _claim(parts: tuple[str, ...]) -> tuple[str, frozenset, bool, str]:
    """
    Read a claim as a `could_match` prefix, with what it tells.

    A claim is a folder, optionally followed by the known start of the
    file names (`sub-01/anat/sub-01_acq-mprage[_T1w]`).

    Returns
    -------
    prefix : str
        The claim, without a trailing suffix token (`could_match` takes
        whole `key-label` pairs)
    entities : frozenset[str]
        The entities it gives (folders and file name)
    datatype : bool
        Whether it gives the datatype folder
    suffix : str | None
        Its suffix token
    """
    entities, datatype = set(), False
    for i, part in enumerate(parts):
        match = _DIR_ENTITY.fullmatch(part)
        if match and not datatype and match[1] not in entities:
            entities.add(match[1])
            continue
        if not datatype and not re.search(r"[-_.]", part):
            datatype = True
            continue
        break
    else:
        return "/".join(parts), frozenset(entities), datatype, None
    folder, fragment = parts[:i], parts[i]
    tokens = fragment.partition(".")[0].split("_")
    suffix = None
    if tokens[-1] and "-" not in tokens[-1]:
        suffix = tokens.pop()
    tokens = [t for t in tokens if t]
    entities.update(t.partition("-")[0] for t in tokens)
    prefix = "/".join(folder) + (
        "/" + "_".join(tokens) + "_" if tokens else ""
    )
    return prefix, frozenset(entities), datatype, suffix


#: Extensions of the companions named like data files (MEG calibration and
#: crosstalk files) or of tables: `_names_data`
_COMPANION_EXTENSIONS = (".dat", ".fif", ".tsv", ".tsv.gz")


def _names_data(parts: tuple[str, ...]) -> bool:
    """
    Whether a claim with a suffix names data files only (`*_T1w`, `*_bold`).

    Not a claim of companions (`*_events`, `*_headshape`, the MEG
    `*_acq-calibration_meg`), whose files may apply to kept data whatever
    their suffix.
    """
    from brainfilter import PureBidsPath  # noqa: PLC0415 (startup time of bx --help)

    stem = "/".join((*parts[:-1], parts[-1].partition(".")[0]))
    return PureBidsPath(stem + ".nii.gz").kind == "data" and not any(
        PureBidsPath(stem + e).kind == "companion"
        for e in _COMPANION_EXTENSIONS
    )


def _could_keep(sel: Selection, prefix: str) -> bool:
    """
    Whether a file below a claim may be kept.

    A claim is an output folder (`sub-01`, `sub-01/ses-2/anat`,
    `derivatives/fs/sub-01`), optionally followed by the known start of
    the file names (`sub-01/anat/sub-01_acq-mprage`, possibly with the
    suffix). False: no file of the claim can be kept; True: one may.
    The filters on what the claim does not tell (an entity, the datatype
    folder, the suffix) do not rule it out: a metadata file without them
    may apply to kept files (`may_apply`). `include` and `exclude` never
    rule a claim out.
    """
    rel = _normalize(prefix)
    parts = tuple(p for p in rel.split("/") if p)
    if not parts:
        return True
    top = parts[0]
    if top in OPTIONAL_FOLDERS:
        return (
            top in sel.folders
            and sel._keeps_folder_file(rel, missing=None) is not False
        )
    if not top.startswith("sub-"):
        return _keeps(sel, rel)  # dataset files and folders
    if _hidden(rel):
        return False
    start, entities, datatype, suffix = _claim(parts)
    if (
        suffix is not None
        and sel.suffix
        and not _label_in(suffix, sel.suffix)
        and _names_data(parts)
    ):
        # (a claim of companions, `*_events`, may hold files that apply
        # to kept data: their suffix does not rule them out)
        return False
    f = _filter_for(
        _key(sel),
        include=False,
        only=entities,
        datatype=datatype,
        suffix=False,
    )
    return f.could_match(start)
