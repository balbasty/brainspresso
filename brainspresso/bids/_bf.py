"""
`Selection` on brainfilter: the filter builder and the new predicates.

A `Selection` is turned into a `brainfilter.BidsFilter` (`_filter_for`),
which judges the files of the subject trees and the top-level sidecars:
by their names, and, in a listing (`select`), with the files they need
(`associated=True`: sidecars, companions, the images of their group,
tables). The rest is brainspresso policy (`bids.select`): the dataset
files, the optional folders, hidden files, and `exclude`, which applies
to every kept file but `dataset_description.json` (brainfilter's does not
apply to the files association adds).

Paths are `/`-separated strings relative to the dataset root, on every
platform. brainfilter is imported in the functions only (startup time of
`bx --help`).
"""
from __future__ import annotations

import fnmatch
import functools
import re
from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Iterable

from brainspresso.bids import select as _policy

if TYPE_CHECKING:
    from brainfilter import BidsFilter

    from brainspresso.bids.select import Selection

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
        frozenset(sel.sub), frozenset(sel.exclude_sub), frozenset(sel.ses),
        frozenset(sel.datatype), frozenset(sel.suffix), frozenset(sel.task),
        frozenset(sel.include), frozenset(sel.exclude),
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

    `exclude_sub` keeps the files of the other subjects only: a file of no
    subject (a top-level sidecar) does not match it, as it does not match
    `sub`, and comes along with the files it applies to.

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
    from brainfilter import (  # noqa: PLC0415 (startup time of bx --help)
        BidsFilter,
        Missing,
        Not,
    )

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
        extra.append(BidsFilter(sub=Not([*sorted(exclude_sub), Missing])))
    elif sub:
        # (an empty difference keeps nothing, not everything)
        entities["sub"] = sorted(sub - exclude_sub) or Not(set())
    elif exclude_sub:
        entities["sub"] = Not([*sorted(exclude_sub), Missing])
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


def _without_sub(key: tuple) -> tuple:
    """`key` without its subject filters."""
    return (frozenset(), frozenset(), *key[2:])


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
    return bool(sel.exclude) and path != _DESCRIPTION and \
        _exclude_for(frozenset(sel.exclude)).matches(path) is False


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
    if path in _policy.TOP_LEVEL_FILES:
        return _KEEP
    top, sep, _ = path.partition("/")
    if sep:
        if top in _policy.OPTIONAL_FOLDERS:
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

def select(sel: Selection, paths: Iterable[str]) -> list[str]:
    """Return the subset of `paths` that a selection keeps (sorted)."""
    key = _key(sel)
    kept, rest, check = set(), [], []
    for path in paths:
        place = _place(path)
        if place == _BIDS:
            rest.append(path)
        elif place == _KEEP or (
            place == _FOLDER and path.partition("/")[0] in sel.folders
            and sel._keeps_folder_file(path)
        ):
            if "/." in path:
                check.append(path)      # (hidden: brainfilter tells)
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
    image: it brings what the image would (the sidecars above it, the
    companions). With `exclude_sub` alone, a top-level metadata file that
    applies to no file of the listing, or whose suffix is asked for, is
    kept if the other filters keep it, as a file of no subject passes
    `exclude_sub`.
    """
    from brainfilter import (  # noqa: PLC0415 (startup time of bx --help)
        BidsFilter,
        PureBidsPath,
    )

    f = _filter_for(key)
    kept = set(f.select(rest, associated=True))
    # sidecars of images that the listing does not hold
    stems = {p.partition(".")[0] for p in rest
             if not p.endswith(_SIDECAR_EXTENSIONS)}
    ghosts = []
    for path in kept:
        if path.endswith(_SIDECAR_EXTENSIONS) and "/" in path \
                and path.partition(".")[0] not in stems:
            p = PureBidsPath(path)
            if p.subject is not None and _image_sidecar(p):
                ghosts.append(str(p.with_extension(".nii.gz")))
    if ghosts:
        ghosts = sorted(set(ghosts) - set(rest))
        g = f | BidsFilter(
            include=[re.compile(r"\A" + re.escape(g) + r"\Z")
                     for g in ghosts],
            bidsignore=False,
        )
        kept = set(g.select([*rest, *ghosts], associated=True)) \
            - set(ghosts)
    if sel.exclude_sub and not sel.sub:
        top = [p for p in rest if "/" not in p and p not in kept
               and _filter_for(_without_sub(key)).matches(p) is not False]
        if top and not sel.suffix:
            # (with a suffix filter, those it keeps were asked for)
            data = BidsFilter(kind="data", bidsignore=False)
            applied = set(data.select(
                [*rest, *ghosts], associated={"sidecar", "companion"}))
            top = [p for p in top if p not in applied]
        kept.update(top)
    return kept


def matches(sel: Selection, relpath: str) -> bool:
    """Whether the filters of a selection (but `exclude`) match a name."""
    return _filter_for(_key(sel)).matches(_normalize(relpath)) is not False


def _image_sidecar(p) -> bool:
    """Whether a sidecar (or `.bval`, `.bvec`) describes an image."""
    from brainfilter import PureBidsPath  # noqa: PLC0415 (startup time of bx --help)

    if not (p.kind == "sidecar" or p.extension in (".bval", ".bvec")):
        return False
    image = p.with_extension(".nii.gz")
    if p.subject is None:
        # (a top-level sidecar: as the image of a subject would be named)
        image = PureBidsPath(f"sub-0/sub-0_{image.name}")
    return image.kind == "data"


def may_apply(sel: Selection, relpath: str) -> bool:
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
        _key(sel), include=False, only=frozenset(has - _OWN_ENTITIES),
        datatype=p.datatype is not None, suffix=_image_sidecar(p),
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
    return may_apply(sel, relpath)


def _normalize(relpath) -> str:
    relpath = str(PurePosixPath(str(relpath)))
    return "" if relpath == "." else relpath


def keeps(sel: Selection, relpath: str) -> bool:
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
        ok = relpath.partition("/")[0] in sel.folders \
            and bool(sel._keeps_folder_file(relpath)) \
            and not _hidden(relpath)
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
        match = _policy._DIR_ENTITY.fullmatch(part)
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
    prefix = "/".join(folder) + ("/" + "_".join(tokens) + "_" if tokens
                                 else "")
    return prefix, frozenset(entities), datatype, suffix


def could_keep(sel: Selection, prefix: str) -> bool:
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
    if top in _policy.OPTIONAL_FOLDERS:
        return top in sel.folders and \
            sel._keeps_folder_file(rel, missing=None) is not False
    if not top.startswith("sub-"):
        return keeps(sel, rel)          # dataset files and folders
    if _hidden(rel):
        return False
    start, entities, datatype, suffix = _claim(parts)
    if suffix is not None and sel.suffix and \
            not _label_in(suffix, sel.suffix):
        return False
    f = _filter_for(_key(sel), include=False, only=entities,
                    datatype=datatype, suffix=False)
    return f.could_match(start)
