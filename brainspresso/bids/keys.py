"""
Dataset keys (`--keys`, `--exclude-keys`) as selection predicates.

Each dataset names what can be converted with its own keys (IXI: `T1w`,
`dwi`, `meta`; OASIS-III: `TSE`, `PIB`, `fs`...). A `KeyAliases` maps
them to:

* **BIDS predicates**: `Selection` filters on the paths of the raw
  dataset (`{"suffix": ["T2w"], "entities": {"acq": ["TSE"]}}`);
* **categories**: anything that is not a set of raw BIDS files
  (metadata, phenotypes, a derivative pipeline, source-only files).
  Roasters ask `ctx.wants(category)`. A category may also be mapped to
  folders of the dataset (`folders={"fs": ["derivatives/fs"]}`), which
  the roast policy then drops when the category is not wanted.

Keys may be grouped (`raw` -> `anat` -> `T1w`...). A group selects all
the keys below it.

Classification
--------------
A path of the raw dataset is **classified** (`KeyAliases.key_of`): its
key is the first BIDS key, in declared order, whose predicate keeps it
as a data file (so more specific keys come first: `TSE`, i.e. acq-TSE
T2w, before `T2w`). `KeySelection.keeps` then decides:

1. Dataset files (`README`, `participants.tsv`, `phenotype/`...) and
   subject/session tables (`*_sessions.tsv`, `*_scans.tsv`) are not
   described by keys: kept if the subject/session filters keep them.
2. Without a key filter (all BIDS keys wanted; excluding categories
   only does not count), every path is judged by the subject/session
   filters alone: files that no key describes are kept too.
3. With a key filter, a data file is kept iff its key is wanted, and
   the sidecar of a data file in a datatype folder iff its data file
   is (`anat/sub-01_T2w.json` with `anat/sub-01_T2w.nii.gz`,
   `*_sbref.json` with the sbref); another metadata file (a sidecar
   above the datatype folder, a companion) iff a wanted key may
   describe it: a key up to its own class (in declared order) whose
   predicate, with the base filters, may apply to it under BIDS
   inheritance (`sub-01/sub-01_T2w.json` applies to both `acq-TSE_T2w`
   and `T2w`; `sub-01/sub-01_acq-TSE_T2w.json` only to `TSE`).
4. Unclassified files with a key filter: metadata (`_events.tsv`,
   `_aslcontext.tsv`, a top-level `T1w.json`) follow rule 3, against
   all keys. Other files (`_sbref`, `_m0scan`, unknown suffixes)
   follow the key of their scans: they are kept iff a wanted key whose
   predicate, without its suffix filter, still says something (a
   datatype, an entity) keeps them (`func/*_sbref` follows `bold`,
   `perf/*_m0scan` follows the ASL keys). Otherwise they are dropped.
5. Claims (`could_keep`) are judged against the wanted keys only:
   a key set with no BIDS key (`--keys meta`) answers False for every
   claim of a subject folder, so that no archive is opened for them.
6. Exclusions only (`--exclude-keys` without `--keys`): files that
   match no key are kept (data files that follow no scans, metadata
   that no key describes); unclassified files that follow the scans of
   excluded keys only are dropped. Claims are never answered False on
   keys alone (files of no key may be inside).
"""

from __future__ import annotations

import dataclasses
import json
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Collection, Iterable, Mapping

from brainspresso.bids.select import (
    _BIDS,
    OPTIONAL_FOLDERS,
    Selection,
    _hidden,
    _image_of,
    _is_glob,
    _label_in,
    _place,
    _strip,
)
from brainspresso.errors import UsageError

if TYPE_CHECKING:
    from brainfilter import PureBidsPath

# Companions that are tables of a subject or session (rule 1)
_TABLES = frozenset({"sessions", "scans"})
# What a path of the raw dataset is (`_kind_of`)
_DATA, _META = "data", "metadata"
#: The kinds of brainfilter that are metadata (the others are data)
_METADATA_KINDS = frozenset({"sidecar", "companion", "table"})
#: Entities whose labels are indices (`run-01` is `run-1`)
_INDEX = frozenset({"run", "echo", "flip", "inv", "chunk", "split"})
#: The fields of a key's predicate that `_restrict` intersects with the
#: base selection
_FIELDS = ("sub", "ses", "datatype", "suffix", "task")


def _kind_of(relpath: str) -> tuple[str | None, PureBidsPath | None]:
    """
    Whether a path of the raw dataset is data or metadata (or neither).

    The files of the subject trees and the top-level metadata: data (and
    other) files are data; sidecars, companions and tables are metadata.
    Dataset files, optional folders and hidden files are neither.
    """
    from brainfilter import PureBidsPath  # noqa: PLC0415 (startup time of bx --help)

    if _place(relpath) != _BIDS or _hidden(relpath):
        return None, None
    p = PureBidsPath(relpath)
    return (_META if p.kind in _METADATA_KINDS else _DATA), p


def _image_in_datatype(relpath: str) -> str | None:
    """Return the data file of a sidecar in a datatype folder, or None."""
    from brainfilter import PureBidsPath  # noqa: PLC0415 (startup time of bx --help)

    p = PureBidsPath(relpath)
    return _image_of(p) if p.datatype is not None else None


def _folder(p: PureBidsPath) -> str:
    """Return the folder of a file (of its recording), "" for the root."""
    return p.recording.as_posix().rpartition("/")[0]


@dataclass(frozen=True)
class _Key:
    """Predicates of a BIDS key."""

    name: str
    bare: Selection  # the key's filters alone (classification)
    branch: Selection | None  # with the base filters (claims; None:
    # the base keeps none of the key's files)
    scans: Selection | None  # without suffix filter, if any is left
    scans_branch: Selection | None


def _same(key: str, x: str, y: str) -> bool:
    """Whether label `x` is (or matches) label `y` of entity `key`."""
    if key in _INDEX and x.isdigit() and y.isdigit():
        return int(x) == int(y)
    return _label_in(x, (y,))


def _meet(key: str, base, values) -> set | None:
    """
    Return the labels of `key` that both the base and a key keep.

    No filter on one side is the other's; None if they keep no label in
    common. Two globs (`T*` and `*w`) cannot be met by their labels: the
    key's are kept (the base is applied on its own as well).
    """
    base = {str(v) for v in base or ()}
    values = {_strip(str(v), f"{key}-") for v in values or ()}
    if not base or not values:
        return base or values
    out = {x for x in values if any(_same(key, x, y) for y in base)}
    out |= {y for y in base if any(_same(key, y, x) for x in values)}
    if out:
        return out
    if any(map(_is_glob, base | values)):
        return values
    return None


def _restrict(base: Selection, predicate: Mapping) -> Selection | None:
    """
    Restrict `base` (subjects, sessions...) to the filters of a key.

    Each filter that both give is intersected (`--suffix T1w` and a key
    of `suffix=["T1w", "T2w"]` keep `T1w`). None if a filter keeps
    nothing in common.
    """
    predicate = dict(predicate)
    entities = dict(predicate.pop("entities", None) or {})
    for key in ("sub", "ses", "task"):
        if key in entities:
            predicate[key] = entities.pop(key)
    fields = {}
    for key, values in predicate.items():
        if key in _FIELDS:
            values = _meet(
                key,
                getattr(base, key),
                [values] if isinstance(values, str) else values,
            )
            if values is None:
                return None
        fields[key] = values
    merged = dict(base.entities)
    for key, values in entities.items():
        values = _meet(
            key,
            merged.get(key),
            [values] if isinstance(values, str) else values,
        )
        if values is None:
            return None
        merged[key] = values
    return dataclasses.replace(base, entities=merged, **fields)


def _scans(predicate: Mapping) -> dict | None:
    """Predicate of the scans of a key (suffix filter removed) or None."""
    out = {k: v for k, v in predicate.items() if k != "suffix" and v}
    return out or None


@dataclass
class KeySelection:
    """
    Selection of a roast.

    Subject/session filters, wanted keys and their predicates. See the
    module docstring for the rules.

    Attributes
    ----------
    base : Selection
        Subject and session filters (applied to every path, and alone
        to files outside the raw dataset: derivatives, sourcedata)
    predicates : tuple[_Key]
        BIDS keys, in declared order (classification)
    wanted : frozenset[str] | None
        Leaves wanted (BIDS keys and categories); None: everything
    filtered : bool
        Whether the BIDS keys are filtered (rules 3-5 apply)
    exclude_only : bool
        Only `--exclude-keys` was given: files that match no key are
        kept (unless they follow the scans of an excluded key)
    """

    base: Selection = field(default_factory=Selection)
    predicates: tuple = ()
    wanted: frozenset | None = None
    filtered: bool = False
    exclude_only: bool = False

    @property
    def keys(self) -> frozenset | None:
        """Leaves wanted, for the record (None: everything)."""
        return self.wanted

    def wants(self, key: str) -> bool:
        """Whether a key (a category, or a BIDS key) is wanted."""
        return self.wanted is None or key in self.wanted

    def keeps_subject(self, label: str) -> bool:
        """Whether a subject is kept (`base.keeps_subject`)."""
        return self.base.keeps_subject(label)

    # ------------------------------------------------------------------
    def key_of(self, relpath: str) -> str | None:
        """Key of a path of the raw dataset (first match), or None."""
        relpath = str(relpath)
        kind, _ = _kind_of(relpath)
        if kind is None:
            return None
        index = self._index(relpath)
        return None if index is None else self.predicates[index].name

    def _index(self, relpath: str) -> int | None:
        for i, key in enumerate(self.predicates):
            if key.bare.matches(relpath):
                return i
        return None

    def _wanted_index(self, i: int) -> bool:
        return self.predicates[i].name in self.wanted

    def _describes(self, relpath: str, kind: str) -> bool:
        """Rules 3-4 on a file that the base selection keeps."""
        index = self._index(relpath)
        if kind == _DATA:
            if index is not None:
                return self._wanted_index(index)
            follows = [
                key.name in self.wanted
                for key in self.predicates
                if key.scans is not None and key.scans.matches(relpath)
            ]
            if self.exclude_only:
                # kept unless it follows the scans of excluded keys only
                return not follows or any(follows)
            return any(follows)
        # the sidecar of a data file in a datatype folder: as its data file
        image = _image_in_datatype(relpath)
        if image is not None:
            return self._describes(image, _DATA)
        # metadata: a wanted key, up to its own class, may describe it
        stop = len(self.predicates) if index is None else index + 1
        # (with the base filters: `--suffix pet` and the keys T1w and
        # bold describe no MEG head shape, as `could_keep` says)
        describes = [
            key.name in self.wanted
            for key in self.predicates[:stop]
            if key.branch is not None and key.branch.may_apply(relpath)
        ]
        if self.exclude_only and not describes:
            return True  # metadata of no key
        return any(describes)

    def keeps(self, relpath: str) -> bool:
        """`Selection.keeps` on a path of the raw dataset."""
        relpath = str(relpath)
        if not self.base.keeps(relpath):
            return False
        if not self.filtered:
            return True
        kind, p = _kind_of(relpath)
        if kind is None or p.suffix in _TABLES:
            return True
        return self._describes(relpath, kind)

    def could_keep(self, prefix: str) -> bool:
        """`Selection.could_keep` on a claim of the raw dataset."""
        prefix = str(prefix)
        if not self.base.could_keep(prefix):
            return False
        if not self.filtered:
            return True
        parts = [p for p in prefix.split("/") if p and p != "."]
        if not parts or not parts[0].startswith("sub-"):
            return True  # dataset files and folders
        for key in self.predicates:
            if key.name not in self.wanted:
                continue
            if key.branch is not None and key.branch.could_keep(prefix):
                return True
            # unclassified files that follow the scans of a wanted key
            if key.scans_branch is not None and key.scans_branch.could_keep(
                prefix
            ):
                return True
        # (with exclusions only, files of no key may be inside)
        return self.exclude_only

    def select(self, paths: Iterable[str]) -> list[str]:
        """Paths of a listing to keep (with metadata inheritance)."""
        kept = self.base.select(paths)
        if not self.filtered:
            return kept
        by_dir: dict[str, list[tuple[PureBidsPath, bool]]] = {}
        out, meta = [], []
        for path in kept:
            kind, p = _kind_of(path)
            if kind == _DATA:
                keep = self._describes(path, kind)
                if keep:
                    out.append(path)
                parent = _folder(p)
                while True:
                    by_dir.setdefault(parent, []).append((p, keep))
                    if not parent:
                        break
                    parent = parent.rpartition("/")[0]
            elif kind == _META and p.suffix not in _TABLES:
                meta.append((path, p))
            else:
                out.append(path)
        for path, m in meta:
            applies = [
                keep
                for d, keep in by_dir.get(_folder(m), ())
                if m.applies_to(d)
            ]
            if any(applies) or (not applies and self._describes(path, _META)):
                out.append(path)
        return sorted(out)

    def fingerprint(self) -> str:
        """Stable description (state signatures)."""
        return json.dumps(
            normalize(
                {
                    "base": self.base,
                    "wanted": self.wanted,
                    "keys": [k.name for k in self.predicates],
                }
            ),
            sort_keys=True,
            default=str,
        )


def normalize(obj):
    """
    Turn a selection (dataclasses, sets...) into sorted JSON-able values.

    Parameters
    ----------
    obj : Any
        A `Selection`, a mapping, a collection or a value

    Returns
    -------
    Any
        Dicts with sorted string keys, sorted lists for sets
    """
    if dataclasses.is_dataclass(obj):
        return normalize(dataclasses.asdict(obj))
    if isinstance(obj, Mapping):
        return {str(k): normalize(v) for k, v in sorted(obj.items())}
    if isinstance(obj, (set, frozenset)):
        return sorted(map(normalize, obj))
    if isinstance(obj, (list, tuple)):
        return [normalize(v) for v in obj]
    return obj


class KeyAliases:
    """
    Keys of a dataset.

    ```python
    KEYS = KeyAliases(
        {"meta": {"pheno"}, "raw": {"anat": {"T1w", "TSE"}}},
        bids={"TSE": {"suffix": ["T2w"], "entities": {"acq": ["TSE"]}},
              "T1w": {"suffix": ["T1w"]}},
        folders={"pheno": ["phenotype"]},
    )
    ```

    Parameters
    ----------
    tree : dict | set | list
        Hierarchy of keys (as in `datasets/*/keys.py`): leaves are the
        members of sets and the dictionary keys that map to nothing.
        Empty group names (`""`) are transparent.
    bids : dict[str, dict]
        Leaf -> `Selection` filters (`suffix`, `datatype`,
        `entities`...), in classification order (first match wins).
        Leaves not listed are categories.
    folders : dict[str, list[str]]
        Category -> folders it writes, as paths of a flat BIDS view of
        the dataset (`phenotype`, `derivatives/<name>`; placed with
        `Layout.resolve`). The roast policy drops outputs in a folder whose
        categories are all unwanted.
    """

    def __init__(
        self,
        tree: Mapping | Collection[str],
        bids: Mapping[str, Mapping] | None = None,
        folders: Mapping[str, Iterable[str]] | None = None,
    ):
        self.tree = tree
        self.groups: dict[str, set[str]] = {}
        self.leaves: set[str] = set()
        self._walk(tree)
        self.bids: dict[str, dict] = {
            k: dict(v) for k, v in (bids or {}).items()
        }
        unknown = set(self.bids) - self.leaves
        if unknown:
            raise ValueError(f"BIDS predicates for unknown keys {unknown}")
        self.folders: dict[str, tuple[str, ...]] = {
            k: tuple(v) for k, v in (folders or {}).items()
        }
        unknown = set(self.folders) - self.categories
        if unknown:
            raise ValueError(f"Folders of unknown categories {unknown}")

    def _walk(self, tree) -> set[str]:
        if isinstance(tree, str):
            tree = {tree}
        if not isinstance(tree, Mapping):
            self.leaves.update(tree)
            return set(tree)
        out = set()
        for name, sub in tree.items():
            below = self._walk(sub) if sub else {name}
            if not sub:
                self.leaves.add(name)
            elif name:
                self.groups[name] = self.groups.get(name, set()) | below
            out |= below
        return out

    @property
    def names(self) -> set[str]:
        """All keys (leaves and groups)."""
        return self.leaves | set(self.groups)

    @property
    def categories(self) -> set[str]:
        """Leaves that are categories (not BIDS keys)."""
        return self.leaves - set(self.bids)

    def _lookup(self, key: str) -> set[str]:
        key = str(getattr(key, "value", key))
        for exact in (True, False):
            for name in self.names:
                if name == key if exact else name.lower() == key.lower():
                    return self.groups.get(name, set()) | (
                        {name} if name in self.leaves else set()
                    )
        raise UsageError(
            f"Unknown key {key!r}. Choose from: {sorted(self.names)}"
        )

    def expand(self, keys: Iterable[str] | str) -> set[str]:
        """Leaves selected by keys (or groups of keys)."""
        if isinstance(keys, str):
            keys = [keys]
        out = set()
        for key in keys or ():
            out |= self._lookup(key)
        return out

    def key_of(self, relpath: str) -> str | None:
        """
        Key of a path of the raw dataset.

        The first BIDS key, in declared order, whose predicate keeps it
        as a data file.
        """
        return self.selection().key_of(relpath)

    def selection(
        self,
        keys: Iterable[str] | str = (),
        exclude_keys: Iterable[str] | str = (),
        **filters,
    ) -> KeySelection:
        """
        Build the selection of a roast.

        Parameters
        ----------
        keys : list[str]
            Keys to convert (default: all)
        exclude_keys : list[str]
            Keys not to convert
        **filters
            `Selection` filters (`sub`, `exclude_sub`, `ses`...: those of
            `--sub`, `--exclude-sub`, `--ses`...)
        """
        filters.setdefault("folders", OPTIONAL_FOLDERS)
        base = Selection(**filters)
        wanted = self.expand(keys) if keys else set(self.leaves)
        wanted -= self.expand(exclude_keys)
        predicates = []
        for name, pred in self.bids.items():
            scans = _scans(pred)
            predicates.append(
                _Key(
                    name,
                    Selection(**pred),
                    _restrict(base, pred),
                    Selection(**scans) if scans else None,
                    _restrict(base, scans) if scans else None,
                )
            )
        predicates = tuple(predicates)
        return KeySelection(
            base,
            predicates,
            frozenset(wanted),
            filtered=not set(self.bids) <= wanted,
            exclude_only=not keys and bool(exclude_keys),
        )
