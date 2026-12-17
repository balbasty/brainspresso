"""Parity of the selection on brainfilter with the former selection.

The former `Selection` (its own BIDS parser and inheritance rules) and the
selection on brainfilter (`bids.select`) on the same listings and
filters: `select`, `keeps` and claims (`keeps(..., partial=True)` against
`could_keep`). The former selection is `legacy_select.py` (a verbatim
copy, to be deleted one release after the migration); a draw with globs
is compared with the former selection of the labels they match. A
change of what brainfilter associates (a new pin) fails here. The cases
are those of `test_bids_select.py` and
`test_bids_select_modalities.py` (`FLAT`, `MODALITIES`), and a seeded
fuzz of filter x listing draws from a pool that adds sbref,
BrainVision, ASL with M0, field maps, `.bval`/`.bvec`, phenotype, files
that are not BIDS, optional folders and glob labels.

Every difference must fall into one of the intended behaviour changes of
the migration (docs/design/p8-brainfilter-migration.md, section 4):

1. `blood`: `*_blood.tsv` is data (and its sidecar follows it);
2. `include`: `include` tests every kind of file;
3. `companion`: a companion asked for by its suffix does not drag in the
   other companions of its folder, and brings `sessions.tsv`, not
   `scans.tsv`;
4. `roast-sidecar`: the sidecar of an image in a datatype folder follows
   its image;
5. `meg-system`: MEG calibration and crosstalk files are judged strictly;
6. `two-valued`: claims are two-valued;
8. `grouped`: sbref, m0scan, magnitudes and mrsref come with their
   recordings (`associated=True`);
9. `glob`: glob labels are accepted (a draw with globs is compared with
   the former selection of the labels they match);
10. `exclude-sub-top`: a top-level sidecar, of no subject, is kept under
    `--exclude-sub` when the other filters match it, whatever the listing
    holds (review of #9).

(Change 7, the OpenNeuro token, is not a selection change.) A difference
in no class fails.
"""

from __future__ import annotations

import fnmatch
import random
import re
from collections import Counter
from pathlib import Path

import legacy_select
import pytest
import test_bids_select as flat
import test_bids_select_modalities as modalities
from brainfilter import BidsFilter, PureBidsPath

from brainspresso.bids import select as _select
from brainspresso.bids.select import Selection

CTF = modalities.CTF

FLAT = flat.LISTING
MODALITIES = modalities.LISTING + modalities.SKIPPED
#: Added to the pool of the fuzz
EXTRA = [
    # sbref (func and dwi), events, a run without its sidecar
    "sub-03/sub-03_scans.tsv",
    "sub-03/func/sub-03_task-rest_run-1_bold.nii.gz",
    "sub-03/func/sub-03_task-rest_run-1_bold.json",
    "sub-03/func/sub-03_task-rest_run-1_sbref.nii.gz",
    "sub-03/func/sub-03_task-rest_run-1_sbref.json",
    "sub-03/func/sub-03_task-rest_run-1_events.tsv",
    "sub-03/func/sub-03_task-motor_run-2_bold.nii.gz",
    "sub-03/dwi/sub-03_acq-b1000_dwi.nii.gz",
    "sub-03/dwi/sub-03_acq-b1000_dwi.bval",
    "sub-03/dwi/sub-03_acq-b1000_dwi.bvec",
    "sub-03/dwi/sub-03_acq-b1000_dwi.json",
    "sub-03/dwi/sub-03_acq-b1000_sbref.nii.gz",
    # BrainVision
    "task-oddball_eeg.json",
    "sub-03/eeg/sub-03_task-oddball_eeg.vhdr",
    "sub-03/eeg/sub-03_task-oddball_eeg.vmrk",
    "sub-03/eeg/sub-03_task-oddball_eeg.eeg",
    "sub-03/eeg/sub-03_task-oddball_channels.tsv",
    "sub-03/eeg/sub-03_task-oddball_events.tsv",
    # ASL with M0
    "sub-03/perf/sub-03_asl.nii.gz",
    "sub-03/perf/sub-03_asl.json",
    "sub-03/perf/sub-03_m0scan.nii.gz",
    "sub-03/perf/sub-03_m0scan.json",
    "sub-03/perf/sub-03_aslcontext.tsv",
    # field maps
    "sub-03/fmap/sub-03_phasediff.nii.gz",
    "sub-03/fmap/sub-03_phasediff.json",
    "sub-03/fmap/sub-03_magnitude1.nii.gz",
    "sub-03/fmap/sub-03_magnitude2.nii.gz",
    "sub-03/fmap/sub-03_dir-AP_epi.nii.gz",
    "sub-03/fmap/sub-03_dir-AP_epi.json",
    # spectroscopy
    "sub-03/mrs/sub-03_svs.nii.gz",
    "sub-03/mrs/sub-03_mrsref.nii.gz",
    # anatomy, sessions, inherited sidecars
    "sub-03/anat/sub-03_rec-norm_T1w.nii.gz",
    "sub-04/sub-04_sessions.tsv",
    "sub-04/sub-04_T1w.json",
    "sub-04/ses-1/sub-04_ses-1_scans.tsv",
    "sub-04/ses-1/anat/sub-04_ses-1_T1w.nii.gz",
    "sub-04/ses-2/anat/sub-04_ses-2_T1w.nii.gz",
    "sub-04/ses-2/anat/sub-04_ses-2_T1w.json",
    # a sidecar without its image, with what the image would bring
    # (review of #9: `include` brings none of them)
    "sub-05/func/sub-05_task-rest_bold.json",
    "sub-05/func/sub-05_task-rest_sbref.nii.gz",
    "sub-05/func/sub-05_task-rest_events.tsv",
    # sidecars inherited in the folder of their images (review of #9:
    # `keeps`, with no listing, gives them the verdict of the image they
    # name; a listing brings them along with the images they apply to)
    "sub-06/func/sub-06_bold.json",
    "sub-06/func/sub-06_task-rest_bold.json",
    "sub-06/func/sub-06_task-rest_run-1_bold.nii.gz",
    "sub-06/func/sub-06_task-rest_run-2_bold.nii.gz",
    # phenotype, files that are not BIDS, optional folders
    "phenotype/hads.tsv",
    "phenotype/hads.json",
    "notes.txt",
    "sub-03/anat/notes.txt",
    "sub-03/sub-03_notes.md",
    "code/run.py",
    "stimuli/x.png",
    "docs/README.md",
    "logs/run.log",
    "derivatives/fs/dataset_description.json",
    "derivatives/fs/sub-03/stats/aseg.stats",
    "sourcedata/sub-03/raw.tgz",
]
POOL = sorted(set(FLAT + MODALITIES + EXTRA))
CLAIMS = [
    "",
    "sub-01",
    "sub-02",
    "sub-03",
    "sub-04/ses-1",
    "sub-04/ses-2/anat",
    "sub-01/anat",
    "sub-01/ses-1/anat",
    "sub-01/func",
    "sub-01/eeg",
    "sub-01/func/sub-01_task-rest",
    "sub-01/anat/sub-01_acq-mprage",
    "sub-01/anat/sub-01_acq-mprage_T1w",
    "sub-01/anat/sub-01_acq-space_",
    "sub-03/func/sub-03_task-rest_run-1_bold",
    "sub-03/eeg/sub-03_task-oddball_",
    "sub-01/meg/sub-01_task-rest_meg",
    "derivatives/fs",
    "derivatives/fs/sub-03",
    "sourcedata/sub-03",
    # claims of companions (review of #9: their suffix rules none out)
    "sub-01/eeg/sub-01_task-rest_events",
    "sub-01/func/sub-01_task-rest_events",
    "sub-01/meg/sub-01_task-rest_channels",
    "sub-03/perf/sub-03_aslcontext",
    "phenotype",
    "README",
]

#: Values of each filter of the fuzz (labels, globs, prefixed labels)
LABELS = {
    "sub": ["01", "02", "03", "04", "sub-01", "0*", "0[12]", "?3"],
    "exclude_sub": ["01", "02", "03", "sub-02", "*1"],
    "ses": ["1", "2", "?"],
    "task": ["rest", "motor", "noise", "oddball", "tap", "stroop", "r*"],
    "datatype": [
        "anat",
        "func",
        "dwi",
        "fmap",
        "perf",
        "eeg",
        "meg",
        "pet",
        "micr",
        "nirs",
        "beh",
        "ieeg",
        "mrs",
        "f*",
    ],
    "suffix": [
        "T1w",
        "T2w",
        "bold",
        "sbref",
        "dwi",
        "eeg",
        "meg",
        "pet",
        "blood",
        "events",
        "channels",
        "asl",
        "m0scan",
        "phasediff",
        "magnitude1",
        "epi",
        "svs",
        "physio",
        "beh",
        "SEM",
        "T*w",
        "electrodes",
    ],
    "include": [
        "*.nii.gz",
        "*_meg.ds",
        "sub-0*/anat/*",
        "*.json",
        "*.vhdr",
        "*.meg4",
        "sub-01/*",
    ],
    "exclude": [
        "*.json",
        "*.meg4",
        "README*",
        "*_meg.ds",
        "*.tsv",
        "phenotype/*",
        "derivatives/*",
        "*.vmrk",
    ],
    "folders": ["derivatives", "sourcedata", "code", "docs"],
}
ENTITIES = {
    "run": ["1", "01", "2"],
    "acq": ["mprage", "b1000", "crosstalk", "m*"],
    "sample": ["A", "B"],
    "rec": ["norm"],
    "dir": ["AP"],
}


# ----------------------------------------------------------------------
#   The former selection, and the new one
# ----------------------------------------------------------------------


def former(kwargs: dict, listing: list[str], claims=CLAIMS) -> tuple:
    """The former select, keeps (of the listing) and claims."""
    sel = legacy_select.Selection(**kwargs)
    return (
        sel.select(listing),
        [sel.keeps(p) for p in listing],
        [sel.keeps(c, partial=True) for c in claims],
    )


def current(kwargs: dict, listing: list[str], claims=CLAIMS):
    """The selection on brainfilter: select, keeps and claims."""
    sel = Selection(**kwargs)
    return (
        sel.select(listing),
        [sel.keeps(p) for p in listing],
        [sel.could_keep(c) for c in claims],
    )


def _is_glob(value: str) -> bool:
    return any(c in value for c in "*?[")


def has_globs(kwargs: dict) -> bool:
    """Whether a draw has glob labels (not `include`/`exclude` globs)."""
    values = [
        v
        for k, vs in kwargs.items()
        if k in LABELS and k not in ("include", "exclude", "folders")
        for v in vs
    ]
    values += [v for vs in kwargs.get("entities", {}).values() for v in vs]
    return any(_is_glob(v) for v in values)


def _labels(key: str, pool: list[str]) -> set[str]:
    """Labels of an entity (or the datatypes, the suffixes) of a pool."""
    out = set()
    for path in pool:
        p = PureBidsPath(path)
        if key == "datatype":
            value = p.datatype
        elif key == "suffix":
            value = p.suffix
        elif key == "sub":
            value = p.subject
        elif key == "ses":
            value = p.session
        else:
            value = p.entities.get(key)
        if value:
            out.add(str(value))
    return out


def expand(kwargs: dict, pool: list[str] = POOL) -> dict:
    """The labels of the pool that the glob labels of a draw match."""

    def labels(key, values):
        prefix = f"{key}-"
        out = set()
        for value in values:
            value = value[len(prefix) :] if value.startswith(prefix) else value
            if _is_glob(value):
                out |= {
                    v
                    for v in _labels(key, pool)
                    if fnmatch.fnmatchcase(v, value)
                }
            else:
                out.add(value)
        return sorted(out) or ["__none__"]

    out = dict(kwargs)
    for key in ("sub", "exclude_sub", "ses", "task", "datatype", "suffix"):
        if key in out:
            out[key] = labels("sub" if key == "exclude_sub" else key, out[key])
    if "entities" in out:
        out["entities"] = {k: labels(k, v) for k, v in out["entities"].items()}
    return out


# ----------------------------------------------------------------------
#   Classes of differences
# ----------------------------------------------------------------------

_GROUPED = ("sbref", "m0scan", "magnitude1", "magnitude2", "mrsref")


def _name(path: str) -> PureBidsPath:
    return PureBidsPath(path)


def _matches(path: str, globs) -> bool:
    return any(fnmatch.fnmatchcase(path, g) for g in globs)


def _below(folder: str, paths) -> list[str]:
    return [p for p in paths if p.startswith(folder + "/")]


def _included(sel: Selection, path: str, listing: list[str]) -> bool:
    """
    Whether `include` alone keeps a path (with what comes along).

    A sidecar of an image that the listing does not hold stands for it
    only if `include` matches the image.
    """
    rest = [p for p in listing if _select._place(p) == _select._BIDS]
    stems = {p.partition(".")[0] for p in rest}
    images = [
        _name(p).with_extension(".nii.gz").as_posix()
        for p in rest
        if p.endswith(".json")
        and _name(p).subject is not None
        and _select._image_sidecar(_name(p))
    ]
    images = [
        i for i in images if i.partition(".")[0] not in stems or i not in rest
    ]
    images = [i for i in images if _matches(i, sel.include) and i not in rest]
    f = BidsFilter(include=_select._globs(sel.include), bidsignore=False)
    return path in f.select([*rest, *images], associated=True)


def classify(
    kwargs: dict,
    what: str,
    path: str,
    old,
    new,
    kept: set[str],
    listing: list[str],
) -> str | None:
    """
    The class of change that explains a difference, or None.

    Parameters
    ----------
    kwargs : dict
        Filters of the draw (globs expanded)
    what : {"select", "keeps", "claim"}
        Which result differs
    path : str
        The path (or claim) that differs
    old, new
        Its former and new verdict (for `select`: kept or not)
    kept : set[str]
        What the new selection keeps
    """
    sel = Selection(**kwargs)
    if what == "claim":
        return None
    p = _name(path)
    name = p.name
    system = "acq-crosstalk" in name or "acq-calibration" in name
    if what == "keeps":
        if p.datatype is not None and _select._image_sidecar(p):
            return "roast-sidecar"
        if "_blood." in name and old and not new:
            return "blood"
        if system:
            return "meg-system"
        return None
    if system:
        return "meg-system"
    if new and not old and "/" not in path and sel.exclude_sub and not sel.sub:
        # a top-level sidecar has no subject: `exclude_sub` keeps it
        return "exclude-sub-top"
    if "_blood." in name and old and not new:
        return "blood"  # (data: `include` judges it)
    if sel.include and (
        _included(sel, path, listing) if new else p.kind != "data"
    ):
        # a file that `include` matches, or that comes along with one
        # (the other parts of a recording, a group); metadata that the
        # former selection brought along with a file `include` matched
        # (a sidecar without its image stood for it: it does now only if
        # `include` matches the image)
        return "include"
    if new and not old and p.suffix in _GROUPED:
        return "grouped"
    if old and not new:
        folder = path.rpartition("/")[0]
        if p.suffix == "scans":
            folder = folder or "."
        data = [q for q in _below(folder, kept) if _name(q).kind == "data"]
        if not data and (
            p.kind in ("companion", "table")
            or (p.kind == "sidecar" and not _select._image_sidecar(p))
        ):
            # a companion kept by its own name brings neither the
            # other companions of its folder nor `scans.tsv`
            return "companion"
    if new and not old and p.suffix == "sessions":
        if any(
            _name(q).kind == "companion"
            for q in _below(path.rpartition("/")[0], kept)
        ):
            return "companion"  # (brought by a kept companion)
    return None


def compare(kwargs: dict, listing: list[str]) -> Counter:
    """
    Compare the former and the new selection on a listing.

    Parameters
    ----------
    kwargs : dict
        Filters of the draw
    listing : list[str]
        Paths of the listing

    Returns
    -------
    Counter
        Differences by class; an unexplained difference is counted under
        `(what, path, old, new)`
    """
    glob = has_globs(kwargs)
    reference = expand(kwargs) if glob else kwargs
    old = former(reference, listing)
    new = current(kwargs, listing)
    kept = set(new[0])
    found = []
    o_sel = set(old[0])
    for path in sorted(o_sel ^ kept):
        found.append(("select", path, path in o_sel, path in kept))
    for path, o, n in zip(listing, old[1], new[1]):
        if o != n:
            found.append(("keeps", path, o, n))
    for claim, o, n in zip(CLAIMS, old[2], new[2]):
        if (o is False) != (n is False):
            found.append(("claim", claim, o, n))
    out = Counter()
    for what, path, o, n in found:
        cls = classify(reference, what, path, o, n, kept, listing)
        out[cls or (what, path, o, n)] += 1
    if glob:
        out["glob"] += 1  # a draw with glob labels
    return out


# ----------------------------------------------------------------------
#   Draws
# ----------------------------------------------------------------------


def draw(rng: random.Random) -> tuple[dict, list[str]]:
    """A filter and a listing."""
    kwargs = {}
    for _ in range(rng.choice([0, 1, 1, 2, 2, 3])):
        key = rng.choice([*LABELS, "entities"])
        if key == "entities":
            ent = rng.choice(list(ENTITIES))
            kwargs.setdefault("entities", {})[ent] = rng.sample(
                ENTITIES[ent], rng.randint(1, min(2, len(ENTITIES[ent])))
            )
        else:
            kwargs[key] = rng.sample(LABELS[key], rng.randint(1, 2))
    keep = rng.random()
    listing = [p for p in POOL if rng.random() < max(keep, 0.3)]
    return kwargs, listing


SEED = 20261201
DRAWS = 4000


def draws(n: int = DRAWS, seed: int = SEED):
    rng = random.Random(seed)
    for _ in range(n):
        yield draw(rng)


# ----------------------------------------------------------------------
#   Tests
# ----------------------------------------------------------------------


def case(name, listing, kwargs):
    return pytest.param(listing, kwargs, id=name)


#: The cases of `test_bids_select.py` and `test_bids_select_modalities.py`
CASES = [
    case("flat-all", FLAT, {}),
    case("flat-suffix", FLAT, {"suffix": ["T1w"]}),
    case("flat-task", FLAT, {"task": ["motor"]}),
    case("flat-sub-datatype", FLAT, {"sub": ["sub-02"], "datatype": ["dwi"]}),
    case("flat-exclude_sub-ses", FLAT, {"exclude_sub": ["02"], "ses": ["2"]}),
    case(
        "flat-globs",
        FLAT,
        {"include": ["sub-*/ses-1/anat/*"], "exclude": ["*.html", "README"]},
    ),
    case("flat-folders", FLAT, {"folders": ["derivatives"]}),
    case("all", MODALITIES, {}),
    case("eeg", MODALITIES, {"datatype": ["eeg"], "sub": ["01"]}),
    case("ieeg", MODALITIES, {"datatype": ["ieeg"]}),
    case("sub-02", MODALITIES, {"sub": ["02"]}),
    case("pet", MODALITIES, {"suffix": ["pet"]}),
    case("pet-sub", MODALITIES, {"datatype": ["pet"], "sub": ["01"]}),
    case("blood", MODALITIES, {"suffix": ["blood"]}),
    case("pet-none", MODALITIES, {"suffix": ["pet"], "sub": ["02"]}),
    case("meg", MODALITIES, {"suffix": ["meg"], "sub": ["01"]}),
    case("meg-task", MODALITIES, {"datatype": ["meg"], "task": ["rest"]}),
    case("nirs", MODALITIES, {"datatype": ["nirs"]}),
    case("motion", MODALITIES, {"suffix": ["motion"]}),
    case("beh", MODALITIES, {"suffix": ["beh"]}),
    case(
        "func-run",
        MODALITIES,
        {"datatype": ["func"], "entities": {"run": ["1"]}},
    ),
    case("asl", MODALITIES, {"suffix": ["asl"]}),
    case("events", MODALITIES, {"suffix": ["events"], "datatype": ["func"]}),
    case("sample", MODALITIES, {"entities": {"sample": ["A"]}}),
    case("include-ds", MODALITIES, {"include": ["*_meg.ds"]}),
    case("exclude-meg4", MODALITIES, {"exclude": ["*.meg4"]}),
    case("exclude-ds", MODALITIES, {"exclude": [CTF]}),
    case("include-meg4", MODALITIES, {"include": ["*.meg4"]}),
    case("acq", MODALITIES, {"entities": {"acq": ["mprage"]}}),
    case(
        "run-bold",
        MODALITIES,
        {"entities": {"run": ["1", "02"]}, "suffix": ["bold"]},
    ),
    case("exclude-json", MODALITIES, {"exclude": ["*.json"]}),
    case("sub-task", MODALITIES, {"sub": ["01"], "task": ["rest"]}),
    case(
        "sub-exclude_sub",
        MODALITIES,
        {"sub": ["01", "02"], "exclude_sub": ["02"]},
    ),
    case(
        "sub-all-excluded", MODALITIES, {"sub": ["02"], "exclude_sub": ["02"]}
    ),
    case("exclude_sub", MODALITIES, {"exclude_sub": ["01"]}),
    case("glob-sub", MODALITIES, {"sub": ["0*"], "datatype": ["eeg"]}),
    case(
        "folders-sub", MODALITIES, {"folders": ["derivatives"], "sub": ["01"]}
    ),
]

#: The classes of section 4 (`classify`), and "glob", a draw with globs
CLASSES = {
    "blood",
    "include",
    "companion",
    "roast-sidecar",
    "meg-system",
    "two-valued",
    "grouped",
    "glob",
    "exclude-sub-top",
}


def unexplained(found: Counter) -> list:
    return [k for k in found if k not in CLASSES]


@pytest.mark.parametrize("listing, kwargs", CASES)
def test_cases(listing, kwargs):
    assert not unexplained(compare(kwargs, listing))


CHUNKS = 8


@pytest.mark.parametrize("chunk", range(CHUNKS))
def test_fuzz(chunk):
    found = Counter()
    for i, (kwargs, listing) in enumerate(draws()):
        if i % CHUNKS == chunk:
            for key, n in compare(kwargs, listing).items():
                found[key if key in CLASSES else (i, kwargs, key)] += n
    assert not unexplained(found), unexplained(found)[:10]


def test_fuzz_finds_every_class():
    # the pool and the filters exercise each class (a check of the fuzz)
    found = Counter()
    for kwargs, listing in list(draws())[:500]:
        found.update(compare(kwargs, listing))
    assert {
        "blood",
        "include",
        "companion",
        "roast-sidecar",
        "meg-system",
        "grouped",
        "glob",
        "exclude-sub-top",
    } <= set(found)


# ----------------------------------------------------------------------
#   Invariants of the new selection
# ----------------------------------------------------------------------


def _added_data(sel: Selection, path: str) -> bool:
    """
    A data file that association adds, or its sidecar.

    `keeps` judges a data file (and the sidecar of an image) by its own
    name, with no listing: the images of a group (`grouped`), the blood
    of a PET image (`blood`), and the other parts of a recording that
    `include` matched are not kept on their own.
    """
    p = _name(path)
    return (
        p.suffix in _GROUPED
        or p.suffix == "blood"
        or (bool(sel.include) and p.kind in ("data", "sidecar"))
    )


def _inherited(path: str, kept: list[str]) -> bool:
    """
    A sidecar that kept data files (or the sidecars that stand for
    them) inherit (`sub-01_bold.json`).

    `keeps`, with no listing, gives the sidecar of an image in a
    datatype folder the verdict of the image it names, while it may
    apply to other images of its folder (a documented limitation).
    """
    p = _name(path)
    return p.kind == "sidecar" and any(
        q != path
        and _name(q).kind in ("data", "sidecar")
        and p.applies_to(_name(q))
        for q in kept
    )


def _folders(listing: list[str]) -> set[str]:
    out = set(CLAIMS)
    for path in listing:
        parts = path.split("/")
        out.update("/".join(parts[:i]) for i in range(1, len(parts)))
    return out


@pytest.mark.parametrize("chunk", range(CHUNKS))
def test_invariants(chunk):
    for i, (kwargs, listing) in enumerate(draws(DRAWS // 4)):
        if i % CHUNKS != chunk:
            continue
        sel = Selection(**kwargs)
        kept = sel.select(listing)
        # idempotent, `exclude` aside: it applies last, so a file that
        # it drops may have brought another (the `sessions.tsv` of a
        # `coordsystem.json`, under `--exclude "*.json"`)
        whole = Selection(
            **{k: v for k, v in kwargs.items() if k != "exclude"}
        )
        found = whole.select(listing)
        assert whole.select(found) == found, (i, kwargs)
        assert sel.select(found) == kept, (i, kwargs)
        # what select keeps, keeps keeps (but the data association adds)
        for path in kept:
            assert (
                sel.keeps(path)
                or _added_data(sel, path)
                or _inherited(path, kept)
            ), (i, kwargs, path)
        # a file that `keeps` keeps is in no claim ruled out: its folder,
        # nor the start of its name
        for path in listing:
            parts = path.split("/")
            if (
                parts[0].startswith("sub-")
                and len(parts) > 2
                and sel.keeps(path)
            ):
                stem = path.partition(".")[0]
                for claim in ("/".join(parts[:-1]), stem):
                    assert sel.could_keep(claim), (i, kwargs, path, claim)
        # nothing is selected below a folder ruled out
        for folder in _folders(listing):
            if folder and not sel.could_keep(folder):
                below = [
                    p
                    for p in kept
                    if p.startswith(folder + "/") or p.startswith(folder + "_")
                ]
                assert not below, (i, kwargs, folder, below)
        # a sidecar and its image get the same verdict (`include` and
        # `exclude` aside: they see the path)
        sel = Selection(
            **{
                k: v
                for k, v in kwargs.items()
                if k not in ("include", "exclude")
            }
        )
        if True:
            stems = {
                p.partition(".")[0]: p
                for p in listing
                if _name(p).kind == "data"
            }
            for path in listing:
                p = _name(path)
                image = stems.get(path.partition(".")[0])
                if image and p.datatype and _select._image_sidecar(p):
                    assert sel.keeps(path) == sel.keeps(image), (
                        i,
                        kwargs,
                        path,
                    )


def test_brainfilter_pins_agree():
    # setup.cfg and conda.yaml pin the same brainfilter commit
    root = Path(__file__).resolve().parent.parent
    pin = re.compile(
        r"brainfilter @ git\+https://github\.com/brainspresso/"
        r"brainfilter@([0-9a-f]{40})"
    )
    pins = {
        name: pin.findall((root / name).read_text())
        for name in ("setup.cfg", "conda.yaml")
    }
    assert all(len(found) == 1 for found in pins.values()), pins
    assert pins["setup.cfg"] == pins["conda.yaml"]
