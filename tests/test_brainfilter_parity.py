"""Parity of `Selection` with brainfilter's `BidsFilter`, on the same listings.

The listings and filters are those of `test_bids_select.py` and
`test_bids_select_modalities.py`. Each case runs today's `Selection` and
the equivalent `BidsFilter` and asserts they agree. Known differences are
strict `xfail`, labelled as in the brainfilter migration plan, so that
each upstream (or brainspresso) fix flips one of them:

* U2: `select()` cannot treat the listing root as a dataset root when the
  listing has no `dataset_description.json` (upstream fix coming);
* U4: `sessions.tsv` should follow any kept file of its subject
  (upstream fix coming);
* U5: `exclude` should see a folder recording (`*.ds/`) as one item
  (upstream fix coming);
* D1/D3: orphan sidecars and per-path sidecar verdicts, replaced by the
  sidecar rule of the owner decisions (strict on data, a sidecar with a
  complete data-file name gets its recording's verdict, a sidecar that
  applies to no data file of a listing is dropped);
* D2: unknown folders inside a datatype folder are dropped by brainfilter
  (accepted behaviour change).

Optional folders (`derivatives/`, `docs/`...) stay brainspresso policy and
never reach brainfilter, so they are left out of the comparison.
"""
import re
from pathlib import Path

import pytest
import test_bids_select as flat
import test_bids_select_modalities as modalities
from brainfilter import BidsFilter, Not

from brainspresso.bids.select import (
    _DATA,
    OPTIONAL_FOLDERS,
    Selection,
    _classify,
)

CTF = modalities.CTF


def as_filter(sel: Selection) -> BidsFilter:
    """The `BidsFilter` equivalent to a `Selection` (plan, PR 1 `_filter`)."""
    entities = {k: set(v) for k, v in sel.entities.items()}
    for key in ("ses", "task"):
        if getattr(sel, key):
            entities[key] = set(getattr(sel, key))
    if sel.sub:
        # an empty difference must keep nothing, not everything (U6b)
        entities["sub"] = (set(sel.sub) - set(sel.exclude_sub)) \
            or {"__none__"}
    elif sel.exclude_sub:
        entities["sub"] = Not(set(sel.exclude_sub))
    return BidsFilter(
        entities=entities,
        datatype=sorted(sel.datatype) or None,
        suffix=sorted(sel.suffix) or None,
        include=list(sel.include) or None,
        exclude=list(sel.exclude) or None,
        bidsignore=False,       # brainspresso never honoured it (D4)
    )


def outside_folders(listing):
    return [p for p in listing if p.split("/")[0] not in OPTIONAL_FOLDERS]


def xfail(label: str, why: str):
    return pytest.mark.xfail(strict=True, reason=f"{label}: {why}")


U2 = xfail("U2", "no listed dataset_description.json, so sidecars above "
           "the data file's folder are not inherited (upstream fix coming)")
U4 = xfail("U4", "sessions.tsv does not follow a kept companion of its "
           "subject (upstream fix coming)")
U5 = xfail("U5", "exclude does not see a folder recording as one item "
           "(upstream fix coming)")
D1 = xfail("D1/D3", "orphan sidecar kept by brainfilter's lenient rule 3; "
           "replaced by the section-8 sidecar rule (dropped when it "
           "applies to no data file of the listing)")
D3 = xfail("D3", "keeps() judges a sidecar with a complete data-file "
           "name leniently; the section-8 sidecar rule gives it its "
           "recording's verdict (brainspresso PR 4)")
D2 = xfail("D2", "unknown folder inside a datatype folder dropped by "
           "brainfilter (accepted behaviour change)")

FLAT = flat.LISTING
MODALITIES = modalities.LISTING + modalities.SKIPPED
ORPHANS = [
    "sub-01/eeg/sub-01_space-CapTrak_electrodes.tsv",
    "sub-02/eeg/sub-02_space-CapTrak_electrodes.tsv",
]


def alone(path: str) -> list[str]:
    """A file with what its folder holds (`test_bids_select_modalities`)."""
    folder = path.rsplit("/", 1)[0]
    return [p for p in modalities.LISTING if p.startswith(folder + "/")]


def case(name, listing, kwargs, mark=None):
    return pytest.param(listing, kwargs, id=name,
                        marks=() if mark is None else mark)


SELECT_CASES = [
    # test_bids_select.py
    case("flat-all", FLAT, {}),
    case("flat-suffix", FLAT, {"suffix": ["T1w"]}),
    case("flat-task", FLAT, {"task": ["motor"]}),
    case("flat-sub-datatype", FLAT, {"sub": ["sub-02"],
                                     "datatype": ["dwi"]}),
    case("flat-exclude_sub-ses", FLAT, {"exclude_sub": ["02"],
                                        "ses": ["2"]}),
    case("flat-globs", FLAT, {"include": ["sub-*/ses-1/anat/*"],
                              "exclude": ["*.html", "README"]}),
    # test_bids_select_modalities.py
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
    case("func-run", MODALITIES, {"datatype": ["func"],
                                  "entities": {"run": ["1"]}}),
    case("asl", MODALITIES, {"suffix": ["asl"]}),
    case("events", MODALITIES, {"suffix": ["events"],
                                "datatype": ["func"]}, U4),
    case("sample", MODALITIES, {"entities": {"sample": ["A"]}}),
    case("include-ds", MODALITIES, {"include": ["*_meg.ds"]}),
    case("exclude-meg4", MODALITIES, {"exclude": ["*.meg4"]}, U5),
    case("exclude-ds", MODALITIES, {"exclude": [CTF]}, U5),
    case("include-meg4", MODALITIES, {"include": ["*.meg4"]}),
    case("acq", MODALITIES, {"entities": {"acq": ["mprage"]}}),
    case("run-bold", MODALITIES, {"entities": {"run": ["1", "02"]},
                                  "suffix": ["bold"]}),
    case("exclude-json", MODALITIES, {"exclude": ["*.json"]}),
    case("sub-task", MODALITIES, {"sub": ["01"], "task": ["rest"]}),
    case("sub-exclude_sub", MODALITIES, {"sub": ["01", "02"],
                                         "exclude_sub": ["02"]}),
    case("sub-all-excluded", MODALITIES, {"sub": ["02"],
                                          "exclude_sub": ["02"]}),
    case("orphans", ORPHANS, {}),
    case("orphans-sub", ORPHANS, {"sub": ["01"]}),
    *(
        case(f"alone-{path.rsplit('/', 1)[1]}", alone(path), {})
        for path in [
            "sub-01/pet/sub-01_trc-FDG_recording-manual_blood.tsv",
            "sub-01/eeg/sub-01_space-CapTrak_electrodes.tsv",
            "sub-01/meg/sub-01_task-rest_meg.json",
            f"{CTF}/BadChannels",
        ]
    ),
    # known differences (plan, sections 3 and 4)
    case("no-description", [
        "T1w.json",
        "sub-01/sub-01_T1w.json",
        "sub-01/anat/sub-01_T1w.nii.gz",
        "sub-01/anat/sub-01_T1w.json",
    ], {"sub": ["01"]}, U2),
    case("orphan-sidecar", [
        "dataset_description.json",
        "sub-01/anat/sub-01_T1w.json",
    ], {"task": ["rest"]}, D1),
    case("unknown-folder", [
        "dataset_description.json",
        "sub-01/anat/sub-01_T1w.nii.gz",
        "sub-01/anat/weird_dir/file.bin",
    ], {"datatype": ["anat"]}, D2),
]


@pytest.mark.parametrize("listing, kwargs", SELECT_CASES)
def test_select_parity(listing, kwargs):
    sel = Selection(**kwargs)
    listing = outside_folders(listing)
    assert sorted(as_filter(sel).select(listing)) == sel.select(listing)


KEEPS_KWARGS = [
    {}, {"sub": ["01"]}, {"datatype": ["meg"], "task": ["rest"]},
    {"suffix": ["pet"]}, {"entities": {"sample": ["A"]}},
    {"include": ["*_meg.ds"]}, {"sub": ["01", "02"], "exclude_sub": ["02"]},
    {"exclude_sub": ["02"]}, {"entities": {"run": ["1", "02"]},
                              "suffix": ["bold"]},
    {"sub": ["01"], "task": ["rest"]},
]


@pytest.mark.parametrize("kwargs", KEEPS_KWARGS)
def test_keeps_data_parity(kwargs):
    # `keeps` of a data file (or of a file of a folder recording) is exact
    # without a listing, as `BidsFilter.keep_data`
    sel, filt = Selection(**kwargs), as_filter(Selection(**kwargs))
    for path in MODALITIES + FLAT:
        if _classify(path)[0] == _DATA:
            assert sel.keeps(path) == filt.keep_data(path), path


@pytest.mark.parametrize("kwargs", KEEPS_KWARGS)
def test_keeps_subject_parity(kwargs):
    sel, filt = Selection(**kwargs), as_filter(Selection(**kwargs))
    for label in ("01", "sub-01", "02", "sub-02", "03"):
        assert sel.keeps_subject(label) == filt.keep_subject(label), label


@D3
def test_complete_sidecar_follows_its_recording():
    # Section-8 sidecar rule 1: a sidecar with a complete data-file name
    # gets its recording's verdict (the `roast(task=...)` quirk; PR 4)
    sel = Selection(task=["rest"])
    path = "sub-01/anat/sub-01_T1w.json"
    assert sel.keeps(path) == as_filter(sel).keep_data(path)


def test_brainfilter_pins_agree():
    # setup.cfg and conda.yaml pin the same brainfilter commit
    root = Path(__file__).resolve().parent.parent
    pin = re.compile(r"brainfilter @ git\+https://github\.com/balbasty/"
                     r"brainfilter@([0-9a-f]{40})")
    pins = {name: pin.findall((root / name).read_text())
            for name in ("setup.cfg", "conda.yaml")}
    assert all(len(found) == 1 for found in pins.values()), pins
    assert pins["setup.cfg"] == pins["conda.yaml"]
