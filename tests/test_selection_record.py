"""Records of a selection: fingerprints, scopes and manifest filters.

Written on the former selection, before it moved onto brainfilter: the
records of the state (`KeySelection.fingerprint`, `RoastPolicy.scope`),
of the manifest (`filters`) and the dataclass behaviour of `Selection`
(pickle, `replace`, `copy`) must stay byte-identical, so that an existing
dataset is never re-roasted, nor its scopes invalidated, by the
migration.
"""

import copy
import dataclasses
import json
import pickle

import pytest

from brainspresso.bids.harvest import _filters
from brainspresso.bids.keys import KeyAliases
from brainspresso.bids.layout import make_layout
from brainspresso.bids.select import Selection
from brainspresso.roast import SEEN, RoastPolicy, Shard, make_context, scope

KEYS = KeyAliases(
    {"meta": {}, "raw": {"T1w": {}, "bold": {}}, "fs": {}},
    bids={
        "T1w": {"datatype": ["anat"], "suffix": ["T1w"]},
        "bold": {
            "datatype": ["func"],
            "suffix": ["bold"],
            "entities": {"task": ["rest"]},
        },
    },
    folders={"fs": ["derivatives/fs"]},
)
#: Every field (one value per entity: a set prints in hash order)
FULL = dict(
    sub=["01", "sub-02"],
    exclude_sub=["03"],
    ses=["1"],
    datatype=["anat", "func"],
    suffix=["T1w"],
    task=["task-rest"],
    include=["*.nii.gz"],
    exclude=["*.json"],
    folders=["derivatives"],
    entities={"acq": ["mprage"], "run": ["01"]},
)
FILTERS = (
    '{"sub": ["01", "02"], "exclude_sub": ["03"], "ses": ["1"], '
    '"datatype": ["anat", "func"], "suffix": ["T1w"], "task": ["rest"], '
    '"include": ["*.nii.gz"], "exclude": ["*.json"], '
    '"folders": ["derivatives"], '
    '"entities": {"acq": "{\'mprage\'}", "run": "{\'01\'}"}}'
)
FOLDERS = '["code", "derivatives", "docs", "logs", "sourcedata", "stimuli"]'
LISTING = [
    "dataset_description.json",
    "sub-01/anat/sub-01_T1w.nii.gz",
    "sub-02/anat/sub-02_T1w.nii.gz",
    "sub-09/anat/sub-09_T1w.nii.gz",
]


@pytest.fixture
def root(tmp_path):
    make_layout("study", tmp_path / "DS")
    return tmp_path / "DS"


def test_manifest_filters():
    # (`json.dumps(..., default=str)`, as the manifest is written)
    assert json.dumps(_filters(Selection(**FULL)), default=str) == FILTERS
    assert json.dumps(_filters(Selection())) == "{}"


def test_key_selection_fingerprint():
    sel = KEYS.selection(
        ["raw"], ["bold"], sub=["01", "02"], exclude_sub=["03"], ses=["1"]
    )
    assert sel.fingerprint() == (
        '{"base": {"datatype": [], "entities": {}, "exclude": [], '
        '"exclude_sub": ["03"], "folders": ' + FOLDERS + ', "include": [], '
        '"ses": ["1"], "sub": ["01", "02"], "suffix": [], "task": []}, '
        '"keys": ["T1w", "bold"], "wanted": ["T1w"]}'
    )
    # a glob label is recorded as given
    sel = KEYS.selection([], ["bold"], sub=["0*"])
    assert sel.fingerprint() == (
        '{"base": {"datatype": [], "entities": {}, "exclude": [], '
        '"exclude_sub": [], "folders": ' + FOLDERS + ', "include": [], '
        '"ses": [], "sub": ["0*"], "suffix": [], "task": []}, '
        '"keys": ["T1w", "bold"], "wanted": ["T1w", "fs", "meta"]}'
    )


def test_roast_policy_records(root):
    ctx = make_context(
        root,
        KEYS,
        select_keys=["T1w"],
        sub=["01", "02"],
        exclude_sub=["02"],
        ses=["1"],
    )
    policy = RoastPolicy()
    base = (
        '{"base": {"datatype": [], "entities": {}, "exclude": [], '
        '"folders": ' + FOLDERS + ', "include": [], "ses": ["1"], '
        '"suffix": [], "task": []}, '
    )
    seen = policy.scope(
        ctx, Shard(lambda c: (), scope=scope(keys=("T1w", "bold"), sub=SEEN))
    )
    assert json.dumps(seen, sort_keys=True) == (
        '{"fixed": ' + base + '"declared": {"keys": ["T1w", "bold"], '
        '"sub": "seen"}, "json": "yes"}, "keys": ["T1w"], "mode": "keys", '
        '"sub": {"exclude_sub": ["02"], "sub": ["01", "02"]}}'
    )
    listed = policy.scope(
        ctx,
        Shard(
            lambda c: (), scope=scope(keys=("T1w",), sub=["01", "02", "03"])
        ),
    )
    assert json.dumps(listed, sort_keys=True) == (
        '{"fixed": ' + base + '"declared": {"keys": ["T1w"], '
        '"sub": ["01", "02", "03"]}, "json": "yes"}, "keys": ["T1w"], '
        '"mode": "keys", "sub": {"kept": ["01"]}}'
    )
    assert json.dumps(policy.fingerprint(ctx), sort_keys=True) == (
        '{"json": "yes", "selection": "{\\"base\\": {\\"datatype\\": [], '
        '\\"entities\\": {}, \\"exclude\\": [], \\"exclude_sub\\": '
        '[\\"02\\"], \\"folders\\": [\\"code\\", \\"derivatives\\", '
        '\\"docs\\", \\"logs\\", \\"sourcedata\\", \\"stimuli\\"], '
        '\\"include\\": [], \\"ses\\": [\\"1\\"], \\"sub\\": [\\"01\\", '
        '\\"02\\"], \\"suffix\\": [], \\"task\\": []}, \\"keys\\": '
        '[\\"T1w\\", \\"bold\\"], \\"wanted\\": [\\"T1w\\"]}"}'
    )


def test_fields():
    # the fields, in order: the records list them
    assert [f.name for f in dataclasses.fields(Selection)] == [
        "sub",
        "exclude_sub",
        "ses",
        "datatype",
        "suffix",
        "task",
        "include",
        "exclude",
        "folders",
        "entities",
    ]
    # no state beside the fields (a cache would be pickled, copied...)
    assert sorted(vars(Selection(**FULL))) == sorted(
        f.name for f in dataclasses.fields(Selection)
    )


def test_pickle():
    sel = Selection(**FULL)
    sel.select(LISTING)
    back = pickle.loads(pickle.dumps(sel))
    assert back == sel and vars(back) == vars(sel)
    assert json.dumps(_filters(back), default=str) == FILTERS


def test_replace():
    sel = Selection(sub=["01"])
    assert sel.select(LISTING) == LISTING[:2]
    other = dataclasses.replace(sel, sub={"02"})
    assert other.select(LISTING) == [LISTING[0], LISTING[2]]
    assert sel.select(LISTING) == LISTING[:2]
    assert json.dumps(
        _filters(dataclasses.replace(Selection(**FULL), sub={"05"})),
        default=str,
    ) == FILTERS.replace('"sub": ["01", "02"]', '"sub": ["05"]')


def test_copy_then_mutation():
    sel = Selection(sub=["01"])
    assert sel.select(LISTING) == LISTING[:2]
    other = copy.copy(sel)
    other.sub = {"09"}
    assert other.select(LISTING) == [LISTING[0], LISTING[3]]
    assert sel.select(LISTING) == LISTING[:2]
    sel.sub.add("02")  # mutated in place
    assert sel.select(LISTING) == LISTING[:3]
    deep = copy.deepcopy(sel)
    assert deep == sel and deep.select(LISTING) == LISTING[:3]
