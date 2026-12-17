"""Speed of `Selection.select` on a large listing (slow: opt-in).

`select` on brainfilter runs on a listing of 130k paths in at most 2.5
times the time of the former selection (`legacy_select`), for filters on
subjects, sessions, datatypes, suffixes and tasks. Run with
`BRAINSPRESSO_SLOW=1 pytest tests/test_select_speed.py`.
"""

import os
import time

import legacy_select
import pytest

from brainspresso.bids.select import Selection

pytestmark = [
    pytest.mark.slow,
    pytest.mark.skipif(
        not os.environ.get("BRAINSPRESSO_SLOW"),
        reason="slow benchmark (BRAINSPRESSO_SLOW=1)",
    ),
]

#: The cap of the time of `select`, relative to the former selection
RATIO = 2.5


def listing(n_sub: int = 940) -> list[str]:
    """A dataset of `n_sub` subjects, two sessions each (~130k paths)."""
    out = [
        "dataset_description.json",
        "participants.tsv",
        "README",
        "CHANGES",
        "T1w.json",
        "task-rest_bold.json",
        "task-motor_bold.json",
    ]
    for s in range(1, n_sub + 1):
        sub = f"sub-{s:04d}"
        out.append(f"{sub}/{sub}_sessions.tsv")
        for ses in ("1", "2"):
            folder, stem = f"{sub}/ses-{ses}", f"{sub}_ses-{ses}"
            out.append(f"{folder}/{stem}_scans.tsv")
            for acq in ("mprage", "space"):
                out += [
                    f"{folder}/anat/{stem}_acq-{acq}_T1w.nii.gz",
                    f"{folder}/anat/{stem}_acq-{acq}_T1w.json",
                ]
            out += [
                f"{folder}/anat/{stem}_T2w.nii.gz",
                f"{folder}/anat/{stem}_T2w.json",
            ]
            for task in ("rest", "motor", "nback"):
                for run in (1, 2, 3):
                    q = f"{folder}/func/{stem}_task-{task}_run-{run}"
                    out += [
                        q + "_bold.nii.gz",
                        q + "_bold.json",
                        q + "_sbref.nii.gz",
                        q + "_events.tsv",
                        q + "_physio.tsv.gz",
                        q + "_physio.json",
                    ]
            out += [
                f"{folder}/dwi/{stem}_dwi.{e}"
                for e in ("nii.gz", "bval", "bvec", "json")
            ]
            out += [
                f"{folder}/fmap/{stem}_{s}"
                for s in (
                    "phasediff.nii.gz",
                    "phasediff.json",
                    "magnitude1.nii.gz",
                    "magnitude2.nii.gz",
                )
            ]
    return out


def best(fn, repeat: int = 2) -> float:
    times = []
    for _ in range(repeat):
        start = time.perf_counter()
        fn()
        times.append(time.perf_counter() - start)
    return min(times)


@pytest.mark.parametrize(
    "kwargs",
    [
        {},
        {"sub": [f"{i:04d}" for i in range(1, 60)]},
        {"exclude_sub": ["0001"]},
        {"ses": ["1"], "datatype": ["anat"]},
        {"suffix": ["bold"], "task": ["rest"]},
    ],
    ids=["all", "sub", "exclude_sub", "ses-datatype", "suffix-task"],
)
def test_select_speed(request, kwargs):
    paths = listing()
    assert len(paths) >= 130_000
    new = best(lambda: Selection(**kwargs).select(paths))
    old = best(lambda: legacy_select.Selection(**kwargs).select(paths))
    print(
        f"{request.node.callspec.id}: {new:.2f}s (former: {old:.2f}s, "
        f"{new / old:.2f}x)"
    )
    assert new <= RATIO * old, (new, old)
