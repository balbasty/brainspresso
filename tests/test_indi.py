"""
Curated INDI projects (`bx fcon1000`, `bx acpi`, `bx slim`...) against a
local fake of s3://fcp-indi, and the generic pieces they rely on (BIDS
entity order, metadata repair, inline entries, derivative filters).
"""

import asyncio
import gzip
import hashlib
import importlib
import json
import socket
import subprocess
import sys
import threading
from collections import Counter
from pathlib import Path
from xml.sax.saxutils import escape

import pytest
from aiohttp import web

from brainspresso.actions.runlock import held_states
from brainspresso.bids.harvest import (
    InlineEntry,
    replace_generated,
    sha256,
    write_inline,
)
from brainspresso.bids.hosted import describe_defaults, render
from brainspresso.bids.layout import Layout, SitesLayout
from brainspresso.bids.repair import (
    fix_intended_for,
    rename_keys,
    repair,
    repair_name,
    repair_sidecar,
    repair_table,
    task_name,
    to_number,
    unquote,
)
from brainspresso.bids.select import Selection
from brainspresso.cli import app
from brainspresso.datasets.base import Dataset
from brainspresso.datasets.indi import harvest as indi
from brainspresso.datasets.indi.acpi.dataset import ACPI
from brainspresso.datasets.indi.engine import (
    Item,
    Site,
    complete_participants,
    relabel,
    reorder_entities,
)
from brainspresso.datasets.indi.natview.dataset import NATVIEW
from brainspresso.datasets.indi.slim.dataset import SLIM
from brainspresso.sources import fcp
from brainspresso.sources.s3 import S3Bucket, S3Object

P = "data/Projects"


def blob(key: str) -> bytes:
    data = hashlib.sha256(key.encode()).digest() * 4
    # (a `.gz` object is a gzip stream: harvest checks it ends)
    return gzip.compress(data, mtime=0) if key.endswith(".gz") else data


def tsv(*rows) -> bytes:
    return "".join("\t".join(r) + "\n" for r in rows).encode()


F = f"{P}/FCON1000"
A = f"{P}/ACPI"
S = f"{P}/INDI/SLIM"
OBJECTS = {
    # --- FCON1000: two sites with a colliding label ------------------
    f"{F}/ICBM/participants.tsv": tsv(
        ["participant_id", "number", "age", "sex", "handedness"],
        ["sub-00448", "1", "25", " m ", "R"],
        ["sub-11111", "2", "40", "f", "L"],
    ),
    f"{F}/ICBM/task-rest_bold.json": b'{"TaskName": "Resting State"}',
    f"{F}/ICBM/README.txt": b"Three rest scans available for each subject",
    f"{F}/ICBM/sourcedata/sub-00448/anat/sub-00448_T1w.nii.gz": None,
    f"{F}/ICBM/sourcedata/sub-00448/func_1/sub-00448_task-rest_bold.nii.gz": None,  # noqa: E501
    f"{F}/ICBM/sourcedata/sub-00448/func_2/sub-00448_task-rest_bold.nii.gz": None,  # noqa: E501
    f"{F}/ICBM/sourcedata/sub-11111/anat/sub-11111_T1wnii.gz": None,
    f"{F}/ICBM/sourcedata/sub-11111/func_1/sub-11111_tast-rest_bold.nii.gz": None,  # noqa: E501
    f"{F}/ICBM/derivatives/sub-00448_T1w_brain.nii.gz": None,
    f"{F}/Atlanta/participants.tsv": tsv(
        ["participant_id", "number", "age", "sex", "handedness"],
        ["sub-00448", "1", "30", "f", "9999"],
    ),
    f"{F}/Atlanta/sourcedata/sub-00448/anat/no_T1w": b"",
    f"{F}/Atlanta/sourcedata/sub-00448/func/sub-00448_task-rest_bold.nii.gz": None,  # noqa: E501
    # its TR differs from the site's (templates/fcon1000/_repetition_times)
    f"{F}/Atlanta/sourcedata/sub-06870/func/sub-06870_task-rest_bold.nii.gz": None,  # noqa: E501
    # --- ACPI: multi-site BIDS with site-level sidecars ---------------
    f"{A}/RawDataBIDS/du_1/T1w.json": (
        b'{"MagneticFieldStrength": "3T", "EchoTime": "Min Full"}'
    ),
    f"{A}/RawDataBIDS/du_1/task-rest_bold.json": (
        b'{"RepetitionTime": 2, "AcquisitionDuration": "6:00",'
        b' "SliceTiming": [0.0, 1000.0, 500.0]}'
    ),
    f"{A}/RawDataBIDS/du_1/sub-0028631/ses-1/anat/"
    f"sub-0028631_ses-1_run-1_T1w.nii.gz": None,
    f"{A}/RawDataBIDS/du_1/sub-0028631/ses-1/func/"
    f"sub-0028631_ses-1_task-rest_run-1_bold.nii.gz": None,
    f"{A}/RawDataBIDS/du_1/sub-0028631/sub-0028631_sessions.tsv": tsv(
        ["participant_id", "session", "scannum", "scandesc", "age"],
        ["0028631", "1", "1", "Pre", "22"],
        ["0028631", "1", "2", "Post", "22"],
    ),
    f"{A}/RawDataBIDS/nyu_1/participants.tsv": tsv(
        ["participant_id", "age_at_scan_1", "sex", "handedness"],
        ["0028160", "37.77", "Male", "Right"],
    ),
    f"{A}/RawDataBIDS/nyu_1/task-rest_bold.json": (
        b'{"RepetitionTime": 2, "PartialFourier": "8-Jul"}'
    ),
    f"{A}/RawDataBIDS/nyu_1/sub-0028160/ses-1/func/"
    f"sub-0028160_ses-1_task-rest_run-1_bold.nii.gz": None,
    f"{A}/PhenotypicData/du_1_phenotypic_data.csv": (
        b"SUB_ID,SESSION,SCANNUM,AGE_AT_SCAN_1,SEX,HANDEDNESS,WEIGHT\n"
        b'"0028631","1","1","22","2","2","61.2"\n'
        b'"0028631","1","2","22","2","2","61.2"\n'
    ),
    f"{A}/PhenotypicData/du_1_phenotypic_key.csv": b"COLUMN LABEL\n",
    # --- SLIM: tables outside the BIDS folder --------------------------
    f"{S}/swu_slim_phenodata_time1.tsv": tsv(
        ["Match_ID", "Sex", "age_at_Scan1", "Scan_Time", "Session"],
        ["25629", "female", "18", "'19-Nov-2011'", "1"],
    ),
    f"{S}/swu_slim_phenodata_time2.tsv": tsv(
        ["Match_ID", "Sex", "Scan_Time", "Session"],
        ["25629", "female", "'04-May-2013'", "2"],
    ),
    f"{S}/RawData/sub-25629/ses-1/anat/sub-25629_ses-1_T1w.nii.gz": None,
    f"{S}/RawData/sub-25629/ses-2/anat/sub-25629_ses-2_T1w.nii.gz": None,
    f"{S}/RawData/sub-25629/ses-1/func/sub-25629_ses-1_task-rest_bold.nii.gz": None,  # noqa: E501
    f"{S}/RawData/sub-30699/ses-1/anat/sub-30699_ses-1_T1w.nii.gz": None,
}
OBJECTS = {k: blob(k) if v is None else v for k, v in OBJECTS.items()}
REQUESTS = Counter()  # listing requests, by prefix


def _list(request):
    prefix = request.query.get("prefix", "")
    delimiter = request.query.get("delimiter")
    REQUESTS[prefix] += 1
    contents, prefixes = [], set()
    for key, value in sorted(OBJECTS.items()):
        if not key.startswith(prefix):
            continue
        rest = key[len(prefix) :]
        if delimiter and delimiter in rest:
            prefixes.add(prefix + rest.split(delimiter)[0] + delimiter)
            continue
        contents.append(
            f"<Contents><Key>{escape(key)}</Key>"
            f"<LastModified>2020-01-01T00:00:00.000Z</LastModified>"
            f"<ETag>&quot;{hashlib.md5(value).hexdigest()}&quot;</ETag>"
            f"<Size>{len(value)}</Size></Contents>"
        )
    common = "".join(
        f"<CommonPrefixes><Prefix>{escape(p)}</Prefix></CommonPrefixes>"
        for p in sorted(prefixes)
    )
    xml = (
        '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        f"<IsTruncated>false</IsTruncated>{''.join(contents)}{common}"
        "</ListBucketResult>"
    )
    return web.Response(text=xml, content_type="application/xml")


@pytest.fixture(scope="module")
def bucket_url():
    async def list_objects(request):
        return _list(request)

    async def get_object(request):
        key = request.match_info["key"]
        if key not in OBJECTS:
            raise web.HTTPNotFound()
        return web.Response(body=OBJECTS[key])

    application = web.Application()
    application.router.add_get("/fcp-indi", list_objects)
    application.router.add_get("/fcp-indi/{key:.+}", get_object)
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    loop = asyncio.new_event_loop()
    runner = web.AppRunner(application)
    started = threading.Event()

    def run():
        asyncio.set_event_loop(loop)
        loop.run_until_complete(runner.setup())
        loop.run_until_complete(web.SockSite(runner, sock).start())
        started.set()
        loop.run_forever()

    threading.Thread(target=run, daemon=True).start()
    started.wait(10)
    yield f"http://127.0.0.1:{port}"
    loop.call_soon_threadsafe(loop.stop)


@pytest.fixture(autouse=True)
def fake_bucket(bucket_url, monkeypatch):
    monkeypatch.setattr(
        fcp, "get_bucket", lambda: S3Bucket("fcp-indi", endpoint=bucket_url)
    )
    REQUESTS.clear()


def bx(*args):
    try:
        app([str(a) for a in args])
    except SystemExit as e:
        assert not e.code, e.code


def files(root: Path) -> set[str]:
    return {
        p.relative_to(root).as_posix()
        for p in root.rglob("*")
        if p.is_file() and ".brainspresso" not in p.parts
    }


def table(path: Path) -> list[list[str]]:
    return [line.split("\t") for line in path.read_text().splitlines()]


def raw(root: Path, site: str | None = None) -> Path:
    """Raw BIDS dataset of a harvested project (or of one of its sites)"""
    layout = Layout.detect(root)
    if site is not None:
        assert isinstance(layout, SitesLayout)
        layout = layout.children[site]
    return layout.raw


# ----------------------------------------------------------------------
#   FCON1000
# ----------------------------------------------------------------------


@pytest.mark.requires_data_nc
@pytest.mark.parametrize("layout", ["study", "flat"])
def test_fcon1000_harvest(tmp_path, layout):
    bx(
        "fcon1000",
        "harvest",
        tmp_path,
        "--site",
        "ICBM",
        "Atlanta",
        "--folders",
        "derivatives",
        "--layout",
        layout,
    )
    root = tmp_path / "FCON1000"
    assert Layout.detect(root).kind == layout
    bids = raw(root)
    assert bids == {"study": root / "rawbids", "flat": root}[layout]
    data = {p for p in files(bids) if p.startswith("sub-")}
    assert data == {
        # labels prefixed with site codes (sub-00448 exists at both)
        "sub-ICBM00448/anat/sub-ICBM00448_T1w.nii.gz",
        # func_<n> folders -> runs
        "sub-ICBM00448/func/sub-ICBM00448_task-rest_run-1_bold.nii.gz",
        "sub-ICBM00448/func/sub-ICBM00448_task-rest_run-2_bold.nii.gz",
        "sub-ICBM00448/sub-ICBM00448_task-rest_bold.json",
        # typos absorbed (`T1wnii.gz`, `tast-rest`)
        "sub-ICBM11111/anat/sub-ICBM11111_T1w.nii.gz",
        "sub-ICBM11111/func/sub-ICBM11111_task-rest_run-1_bold.nii.gz",
        "sub-ICBM11111/sub-ICBM11111_task-rest_bold.json",
        # `no_T1w` marker skipped
        "sub-Atlanta00448/func/sub-Atlanta00448_task-rest_bold.nii.gz",
        "sub-Atlanta00448/sub-Atlanta00448_task-rest_bold.json",
        "sub-Atlanta06870/func/sub-Atlanta06870_task-rest_bold.nii.gz",
        "sub-Atlanta06870/sub-Atlanta06870_task-rest_bold.json",
    }
    src = bids / "sub-ICBM11111/anat/sub-ICBM11111_T1w.nii.gz"
    assert (
        src.read_bytes()
        == OBJECTS[f"{F}/ICBM/sourcedata/sub-11111/anat/sub-11111_T1wnii.gz"]
    )
    # Repetition times from the committed site table and exceptions
    sidecar = json.loads(
        (bids / "sub-ICBM00448/sub-ICBM00448_task-rest_bold.json").read_text()
    )
    assert sidecar == {"TaskName": "rest", "RepetitionTime": 2.0}
    sidecar = json.loads(
        (
            bids / "sub-Atlanta00448/sub-Atlanta00448_task-rest_bold.json"
        ).read_text()
    )
    assert sidecar["RepetitionTime"] == 2.02
    sidecar = json.loads(
        (
            bids / "sub-Atlanta06870/sub-Atlanta06870_task-rest_bold.json"
        ).read_text()
    )
    assert sidecar["RepetitionTime"] == 2.0
    # derivatives, next to the raw dataset in both layouts
    assert (
        "derivatives/fcon1000/sub-ICBM00448/anat/"
        "sub-ICBM00448_desc-brain_T1w.nii.gz" in files(root)
    )
    assert "derivatives/fcon1000/desc-brain_T1w.json" in files(root)
    desc = json.loads(
        (root / "derivatives/fcon1000/dataset_description.json").read_text()
    )
    url = {"study": "../../rawbids/", "flat": "../../"}[layout]
    assert desc["SourceDatasets"][0] == {"URL": url}
    assert desc["License"] == "CC BY-NC"
    assert desc["SourceDatasets"][1]["URL"].startswith("s3://fcp-indi/")
    # site notes
    assert "sourcedata/ICBM/README.txt" not in files(root)  # optional
    # participants (committed table), trimmed to what was downloaded
    rows = table(bids / "participants.tsv")
    assert rows[0][:6] == [
        "participant_id",
        "site",
        "site_participant_id",
        "age",
        "sex",
        "handedness",
    ]
    assert sorted(r[0] for r in rows[1:]) == [
        "sub-Atlanta00448",
        "sub-Atlanta06870",
        "sub-ICBM00448",
        "sub-ICBM11111",
    ]
    for name in ("README", "dataset_description.json", "participants.json"):
        assert name in files(bids)
    assert (
        json.loads((bids / "dataset_description.json").read_text())[
            "DatasetType"
        ]
        == "raw"
    )
    assert (
        json.loads((bids / "dataset_description.json").read_text())["License"]
        == "CC BY-NC"
    )
    if layout == "study":
        assert (
            json.loads((root / "dataset_description.json").read_text())[
                "DatasetType"
            ]
            == "study"
        )
    # trimmed tables: the generated (complete) base in the state folder
    assert Layout.detect(root).generated(bids / "participants.tsv").exists()


@pytest.mark.requires_data_nc
@pytest.mark.parametrize(
    "site_layout,spelling",
    [
        ("study", "sites:study"),
        ("flat", "sites:flat"),
        ("flat", "alias"),
    ],
)
def test_fcon1000_layout_sites(tmp_path, caplog, site_layout, spelling):
    if spelling == "alias":  # deprecated (until the end of step 5)
        layout = ["--layout", "sites", "--site-layout", site_layout]
        bx(
            "fcon1000",
            "harvest",
            tmp_path,
            *layout,
            "--site",
            "ICBM",
            "Atlanta",
            "--folders",
            "derivatives",
        )
        assert (
            "--site-layout is deprecated: use --layout sites:flat"
            in caplog.text
        )
    else:
        bx(
            "fcon1000",
            "harvest",
            tmp_path,
            "--layout",
            spelling,
            "--site",
            "ICBM",
            "Atlanta",
            "--folders",
            "derivatives",
        )
    root = tmp_path / "FCON1000"
    layout = Layout.detect(root)
    assert layout.to_manifest() == {
        "layout": "sites",
        "children": {"Atlanta": site_layout, "ICBM": site_layout},
    }
    icbm = raw(root, "ICBM")
    # one BIDS dataset per site, with the labels of the bucket
    assert {p for p in files(icbm) if p.startswith("sub-")} == {
        "sub-00448/anat/sub-00448_T1w.nii.gz",
        "sub-00448/func/sub-00448_task-rest_run-1_bold.nii.gz",
        "sub-00448/func/sub-00448_task-rest_run-2_bold.nii.gz",
        "sub-11111/anat/sub-11111_T1w.nii.gz",
        "sub-11111/func/sub-11111_task-rest_run-1_bold.nii.gz",
    }
    assert (
        "derivatives/fcon1000/sub-00448/anat/"
        "sub-00448_desc-brain_T1w.nii.gz" in files(root / "ICBM")
    )
    # site-level sidecar, and a subject sidecar where the TR differs
    atlanta = raw(root, "Atlanta")
    assert json.loads((atlanta / "task-rest_bold.json").read_text()) == {
        "TaskName": "rest",
        "RepetitionTime": 2.02,
    }
    assert (
        json.loads(
            (atlanta / "sub-06870/sub-06870_task-rest_bold.json").read_text()
        )["RepetitionTime"]
        == 2.0
    )
    assert not (atlanta / "sub-00448/sub-00448_task-rest_bold.json").exists()
    # site tables: labels of the site, no site columns
    rows = table(atlanta / "participants.tsv")
    assert rows[0] == ["participant_id", "age", "sex", "handedness"]
    assert {r[0] for r in rows[1:]} == {"sub-00448", "sub-06870"}
    columns = json.loads((atlanta / "participants.json").read_text())
    assert set(columns) == {"age", "sex", "handedness"}
    desc = json.loads((atlanta / "dataset_description.json").read_text())
    assert desc["Name"].endswith(": Atlanta")
    assert desc["License"] == "CC BY-NC"
    parent = {"study": "../../README", "flat": "../README"}[site_layout]
    assert parent in (atlanta / "README").read_text()
    assert (atlanta / parent).exists()
    # one state folder per site, and one for the parent
    for site in ("ICBM", "Atlanta"):
        assert (root / site / ".brainspresso/manifest.json").exists()
    assert (root / ".brainspresso/manifest.json").exists()
    # parent folder: README and merged table of what was downloaded
    assert {"README", "participants.tsv", "participants.json"} <= {
        p.name for p in root.iterdir() if p.is_file()
    }
    assert not (root / "dataset_description.json").exists()
    rows = table(root / "participants.tsv")
    assert sorted(r[0] for r in rows[1:]) == [
        "sub-Atlanta00448",
        "sub-Atlanta06870",
        "sub-ICBM00448",
        "sub-ICBM11111",
    ]


def test_fcon1000_layout_sites_labels(tmp_path):
    # labels of the site datasets and merged labels are both accepted
    bx(
        "fcon1000",
        "harvest",
        tmp_path,
        "--layout",
        "sites",
        "--site",
        "ICBM",
        "Atlanta",
        "--sub",
        "00448",
        "ICBM11111",
    )
    root = tmp_path / "FCON1000"
    assert sorted(
        p.name
        for site in ("ICBM", "Atlanta")
        for p in raw(root, site).glob("sub-*")
    ) == ["sub-00448", "sub-00448", "sub-11111"]
    assert not (raw(root, "Atlanta") / "sub-06870").exists()


def test_merged_table_of_a_sites_parent_follows_every_harvest(tmp_path):
    # (like a trimmed table: rewritten under the default `skip`)
    bx(
        "fcon1000",
        "harvest",
        tmp_path,
        "--layout",
        "sites",
        "--site",
        "ICBM",
        "Atlanta",
        "--sub",
        "00448",
    )
    root = tmp_path / "FCON1000"
    rows = table(root / "participants.tsv")
    assert sorted(r[0] for r in rows[1:]) == [
        "sub-Atlanta00448",
        "sub-ICBM00448",
    ]
    bx(
        "fcon1000",
        "harvest",
        tmp_path,
        "--layout",
        "sites",
        "--site",
        "ICBM",
        "Atlanta",
        "--sub",
        "00448",
        "ICBM11111",
    )
    rows = table(root / "participants.tsv")
    assert sorted(r[0] for r in rows[1:]) == [
        "sub-Atlanta00448",
        "sub-ICBM00448",
        "sub-ICBM11111",
    ]


def test_fcon1000_layout_sites_skipped(tmp_path):
    # a site without selected files is not recorded as a site
    bx(
        "fcon1000",
        "harvest",
        tmp_path,
        "--layout",
        "sites",
        "--site",
        "ICBM",
        "Atlanta",
        "--sub",
        "11111",
    )
    root = tmp_path / "FCON1000"
    assert set(Layout.detect(root).children) == {"ICBM"}
    assert not (root / "Atlanta").exists()
    bx("fcon1000", "compost", tmp_path, "--exclude-sub", "11111", "--yes")
    assert not (raw(root, "ICBM") / "sub-11111").exists()


def test_fcon1000_layout_conflict(tmp_path, capsys):
    bx("fcon1000", "harvest", tmp_path, "--site", "ICBM", "--sub", "ICBM00448")
    with pytest.raises(SystemExit):
        app(
            [
                "fcon1000",
                "harvest",
                str(tmp_path),
                "--site",
                "ICBM",
                "--layout",
                "flat",
            ]
        )
    assert "conflicts with --layout flat" in capsys.readouterr().err


def test_fcon1000_compost(tmp_path):
    # merged layout: one dataset
    bx("fcon1000", "harvest", tmp_path, "--site", "ICBM")
    root = tmp_path / "FCON1000"
    bx("fcon1000", "compost", tmp_path, "--exclude-sub", "ICBM11111", "--yes")
    bids = raw(root)
    assert not (bids / "sub-ICBM11111").exists()
    assert (bids / "sub-ICBM00448").is_dir()
    assert [r[0] for r in table(bids / "participants.tsv")[1:]] == [
        "sub-ICBM00448"
    ]


def test_fcon1000_site_layout_alone(tmp_path, capsys):
    with pytest.raises(SystemExit):
        app(["fcon1000", "harvest", str(tmp_path), "--site-layout", "flat"])
    assert "--layout sites:flat" in capsys.readouterr().err


def test_fcon1000_zero_padded_labels(tmp_path):
    # labels are verbatim (no width): `00448` is not `448`
    bx(
        "fcon1000",
        "harvest",
        tmp_path,
        "--layout",
        "sites:study",
        "--site",
        "ICBM",
        "--sub",
        "00448",
    )
    icbm = raw(tmp_path / "FCON1000", "ICBM")
    assert {p.name for p in icbm.glob("sub-*")} == {"sub-00448"}
    bx("fcon1000", "compost", tmp_path, "--exclude-sub", "00448", "--yes")
    assert not (icbm / "sub-00448").exists()


def test_fcon1000_compost_sites_flag(tmp_path, capsys):
    bx("fcon1000", "harvest", tmp_path, "--site", "ICBM")
    # --site only applies to a dataset with one dataset per site
    with pytest.raises(SystemExit):
        app(
            [
                "fcon1000",
                "compost",
                str(tmp_path),
                "--site",
                "ICBM",
                "--exclude-sub",
                "ICBM11111",
                "--yes",
            ]
        )
    assert "--site/--exclude-site only apply" in capsys.readouterr().err


def test_fcon1000_unmatched_subjects(tmp_path, capsys, caplog):
    bx(
        "fcon1000",
        "harvest",
        tmp_path,
        "--site",
        "ICBM",
        "--sub",
        "ICBM00448",
        "ICBM99999",
        "--dry-run",
    )
    assert "ICBM99999" in caplog.text
    with pytest.raises(SystemExit):
        app(
            [
                "fcon1000",
                "harvest",
                str(tmp_path),
                "--site",
                "ICBM",
                "--sub",
                "ICBM99999",
                "--dry-run",
            ]
        )
    assert "No selected subject" in capsys.readouterr().err


def test_fcon1000_compost_layout_sites(tmp_path):
    # sites layout: every site dataset (labels of the site)
    bx(
        "fcon1000",
        "harvest",
        tmp_path,
        "--layout",
        "sites",
        "--site",
        "ICBM",
        "Atlanta",
    )
    root = tmp_path / "FCON1000"
    bx("fcon1000", "compost", tmp_path, "--exclude-sub", "00448", "--yes")
    assert not (raw(root, "ICBM") / "sub-00448").exists()
    assert not (raw(root, "Atlanta") / "sub-00448").exists()
    assert (raw(root, "ICBM") / "sub-11111").is_dir()
    assert (raw(root, "Atlanta") / "sub-06870").is_dir()


def test_fcon1000_prunes_listing(tmp_path):
    bx("fcon1000", "harvest", tmp_path, "--site", "ICBM", "--sub", "ICBM00448")
    root = tmp_path / "FCON1000"
    assert not any("ICBM11111" in p for p in files(root))
    # the unselected subject is never listed, nor other sites
    assert not any("sub-11111" in p for p in REQUESTS)
    assert not any("/Atlanta/" in p for p in REQUESTS)
    # the derivatives of other sites are not listed
    assert not any("/Atlanta/" in p for p in REQUESTS)


def test_fcon1000_brains_by_default(tmp_path):
    """The skull-stripped T1w (the only anatomy of some subjects) come
    without `--folders derivatives`, with the filters of the raw files"""
    bx("fcon1000", "harvest", tmp_path, "--site", "ICBM")
    root = tmp_path / "FCON1000"
    assert (
        "derivatives/fcon1000/sub-ICBM00448/anat/"
        "sub-ICBM00448_desc-brain_T1w.nii.gz" in files(root)
    )
    assert "derivatives/fcon1000/dataset_description.json" in files(root)


def test_fcon1000_brains_follow_the_filters(tmp_path):
    bx("fcon1000", "harvest", tmp_path, "--site", "ICBM", "--datatype", "func")
    root = tmp_path / "FCON1000"
    assert not any(p.startswith("derivatives/") for p in files(root))
    assert any(p.endswith("_bold.nii.gz") for p in files(root))


@pytest.mark.requires_data_nc
def test_fcon1000_where(tmp_path):
    bx(
        "fcon1000",
        "harvest",
        tmp_path,
        "--site",
        "ICBM",
        "--where",
        "site==ICBM",
        "age>=30",
        "--dry-run",
    )
    # nothing written on a dry run
    assert not (tmp_path / "FCON1000").exists()


def test_fcon1000_unknown_site(tmp_path, capsys):
    with pytest.raises(SystemExit):
        app(["fcon1000", "harvest", str(tmp_path), "--site", "Nowhere"])
    assert "Unknown sites" in capsys.readouterr().err


# ----------------------------------------------------------------------
#   ACPI (multi-site BIDS)
# ----------------------------------------------------------------------


def test_acpi_harvest(tmp_path):
    bx("acpi", "harvest", tmp_path)
    root = raw(tmp_path / "ACPI")
    out = files(root)
    # site-level sidecars are moved to the subjects of the site
    assert "sub-0028631/sub-0028631_T1w.json" in out
    assert "sub-0028631/sub-0028631_task-rest_bold.json" in out
    assert "sub-0028160/sub-0028160_task-rest_bold.json" in out
    assert not any(p.endswith("_T1w.json") and "0028160" in p for p in out)
    # repaired sidecars
    t1w = json.loads((root / "sub-0028631/sub-0028631_T1w.json").read_text())
    assert t1w == {"MagneticFieldStrength": 3, "EchoTimeText": "Min Full"}
    bold = json.loads(
        (root / "sub-0028631/sub-0028631_task-rest_bold.json").read_text()
    )
    assert bold["AcquisitionDuration"] == 360
    assert bold["SliceTiming"] == [0.0, 1.0, 0.5]
    bold = json.loads(
        (root / "sub-0028160/sub-0028160_task-rest_bold.json").read_text()
    )
    assert bold["PartialFourier"] == 0.875
    # sessions: session_id first, one row per session (the columns
    # that differ between the scans of a session are dropped)
    assert table(root / "sub-0028631/sub-0028631_sessions.tsv") == [
        ["session_id", "participant_id", "age"],
        ["ses-1", "0028631", "22"],
    ]
    # participants: merged, harmonised, du_1 decoded from its key
    rows = table(root / "participants.tsv")
    assert rows[0][:5] == [
        "participant_id",
        "site",
        "age",
        "sex",
        "handedness",
    ]
    by_id = {r[0]: r for r in rows[1:]}
    assert by_id["sub-0028631"][1:5] == ["du_1", "22", "M", "R"]
    assert by_id["sub-0028160"][1:5] == ["nyu_1", "37.77", "M", "R"]


def test_acpi_layout_sites(tmp_path):
    bx("acpi", "harvest", tmp_path, "--layout", "sites")
    root = tmp_path / "ACPI"
    du_1 = raw(root, "du_1")
    # site-level sidecars stay at the site level
    assert (du_1 / "T1w.json").exists()
    assert not (du_1 / "sub-0028631" / "sub-0028631_T1w.json").exists()
    assert table(du_1 / "participants.tsv")[1][:4] == [
        "sub-0028631",
        "22",
        "M",
        "R",
    ]
    assert (raw(root, "nyu_1") / "sub-0028160").is_dir()
    rows = table(root / "participants.tsv")
    assert rows[0][:2] == ["participant_id", "site"]


# ----------------------------------------------------------------------
#   SLIM (tables outside the BIDS folder)
# ----------------------------------------------------------------------


def test_slim_harvest(tmp_path):
    bx("slim", "harvest", tmp_path)
    root = raw(tmp_path / "SLIM")
    assert table(root / "participants.tsv") == [
        ["participant_id", "sex", "age"],
        ["sub-25629", "F", "18"],
        # in the bucket but not in the tables
        ["sub-30699", "n/a", "n/a"],
    ]
    assert table(root / "sub-25629/sub-25629_sessions.tsv") == [
        ["session_id", "scan_date", "age"],
        ["ses-1", "2011-11-19", "18"],
        ["ses-2", "2013-05-04", "n/a"],
    ]
    # generated from the scanner printout (printouts/SLIM/sidecars.toml)
    sidecar = json.loads((root / "task-rest_bold.json").read_text())
    assert sidecar["TaskName"] == "rest"
    assert sidecar["RepetitionTime"] == 2.0
    assert sidecar["ProtocolName"] == "rest"


def test_fill_in_template_never_replaces_the_bucket(
    tmp_path, monkeypatch, caplog
):
    """A fill-in template (`_fill.json`) is merged key by key into a
    hosted file at the same path (its keys win); templates without the
    flag still override."""
    hosted = b'{"TaskName": "rest", "RepetitionTime": 2.5}\n'
    monkeypatch.setitem(OBJECTS, f"{S}/RawData/task-rest_bold.json", hosted)
    fill = [t.id for t in SLIM().fill_templates()]
    assert "task-rest_bold.json" in fill
    assert "sessions.json" not in fill
    bx("slim", "harvest", tmp_path)
    root = raw(tmp_path / "SLIM")
    bold = json.loads((root / "task-rest_bold.json").read_text())
    assert bold["RepetitionTime"] == 2.5  # the bucket's
    assert bold["Manufacturer"] == "Siemens"  # filled in
    assert list(bold)[:2] == ["TaskName", "RepetitionTime"]
    assert manifest_file(tmp_path / "SLIM", root / "task-rest_bold.json")[
        "fill"
    ] == ["task-rest_bold.json"]
    # other fill-in templates (nothing hosted) and plain templates are used
    t1w = json.loads((root / "T1w.json").read_text())
    assert t1w["ProtocolName"] == "t1_mpr_sag_p2_iso"
    assert (root / "sessions.json").exists()
    assert not (root / "_fill.json").exists()


def test_generated_templates_refreshed_unless_edited(tmp_path, caplog):
    """A re-harvest leaves a template it generated alone (pure skip);
    `roast --if-exists update` refreshes it (known earlier version, or
    hash in the manifest) and keeps an edited one, `harvest --if-exists
    different` replaces it, edits included."""
    bx("slim", "harvest", tmp_path)
    path = raw(tmp_path / "SLIM") / "task-rest_bold.json"
    current = path.read_bytes()
    # the hand-written template of earlier versions
    older = b'{\n  "TaskName": "rest",\n  "RepetitionTime": 2.0\n}\n'
    path.write_bytes(older)
    caplog.clear()
    bx("slim", "harvest", tmp_path)
    assert path.read_bytes() == older
    assert not [
        r
        for r in caplog.records
        if r.levelname == "WARNING" and path.name in r.getMessage()
    ]
    bx("slim", "roast", tmp_path, "--if-exists", "update")
    assert path.read_bytes() == current
    # edited by the user: kept, with a warning, at every later update
    # (the manifest never takes the edit for a generated file)
    edited = b'{"TaskName": "rest"}\n'
    path.write_bytes(edited)
    for _ in range(2):
        caplog.clear()
        bx("slim", "harvest", tmp_path)
        assert path.read_bytes() == edited
        assert "was edited" not in caplog.text
        bx("slim", "roast", tmp_path, "--if-exists", "update")
        assert path.read_bytes() == edited
        assert "was edited since brainspresso wrote it: kept" in caplog.text
        assert (
            manifest_file(tmp_path / "SLIM", path)["sha256"]
            == hashlib.sha256(current).hexdigest()
        )
    bx("slim", "harvest", tmp_path, "--if-exists", "different")
    assert path.read_bytes() == current


def manifest_file(root: Path, path: Path) -> dict:
    """Manifest record of a local file."""
    layout = Layout.detect(root)
    manifest = json.loads((Path(layout.state) / "manifest.json").read_text())
    return manifest["files"][path.relative_to(layout.root).as_posix()]


@pytest.mark.parametrize("edited", [False, True])
def test_generated_file_now_in_the_bucket(
    tmp_path, monkeypatch, caplog, edited
):
    """A file generated by an earlier harvest (a fill-in template) whose
    path is now hosted: replaced by the bucket's (filled in) if unedited;
    else kept, with a warning, its hash not taken for brainspresso's."""
    bx("slim", "harvest", tmp_path)
    path = raw(tmp_path / "SLIM") / "task-rest_bold.json"
    if edited:
        path.write_bytes(b'{"TaskName": "mine"}\n')
    before = path.read_bytes()
    hosted = b'{"TaskName": "rest", "RepetitionTime": 2.5}\n'
    monkeypatch.setitem(OBJECTS, f"{S}/RawData/task-rest_bold.json", hosted)
    caplog.clear()
    bx("slim", "harvest", tmp_path)
    record = manifest_file(tmp_path / "SLIM", path)
    assert record["origin"] == "roasted"
    # (skip: the visible file is left alone, its pristine copy fetched)
    assert path.read_bytes() == before and "was edited" not in caplog.text
    bx("slim", "roast", tmp_path, "--if-exists", "update")
    record = manifest_file(tmp_path / "SLIM", path)
    if edited:
        assert path.read_bytes() == before
        assert "was edited since brainspresso wrote it: kept" in caplog.text
        assert record["sha256"] != sha256(before)
    else:
        bold = json.loads(path.read_text())
        assert bold["RepetitionTime"] == 2.5 and "Manufacturer" in bold
        assert record["sha256"] == sha256(path.read_bytes())


def test_write_inline_refresh(tmp_path, caplog, monkeypatch):
    dst = tmp_path / "x.json"
    entry = InlineEntry("x.json", b"new", previous=(sha256(b"old"),))
    # skip: an existing file is left alone, not even read
    dst.write_bytes(b"old")
    real = Path.read_bytes

    def read_bytes(self):
        assert self != dst, "skip reads the file"
        return real(self)

    with monkeypatch.context() as m:
        m.setattr(Path, "read_bytes", read_bytes)
        assert not write_inline(entry, dst, "skip")
    assert dst.read_bytes() == b"old" and "WARNING" not in caplog.text
    # (absent: written)
    absent = tmp_path / "y.json"
    assert write_inline(entry, absent, "skip")
    assert absent.read_bytes() == b"new"
    # other modes: written if the content differs
    for mode in ("different", "overwrite", "refresh"):
        dst.write_bytes(b"edited")
        assert write_inline(entry, dst, mode)
        assert dst.read_bytes() == b"new"
        assert not write_inline(entry, dst, mode)
    dst.write_bytes(b"edited")
    with pytest.raises(FileExistsError):
        write_inline(entry, dst, "error")
    assert not write_inline(InlineEntry("x.json", b"edited"), dst, "error")


def test_replace_generated_under_skip(tmp_path, caplog):
    dst = tmp_path / "x.json"
    dst.write_bytes(b"generated")
    # skip: left alone (not downloaded), silently
    assert not replace_generated(dst, sha256(b"generated"), "skip")
    assert dst.exists() and "WARNING" not in caplog.text
    # other modes: removed if unedited, so that the remote one is fetched
    assert replace_generated(dst, sha256(b"generated"), "different")
    assert not dst.exists()
    dst.write_bytes(b"edited")
    assert not replace_generated(dst, sha256(b"generated"), "different")
    assert dst.exists() and "edited" in caplog.text
    assert replace_generated(dst, sha256(b"generated"), "overwrite")


def test_slim_sessions_trimmed(tmp_path):
    bx("slim", "harvest", tmp_path, "--ses", "1")
    root = raw(tmp_path / "SLIM")
    assert [
        r[0] for r in table(root / "sub-25629/sub-25629_sessions.tsv")
    ] == ["session_id", "ses-1"]


# ----------------------------------------------------------------------
#   Building blocks
# ----------------------------------------------------------------------


def test_reorder_entities():
    assert (
        reorder_entities("sub-1/fmap/sub-1_dir-PA_acq-dwi_epi.nii.gz")
        == "sub-1/fmap/sub-1_acq-dwi_dir-PA_epi.nii.gz"
    )
    assert (
        reorder_entities("sub-1/func/sub-1_run-1_task-rest_bold.json")
        == "sub-1/func/sub-1_task-rest_run-1_bold.json"
    )
    for path in (
        "participants.tsv",
        "task-rest_bold.json",
        "sub-1/anat/sub-1_foo-1_T1w.nii.gz",  # unknown entity
        "sourcedata/README.txt",
    ):
        assert reorder_entities(path) == path


def test_relabel():
    site = Site("AnnArbor_a", "FCON1000/AnnArbor_a", "AnnArborA")
    assert (
        relabel("sub-04111/anat/sub-04111_T1w.nii.gz", site)
        == "sub-AnnArborA04111/anat/sub-AnnArborA04111_T1w.nii.gz"
    )
    assert relabel("sub-1/x.nii", Site("", "X")) == "sub-1/x.nii"


def test_complete_participants():
    text = "participant_id\tage\nsub-1\t20\n"
    assert (
        complete_participants(text, {"sub-1", "sub-2"})
        == "participant_id\tage\nsub-1\t20\nsub-2\tn/a\n"
    )
    assert complete_participants(text, {"sub-1"}) == text
    text = "participant_id\tsite\nsub-1\tA\n"
    assert (
        complete_participants(text, {"sub-2"}, {"sub-2": "B"})
        == "participant_id\tsite\nsub-1\tA\nsub-2\tB\n"
    )


def test_selection_filters_derivatives():
    sel = Selection(sub=["01"], ses=["a"], folders=["derivatives"])
    paths = [
        "derivatives/x/dataset_description.json",
        "derivatives/x/sub-01/ses-a/anat/sub-01_ses-a_desc-brain_T1w.nii.gz",
        "derivatives/x/sub-01/ses-b/anat/sub-01_ses-b_desc-brain_T1w.nii.gz",
        "derivatives/x/sub-02/anat/sub-02_desc-brain_T1w.nii.gz",
        "derivatives/sub-02_T1w_brain.nii.gz",
    ]
    assert sel.select(paths) == sorted(paths[:2])


@pytest.mark.parametrize(
    "key,value,expected",
    [
        ("MagneticFieldStrength", "3T", 3),
        ("MagneticFieldStrength", "1.5 T", 1.5),
        ("PartialFourier", "6/8", 0.75),
        ("PartialFourier", "8-Jul", 0.875),
        ("AcquisitionDuration", "6:00", 360),
        ("EchoTime", "0.03", 0.03),
        ("EchoTime", "Min Full", None),
    ],
)
def test_to_number(key, value, expected):
    assert to_number(value, key) == expected


def test_repair_json(tmp_path):
    bad = tmp_path / "acq-MEMPRAGE_T1w.json"
    bad.write_text(
        '{\n "EchoTime" : 0.00164,\n "FlipAngle" :, 7.0,\n'
        ' "RepetitionTime" : 2.73,\n}\n'
    )
    desc = tmp_path / "dataset_description.json"
    desc.write_text(
        '{"Name": "X",\xa0"BIDSVersion": "1.0.1",'
        ' "Authors": ["A\tB"], "Funding": "grant",'
        ' "Acknowledgements": ["C", "D"]}',
        encoding="utf-8",
    )  # (BIDS JSON is UTF-8)
    mp2rage = tmp_path / "sub-1_inv-1_MP2RAGE.json"
    mp2rage.write_text('{"RepetitionTime": 5}')
    magnitude = tmp_path / "sub-1_magnitude1.json"
    magnitude.write_text('{"EchoTime": 0.00492}')
    phasediff = tmp_path / "sub-1_phasediff.json"
    phasediff.write_text('{"EchoTime": 0.00738}')
    mton = tmp_path / "sub-1_mt-on_MTR.json"
    mton.write_text('{"FlipAngle": 15}')
    good = tmp_path / "T2w.json"
    good.write_text('{"EchoTime": 0.1}')
    changed = repair([bad, desc, mp2rage, phasediff, magnitude, mton, good])
    assert json.loads(mton.read_text()) == {"FlipAngle": 15, "MTState": True}
    assert good not in changed and magnitude not in changed
    assert json.loads(bad.read_text()) == {
        "EchoTime": 0.00164,
        "FlipAngle": 7.0,
        "RepetitionTime": 2.73,
    }
    assert json.loads(desc.read_text()) == {
        "Name": "X",
        "BIDSVersion": "1.0.1",
        "Authors": ["A B"],
        "Funding": ["grant"],
        "Acknowledgements": "C; D",
    }
    assert json.loads(mp2rage.read_text()) == {
        "RepetitionTimePreparation": 5,
    }
    assert json.loads(phasediff.read_text()) == {
        "EchoTime": 0.00738,
        "EchoTime1": 0.00492,
        "EchoTime2": 0.00738,
    }


def test_intended_for(tmp_path):
    sub = tmp_path / "sub-1"
    for name in (
        "func/sub-1_task-rest_bold.nii.gz",
        "dwi/sub-1_dwi.nii.gz",
        "dwi/sub-1_acq-TRACEW_dwi.nii.gz",
        "fmap/sub-1_dir-AP_epi.nii.gz",
    ):
        (sub / name).parent.mkdir(parents=True, exist_ok=True)
        (sub / name).write_bytes(b"")
    (tmp_path / ".bidsignore").write_text("*TRACEW_dwi.nii.gz\n")
    fmap = sub / "fmap" / "sub-1_dir-AP_epi.json"
    # free-text tags -> local images of that datatype (not ignored ones)
    fmap.write_text('{"IntendedFor": "dwi"}')
    assert fix_intended_for(fmap, tmp_path)
    assert json.loads(fmap.read_text()) == {
        "IntendedFor": ["dwi/sub-1_dwi.nii.gz"]
    }
    fmap.write_text('{"IntendedFor": "fMRI"}')
    fix_intended_for(fmap, tmp_path)
    assert json.loads(fmap.read_text())["IntendedFor"] == [
        "func/sub-1_task-rest_bold.nii.gz"
    ]
    fmap.write_text('{"IntendedFor": "asl", "EchoTime": 0.03}')
    fix_intended_for(fmap, tmp_path)
    assert json.loads(fmap.read_text()) == {"EchoTime": 0.03}
    # trim: targets that are not present are dropped
    fmap.write_text(
        '{"IntendedFor": ["func/sub-1_task-rest_bold.nii.gz",'
        ' "func/sub-1_task-other_bold.nii.gz",'
        ' "bids::sub-1/dwi/sub-1_dwi.nii.gz"]}'
    )
    assert not fix_intended_for(fmap, tmp_path, trim=False)
    assert fix_intended_for(fmap, tmp_path, trim=True)
    assert json.loads(fmap.read_text())["IntendedFor"] == [
        "func/sub-1_task-rest_bold.nii.gz",
        "bids::sub-1/dwi/sub-1_dwi.nii.gz",
    ]


def test_repair_tsv(tmp_path):
    pheno = tmp_path / "nycq.tsv"
    pheno.write_text(
        "participant_id  session_id\tQ1\r\n"
        "sub-01\tses-01\tN/A\r\nsub-02\tses-01\t3\r\n"
    )
    participants = tmp_path / "participants.tsv"
    participants.write_text("participant_id\tage\n001\t\n")
    sessions = tmp_path / "sub-1_sessions.tsv"
    sessions.write_text("id\tsession\tage\nA\tBAS1\t59\nA\tBAS2\t64\n")
    repair([pheno, participants, sessions])
    assert pheno.read_text() == (
        "participant_id\tsession_id\tQ1\nsub-01\tses-01\tn/a\n"
        "sub-02\tses-01\t3\n"
    )
    assert participants.read_text() == "participant_id\tage\nsub-001\tn/a\n"
    assert sessions.read_text() == (
        "session_id\tid\tage\nses-BAS1\tA\t59\nses-BAS2\tA\t64\n"
    )


@pytest.mark.parametrize("option", ["--site", "--exclude-site"])
def test_fcon1000_compost_some_sites(tmp_path, option):
    bx(
        "fcon1000",
        "harvest",
        tmp_path,
        "--layout",
        "sites",
        "--site",
        "ICBM",
        "Atlanta",
    )
    root = tmp_path / "FCON1000"
    site = "ICBM" if option == "--site" else "Atlanta"
    bx(
        "fcon1000",
        "compost",
        tmp_path,
        option,
        site,
        "--exclude-sub",
        "00448",
        "--yes",
    )
    # only ICBM is composted
    assert not (raw(root, "ICBM") / "sub-00448").exists()
    assert (raw(root, "Atlanta") / "sub-00448").is_dir()


def test_fcon1000_sites_unmatched_writes_nothing(tmp_path, capsys):
    # a selection that matches nothing is refused before any download
    with pytest.raises(SystemExit):
        app(
            [
                "fcon1000",
                "harvest",
                str(tmp_path),
                "--layout",
                "sites",
                "--site",
                "ICBM",
                "--sub",
                "99999",
            ]
        )
    assert "No selected subject" in capsys.readouterr().err
    root = tmp_path / "FCON1000"
    assert files(root) == set()  # (only the state folder, if any)
    assert not (root / "README").exists()


def test_fcon1000_new_site_holds_its_run_lock(tmp_path, monkeypatch):
    seen = []
    original = indi.harvest_hosted  # (each site: hybrid placement)

    def spy(entries, layout, *args, **kwargs):
        seen.append((Path(layout.state), list(held_states())))
        return original(entries, layout, *args, **kwargs)

    monkeypatch.setattr(indi, "harvest_hosted", spy)
    bx("fcon1000", "harvest", tmp_path, "--layout", "sites", "--site", "ICBM")
    site, held = seen[0]
    assert site == tmp_path / "FCON1000" / "ICBM" / ".brainspresso"
    assert str(site) in held
    assert str(tmp_path / "FCON1000" / ".brainspresso") in held


HOLD = """
import sys, time
from brainspresso.actions.runlock import run_lock
with run_lock(sys.argv[1:], "harvest"):
    print("ready", flush=True)
    time.sleep(60)
"""


def test_fcon1000_site_compost_waits_for_parent_harvest(tmp_path, capsys):
    # a harvest of the parent holds the parent and its sites (shared), so
    # a compost of one site (`--out <DS>/<site>`) fails
    bx("fcon1000", "harvest", tmp_path, "--layout", "sites", "--site", "ICBM")
    root = tmp_path / "FCON1000"
    parents, targets = Dataset.lock_states(Layout.detect(root))
    proc = subprocess.Popen(
        [sys.executable, "-c", HOLD, *map(str, parents + targets)],
        stdout=subprocess.PIPE,
        text=True,
        cwd=Path(__file__).parents[1],
    )
    try:
        assert proc.stdout.readline().strip() == "ready"
        with pytest.raises(SystemExit):
            app(
                [
                    "fcon1000",
                    "compost",
                    "--out",
                    str(root / "ICBM"),
                    "--exclude-sub",
                    "11111",
                    "--yes",
                ]
            )
        assert "harvest running" in capsys.readouterr().err
    finally:
        proc.kill()
        proc.wait()
    assert (raw(root, "ICBM") / "sub-11111").is_dir()


@pytest.mark.parametrize("flag", ["--lock-wait", "--wait"])
def test_fcon1000_site_lock_waits(tmp_path, monkeypatch, caplog, flag):
    # the run lock of a new site takes the `--lock-wait` of the command
    # (or of the deprecated `--wait`, logged)
    waits = []
    original = indi.run_lock

    def spy(states, command, **kwargs):
        waits.append(kwargs.get("wait"))
        return original(states, command, **kwargs)

    monkeypatch.setattr(indi, "run_lock", spy)
    bx(
        "fcon1000",
        "harvest",
        tmp_path,
        "--layout",
        "sites",
        "--site",
        "ICBM",
        flag,
        3,
    )
    assert waits == [3]
    deprecated = "--wait is deprecated: use --lock-wait"
    assert (deprecated in caplog.text) is (flag == "--wait")
    assert caplog.text.count(deprecated) <= 1


def test_repair_quoted_cells():
    """Cells quoted as in a CSV file (UW-Madison's participants.tsv): an
    archive repair (`unquote`), not one of the hosted tables"""
    assert unquote('"sub-1"') == "sub-1"
    assert unquote('"a ""b"""') == 'a "b"'
    for cell in ('"a" "b"', 'a"', '"', "plain"):
        assert unquote(cell) == cell
    text = '"participant_id"\t"age"\n"1"\t""\n'
    assert (
        repair_table(text, "participants.tsv")
        == '"participant_id"\t"age"\n"1"\t""\n'
    )


def test_rename_keys():
    """Misspelt keys and `TE`/`TI` in seconds take their BIDS names
    (never over an existing key; the order is kept)"""
    assert list(
        rename_keys(
            {"TE": 0.03, "TI": "0.9", "Slice": 1, "MagneticFieldStrenth": 3}
        )
    ) == ["EchoTime", "InversionTime", "Slice", "MagneticFieldStrength"]
    assert rename_keys({"TI": "0.9"}) == {"InversionTime": 0.9}
    # milliseconds, text, booleans, an existing key: kept as they are
    for meta in (
        {"TE": 30},
        {"TI": "0.650/1.82"},
        {"TI": "1.5*0.5*0.5"},
        {"TE": True},
        {"TE": 0.03, "EchoTime": 0.03},
        {"ManufacturesModelName": "a", "ManufacturersModelName": "b"},
    ):
        assert rename_keys(meta) == meta


def test_archive_repairs_not_applied_to_hosted_sidecars():
    """`rename_keys` and `task_name` are archive repairs: hosted
    sidecars (`repair_sidecar`) keep `TE` and get no `TaskName`"""
    assert repair_sidecar({"TE": 0.03}, "sub-1_task-rest_bold.json") == {
        "TE": 0.03
    }


def test_task_name():
    assert task_name({}, "sub-1_task-rest_run-1_bold.json") == {
        "TaskName": "rest"
    }
    assert task_name({}, "task-movie_acq-x_cbv.json") == {"TaskName": "movie"}
    for name in (
        "sub-1_task-rest_sbref.json",
        "sub-1_dir-FH_bold.json",
        "sub-1_task-rest_events.json",
    ):
        assert task_name({}, name) == {}
    assert task_name({"TaskName": "Rest"}, "x_task-rest_bold.json") == {
        "TaskName": "Rest"
    }


@pytest.mark.parametrize(
    "path,repaired",
    [
        (
            "sub-1/anat/sub-1_ses-1_run_1_ce-mion_T1w.nii.gz",
            "sub-1/anat/sub-1_ses-1_ce-mion_run-1_T1w.nii.gz",
        ),
        (
            "sub-1_ses-1_acq_mp2rage_T1w.json",
            "sub-1_ses-1_acq-mp2rage_T1w.json",
        ),
        (
            "sub-1/fmap/sub-1_run_1_phasediff.json",
            "sub-1/fmap/sub-1_run-1_phasediff.json",
        ),
        (
            "sub-1/func/sub-1_run-1_task-rest_bold.json",
            "sub-1/func/sub-1_task-rest_run-1_bold.json",
        ),
        # an entity name before the suffix is not an entity
        ("sub-1/anat/sub-1_run_T1w.nii.gz", "sub-1/anat/sub-1_run_T1w.nii.gz"),
        (
            "sub-1/anat/sub-1_qcq-x_T1w.nii.gz",
            "sub-1/anat/sub-1_qcq-x_T1w.nii.gz",
        ),
        ("README", "README"),
    ],
)
def test_repair_name(path, repaired):
    assert repair_name(path) == repaired


def test_repair_of_sidecars_that_are_not_utf8(tmp_path, caplog):
    """Latin-1 sidecars: skipped with a warning, never a crash."""
    sub = tmp_path / "sub-1" / "fmap"
    sub.mkdir(parents=True)
    # a phase difference whose magnitude is not UTF-8: EchoTime still read
    magnitude = sub / "sub-1_magnitude1.json"
    magnitude.write_bytes(b'{"EchoTime": 0.00492, "Note": "Z\xfcrich"}')
    phasediff = sub / "sub-1_phasediff.json"
    phasediff.write_text('{"EchoTime": 0.00738}', encoding="utf-8")
    repair([phasediff])
    assert json.loads(phasediff.read_text(encoding="utf-8")) == {
        "EchoTime": 0.00738,
        "EchoTime1": 0.00492,
        "EchoTime2": 0.00738,
    }
    # IntendedFor of a sidecar that is not UTF-8: left as it is
    epi = sub / "sub-1_dir-AP_epi.json"
    blob = b'{"IntendedFor": "dwi", "Note": "Z\xfcrich"}'
    epi.write_bytes(blob)
    assert not fix_intended_for(epi, tmp_path)
    assert epi.read_bytes() == blob
    assert "not valid UTF-8" in caplog.text
    # sidecars and tables that would be repaired are left byte for byte
    # (never rewritten with replacement characters)
    bad = sub / "sub-1_acq-x_T1w.json"
    bad_blob = b'{"EchoTime": "0.003", "Note": "Z\xfcrich",}'
    bad.write_bytes(bad_blob)
    table = tmp_path / "participants.tsv"
    table_blob = b"participant_id\tsite\n1\tZ\xfcrich\n"
    table.write_bytes(table_blob)
    caplog.clear()
    assert repair([bad, table]) == []
    assert bad.read_bytes() == bad_blob
    assert table.read_bytes() == table_blob
    assert caplog.text.count("not valid UTF-8") == 2


@pytest.mark.parametrize("layout", ["study", "flat"])
def test_fcon1000_without_data_package(tmp_path, caplog, no_data, layout):
    """Without brainspresso-data-nc (the merged participants table, INDI
    CC BY-NC): the subjects on disk with their site, a warning that names
    the `data-nc` extra"""
    bx(
        "fcon1000",
        "harvest",
        tmp_path,
        "--site",
        "ICBM",
        "Atlanta",
        "--layout",
        layout,
    )
    bids = raw(tmp_path / "FCON1000")
    rows = table(bids / "participants.tsv")
    assert rows[0] == ["participant_id", "site", "site_participant_id"]
    assert sorted(r[:2] for r in rows[1:]) == [
        ["sub-Atlanta00448", "Atlanta"],
        ["sub-Atlanta06870", "Atlanta"],
        ["sub-ICBM00448", "ICBM"],
        ["sub-ICBM11111", "ICBM"],
    ]
    # (one warning per run)
    assert (
        caplog.text.count("brainspresso-data-nc package (`data-nc` extra)")
        == 1
    )


def test_fcon1000_where_without_data_package(tmp_path, capsys, no_data):
    """`--where` without brainspresso-data-nc: an error that names the
    extra, not a selection of nobody"""
    with pytest.raises(SystemExit):
        app(
            [
                "fcon1000",
                "harvest",
                str(tmp_path),
                "--site",
                "ICBM",
                "--where",
                "age>=30",
                "--dry-run",
            ]
        )
    err = capsys.readouterr().err
    assert "--where is not available for fcon1000" in err
    assert 'pip install "brainspresso[data-nc]"' in err
    assert not (tmp_path / "FCON1000").exists()


@pytest.mark.parametrize(
    "module,cls,licence",
    [
        (
            "hbn",
            "HBN",
            "CC BY 4.0; some participants CC BY-NC-SA "
            "(see Commercial_Use in participants.tsv)",
        ),
        ("acpi", "ACPI", "CC BY-NC"),
        ("sald", "SALD", "CC BY-NC"),
        ("slim", "SLIM", "CC BY-NC"),
    ],
)
def test_template_licence(module, cls, licence):
    """The curated description gives the licence; it replaces the
    bucket's (HBN's has an empty `License`), so it is the one roasted"""
    project = getattr(
        importlib.import_module(
            f"brainspresso.datasets.indi.{module}.dataset"
        ),
        cls,
    )()
    desc = {e.path: e for e in project.templates()}["dataset_description.json"]
    assert json.loads(desc.content)["License"] == licence


@pytest.mark.parametrize(
    "given,expected",
    [
        ({}, "PDDL"),  # missing
        ({"License": ""}, "PDDL"),  # empty
        ({"License": "  "}, "PDDL"),  # blank
        ({"License": "n/a"}, "PDDL"),  # missing marker
        ({"License": "CC0"}, "CC0"),  # the provider's wins
    ],
)
def test_description_licence_default(given, expected):
    """A project's `License` default completes the hosted description
    only where the provider gives none"""
    assert describe_defaults(given, {"License": "PDDL"})["License"] == expected
    out = render(
        json.dumps({"Name": "x", **given}).encode(),
        "dataset_description.json",
        defaults={"License": "PDDL"},
    )
    assert json.loads(out)["License"] == expected


N = f"{P}/NATVIEW_EEGFMRI/raw_data"


@pytest.mark.parametrize(
    "given,expected",
    [
        ({"Name": "NATVIEW", "BIDSVersion": "1.8.0"}, "CC BY 4.0"),
        (
            {"Name": "NATVIEW", "BIDSVersion": "1.8.0", "License": ""},
            "CC BY 4.0",
        ),
        ({"Name": "NATVIEW", "BIDSVersion": "1.8.0", "License": "CC0"}, "CC0"),
    ],
)
def test_natview_licence(tmp_path, monkeypatch, given, expected):
    """The hosted description of NATVIEW takes the project's `License`
    when it has none (or an empty one)"""
    monkeypatch.setitem(
        OBJECTS,
        f"{N}/sub-01/ses-01/anat/sub-01_ses-01_T1w.nii.gz",
        blob("natview-t1w"),
    )
    monkeypatch.setitem(
        OBJECTS, f"{N}/dataset_description.json", json.dumps(given).encode()
    )
    bx("natview", "harvest", tmp_path)
    root = raw(tmp_path / "NATVIEW")
    desc = json.loads((root / "dataset_description.json").read_text())
    assert desc["License"] == expected
    assert desc["Name"] == "NATVIEW"  # the provider's file
    assert desc["BIDSVersion"] == "1.8.0"


def test_natview_session_tables_to_sourcedata():
    # `nycq.json` parses as a top-level sidecar: it would land at the root
    project = NATVIEW()
    site = project.sites[0]
    names = [
        "nycq.json",
        "nycq.tsv",
        "last_night_sleep.json",
        "last_night_sleep.tsv",
        "T1w.json",
    ]
    out = {
        it.rel: path
        for path, it in project.remap(
            [Item(site, name, None) for name in names]
        )
    }
    assert out == {
        **{name: f"sourcedata/phenotype/{name}" for name in names[:4]},
        "T1w.json": "T1w.json",
    }


def test_natview_brainvision_without_data_dropped():
    # the bucket has the `.set` of each recording, and a BrainVision
    # header and markers without their `.eeg`
    project = NATVIEW()
    site = project.sites[0]
    stem = "sub-01/ses-01/eeg/sub-01_ses-01_task-rest"
    names = [f"{stem}_eeg.{ext}" for ext in ("set", "vhdr", "vmrk", "json")]
    names += [f"{stem}_run-2_eeg.{ext}" for ext in ("vhdr", "vmrk", "eeg")]
    out = {
        path
        for path, _ in project.remap(
            [Item(site, name, None) for name in names]
        )
    }
    assert out == {names[0], names[3], *names[4:]}


@pytest.mark.parametrize(
    "project,site,rel,pristine",
    [
        # single site: the path in the remote dataset
        (
            NATVIEW,
            0,
            "sub-01/ses-01/func/sub-01_ses-01_task-rest_bold.json",
            "sub-01/ses-01/func/sub-01_ses-01_task-rest_bold.json",
        ),
        # several sites: under the site (labels as on the bucket)
        (
            ACPI,
            0,
            "sub-0028631/anat/sub-0028631_T1w.json",
            "du_1/sub-0028631/anat/sub-0028631_T1w.json",
        ),
    ],
)
def test_pristine_path(monkeypatch, project, site, rel, pristine):
    """Pristine copies go under their path in the remote dataset
    (`sourcedata/fcp-indi/[<site>/]<path>`), not their whole key"""
    monkeypatch.setattr(
        fcp,
        "get_bucket",
        lambda: S3Bucket("fcp-indi", endpoint="http://localhost"),
    )
    p = project()
    s = p.sites[site]
    items = [Item(s, rel, S3Object(f"{s.key}{rel}", 1))]
    entries = [
        e
        for e in p.entries(items, {})
        if hasattr(e, "meta") and e.meta.get("remote")
    ]
    assert [e.meta["pristine"] for e in entries] == [pristine]
    assert entries[0].meta["remote"] == f"{s.prefix}/{rel}"
