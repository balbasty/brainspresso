"""
Harvesting from s3://fcp-indi (ABIDE-I, CoRR, ADHD-200) and roasting the
result, against a local fake bucket.
"""

import asyncio
import gzip
import hashlib
import json
import socket
import threading
from pathlib import Path
from xml.sax.saxutils import escape

import pytest
from aiohttp import web
from cli_utils import bx

from brainspresso.sources import fcp
from brainspresso.sources.s3 import S3Bucket

P = "data/Projects"


def blob(key: str) -> bytes:
    data = hashlib.sha256(key.encode()).digest() * 8
    # (a `.gz` object is a gzip stream: harvest checks it ends)
    return gzip.compress(data, mtime=0) if key.endswith(".gz") else data


KEYS = [
    # ABIDE-I
    f"{P}/ABIDE/RawData/Caltech/0051456/session_1/anat_1/mprage.nii.gz",
    f"{P}/ABIDE/RawData/Caltech/0051456/session_1/rest_1/rest.nii.gz",
    f"{P}/ABIDE/RawData/Caltech/0051456/session_1/rest_1/QA_rest.xml",
    f"{P}/ABIDE/RawData/Caltech/0051457/session_1/anat_1/mprage.nii.gz",
    f"{P}/ABIDE/RawData/MaxMun_a/0051330/session_1/anat_1/mprage.nii.gz",
    f"{P}/ABIDE/RawData/.DS_Store",
    f"{P}/ABIDE/PhenotypicData/phenotypic_CALTECH.csv",
    f"{P}/ABIDE/PhenotypicData/phenotypic_MAX_MUN.csv",
    f"{P}/ABIDE/Phenotypic_V1_0b_preprocessed1.csv",
    f"{P}/ABIDE/Outputs/qap/2015_06_23_abide_anat_spatial/0051456/"
    "session_1/anat_1/qap_anatomical_spatial/qap.csv",
    f"{P}/ABIDE/Outputs/qap/2015_06_23_abide_anat_spatial/0051330/"
    "session_1/anat_1/qap_anatomical_spatial/qap.csv",
    f"{P}/ABIDE/Outputs/qap/crash-20150623-155211-root-qap_spatial.pklz",
    f"{P}/ABIDE/RawData/Olin/0050102/session_1/anat_1/mprage.nii.gz",
    f"{P}/ABIDE/Outputs/freesurfer/5.1/MaxMun_a_0051330/mri/aseg.mgz",
    f"{P}/ABIDE/Outputs/freesurfer/5.1/MaxMun_a_0051330/stats/aseg.stats",
    f"{P}/ABIDE/Outputs/freesurfer/5.1/Caltech_0051456/mri/aseg.mgz",
    # CoRR
    f"{P}/CORR/RawData/CoRR_AggregatedPhenotypicData.csv",
    f"{P}/CORR/RawData/BMB_1/0003001/session_1/anat_1/anat.nii.gz",
    f"{P}/CORR/RawData/BMB_1/0003001/session_1/rest_2/rest.nii.gz",
    f"{P}/CORR/RawData/BMB_1/0003002/session_1/anat_1/anat.nii.gz",
    f"{P}/CORR/RawData/IBA_TRT/0027223/session_1/anat_1/anat.nii.gz",
    # ADHD-200
    f"{P}/ADHD200/RawData/Brown_phenotypic.csv",
    f"{P}/ADHD200/RawData/Brown/Brown_TestRelease_phenotypic.csv",
    f"{P}/ADHD200/RawData/KKI/KKI_phenotypic.csv",
    f"{P}/ADHD200/RawDataBIDS/Brown/participants.tsv",
    f"{P}/ADHD200/RawDataBIDS/Brown/T1w.json",
    f"{P}/ADHD200/RawDataBIDS/Brown/sub-0026001/ses-1/anat/"
    "sub-0026001_ses-1_T1w.nii.gz",
    f"{P}/ADHD200/RawDataBIDS/KKI/participants.tsv",
    f"{P}/ADHD200/RawData/Brown/0026001/session_1/anat_1/mprage.nii.gz",
    f"{P}/ADHD200/RawData/Brown/0026001/session_1/rest_1/rest.nii.gz",
    f"{P}/ADHD200/RawData/KKI/1018959/session_1/anat_1/mprage.nii.gz",
    f"{P}/ADHD200/Outputs/mriqc/sub-0026001/ses-1/anat/"
    "sub-0026001_ses-1_T1w.json",
    f"{P}/ADHD200/Outputs/fmriprep/sub-0026001/ses-1/anat/"
    "sub-0026001_ses-1_desc-brain_mask.nii.gz",
]
OBJECTS = {k: blob(k) for k in KEYS}
#: An object that is a page of the server (an S3 error, saved as the
#: image by older harvests)
#: An object truncated on the bucket (SIMON, SLIM): its gzip stream stops
OBJECTS[f"{P}/ABIDE/RawData/Caltech/0051456/session_1/rest_1/rest.nii.gz"] = (
    gzip.compress(bytes(range(256)) * 64)[:-20]
)
OBJECTS[f"{P}/ABIDE/RawData/Olin/0050102/session_1/anat_1/mprage.nii.gz"] = (
    b'<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>NoSuchKey</Code>'
    b"<Message>The specified key does not exist.</Message></Error>"
)


@pytest.fixture(scope="module")
def bucket_url():
    async def list_objects(request):
        prefix = request.query.get("prefix", "")
        contents = "".join(
            f"<Contents><Key>{escape(k)}</Key>"
            f"<LastModified>2020-01-01T00:00:00.000Z</LastModified>"
            f"<ETag>&quot;{hashlib.md5(v).hexdigest()}&quot;</ETag>"
            f"<Size>{len(v)}</Size></Contents>"
            for k, v in sorted(OBJECTS.items())
            if k.startswith(prefix)
        )
        xml = (
            '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/'
            '2006-03-01/"><IsTruncated>false</IsTruncated>'
            f"{contents}</ListBucketResult>"
        )
        return web.Response(text=xml, content_type="application/xml")

    async def get_object(request):
        key = request.match_info["key"]
        if key not in OBJECTS:
            raise web.HTTPNotFound()
        return web.Response(body=OBJECTS[key])

    app = web.Application()
    app.router.add_get("/fcp-indi", list_objects)
    app.router.add_get("/fcp-indi/{key:.+}", get_object)

    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    loop = asyncio.new_event_loop()
    runner = web.AppRunner(app)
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


def files(root: Path) -> set[str]:
    return {
        p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()
    }


def same(path: Path, key: str) -> bool:
    return path.read_bytes() == OBJECTS[f"{P}/{key}"]


# ----------------------------------------------------------------------
#   ABIDE-I
# ----------------------------------------------------------------------


def test_abide1_harvest_s3(tmp_path):
    bx(
        "abide1",
        "harvest",
        tmp_path,
        "--source",
        "s3",
        "--site",
        "Caltech",
        "--sub",
        51456,
    )
    src = tmp_path / "ABIDE-1" / "sourcedata"
    assert files(src) == {
        "phenotypic_CALTECH.csv",
        "RawData/Caltech/0051456/session_1/anat_1/mprage.nii.gz",
        "RawData/Caltech/0051456/session_1/rest_1/rest.nii.gz",
        # (`fs` is a default key: the FreeSurfer of the bucket)
        "freesurfer-5.1/51456/mri/aseg.mgz",
    }
    assert same(
        src / "RawData/Caltech/0051456/session_1/anat_1/mprage.nii.gz",
        "ABIDE/RawData/Caltech/0051456/session_1/anat_1/mprage.nii.gz",
    )


def test_abide1_harvest_qa_from_s3(tmp_path):
    """The QA of ABIDE-I is on the bucket: the ratings of the manual QA
    (preprocessed phenotypes) and the outputs of the QAP of a subject"""
    bx(
        "abide1",
        "harvest",
        tmp_path,
        "--source",
        "s3",
        "--keys",
        "qa-man",
        "qa-pcp",
        "--sub",
        51456,
    )
    assert files(tmp_path / "ABIDE-1" / "sourcedata") == {
        "Phenotypic_V1_0b_preprocessed1.csv",
        "Outputs/qap/2015_06_23_abide_anat_spatial/0051456/session_1/"
        "anat_1/qap_anatomical_spatial/qap.csv",
    }


def test_abide1_harvest_freesurfer_from_s3(tmp_path):
    """The FreeSurfer of the bucket (every subject, NITRC-IR lacks some)
    goes to `sourcedata/freesurfer-5.1/<label>/`"""
    bx(
        "abide1",
        "harvest",
        tmp_path,
        "--source",
        "s3",
        "--keys",
        "fs",
        "--sub",
        51330,
    )
    assert files(tmp_path / "ABIDE-1" / "sourcedata") == {
        "freesurfer-5.1/51330/mri/aseg.mgz",
        "freesurfer-5.1/51330/stats/aseg.stats",
    }
    bx(
        "abide1",
        "harvest",
        tmp_path,
        "--source",
        "s3",
        "--keys",
        "fs",
        "--site",
        "Caltech",
    )
    assert "freesurfer-5.1/51456/mri/aseg.mgz" in files(
        tmp_path / "ABIDE-1" / "sourcedata"
    )


def test_truncated_download_is_kept_and_reported(tmp_path, capsys):
    """An object truncated on the server (its gzip stream stops early)
    is kept, and the harvest says so; it does not fail"""
    bx(
        "abide1",
        "harvest",
        tmp_path,
        "--source",
        "s3",
        "--keys",
        "raw",
        "--sub",
        51456,
    )
    src = tmp_path / "ABIDE-1" / "sourcedata"
    rest = "RawData/Caltech/0051456/session_1/rest_1/rest.nii.gz"
    assert rest in files(src)
    err = capsys.readouterr().err
    assert "1 downloaded file(s) are truncated or corrupt" in err
    assert "rest.nii.gz" in err and "mprage" not in err


def test_server_page_is_not_saved(tmp_path, capsys):
    """A page of the server (200, an S3 error) is a failed download, not
    the file"""
    bx(
        "abide1",
        "harvest",
        tmp_path,
        "--source",
        "s3",
        "--keys",
        "T1w",
        "--sub",
        50102,
        fails=True,
    )
    src = tmp_path / "ABIDE-1" / "sourcedata"
    assert not [p for p in files(src) if "0050102" in p]
    assert "download(s) failed" in capsys.readouterr().err


def test_abide1_harvest_s3_keys_and_samples(tmp_path):
    # "MaxMun" selects the "MaxMun_a" sample and "MAX_MUN" phenotypes
    bx(
        "abide1",
        "harvest",
        tmp_path,
        "--source",
        "s3",
        "--site",
        "MaxMun",
        "--keys",
        "T1w",
    )
    src = tmp_path / "ABIDE-1" / "sourcedata"
    assert files(src) == {
        "RawData/MaxMun_a/0051330/session_1/anat_1/mprage.nii.gz",
    }
    bx(
        "abide1",
        "harvest",
        tmp_path,
        "--source",
        "s3",
        "--site",
        "MaxMun",
        "--keys",
        "meta",
    )
    assert "phenotypic_MAX_MUN.csv" in files(src)


@pytest.mark.parametrize("layout", ["study", "flat"])
def test_abide1_roast_from_s3_folder(tmp_path, layout):
    from brainspresso.bids.layout import Layout

    bx(
        "abide1",
        "harvest",
        tmp_path,
        "--source",
        "s3",
        "--site",
        "Caltech",
        "--keys",
        "raw",
        "--layout",
        layout,
    )
    root = tmp_path / "ABIDE-1"
    bx("abide1", "roast", tmp_path, "--keys", "T1w", "rest")
    found = Layout.detect(root)
    assert found.kind == layout
    raw = found.raw
    assert {
        p
        for p in files(raw)
        if not p.startswith(("sourcedata/", ".brainspresso/"))
    } == {
        "sub-51456/anat/sub-51456_T1w.nii.gz",
        "sub-51456/anat/sub-51456_T1w.json",
        "sub-51456/func/sub-51456_task-rest_bold.nii.gz",
        "sub-51456/func/sub-51456_task-rest_bold.json",
        "sub-51457/anat/sub-51457_T1w.nii.gz",
        "sub-51457/anat/sub-51457_T1w.json",
    }
    assert same(
        raw / "sub-51456/anat/sub-51456_T1w.nii.gz",
        "ABIDE/RawData/Caltech/0051456/session_1/anat_1/mprage.nii.gz",
    )
    sidecar = json.loads(
        (raw / "sub-51456/anat/sub-51456_T1w.json").read_text()
    )
    assert "MagneticFieldStrength" in sidecar


# ----------------------------------------------------------------------
#   CoRR
# ----------------------------------------------------------------------


def test_corr_harvest_s3(tmp_path):
    from brainspresso.datasets.indi.corr.harvest import download_s3

    src = tmp_path / "CoRR" / "sourcedata"
    download_s3(
        src,
        keys={"raw", "meta"},
        site={"BMB", "IBA"},
        sub=set(),
        exclude_sub={3002},
        if_exists="skip",
        packet="1MB",
        jobs=2,
    )
    assert files(src) == {
        "CoRR_AggregatedPhenotypicData.csv",
        "RawData/BMB_1/0003001/session_1/anat_1/anat.nii.gz",
        "RawData/BMB_1/0003001/session_1/rest_2/rest.nii.gz",
        "RawData/IBA_TRT/0027223/session_1/anat_1/anat.nii.gz",
    }


def test_corr_harvest_s3_raw_only(tmp_path):
    from brainspresso.datasets.indi.corr.harvest import download_s3

    src = tmp_path / "CoRR" / "sourcedata"
    download_s3(
        src,
        keys={"raw"},
        site={"BMB"},
        sub={3002},
        exclude_sub=set(),
        if_exists="skip",
        packet="1MB",
        jobs=None,
    )
    assert files(src) == {
        "RawData/BMB_1/0003002/session_1/anat_1/anat.nii.gz",
    }


# ----------------------------------------------------------------------
#   ADHD-200
# ----------------------------------------------------------------------


@pytest.mark.parametrize("layout", ["study", "flat"])
def test_adhd200_harvest_s3(tmp_path, layout):
    from brainspresso.bids.layout import Layout

    bx(
        "adhd200",
        "harvest",
        tmp_path,
        "--keys",
        "raw",
        "meta",
        "--site",
        "Brown",
        "--jobs",
        2,
        "--layout",
        layout,
    )
    root = tmp_path / "ADHD-200"
    raw = Layout.detect(root).raw
    assert raw == {"study": root / "rawbids", "flat": root}[layout]
    assert {
        p
        for p in files(raw)
        if not p.startswith(("sourcedata/", ".brainspresso/"))
    } == {
        "sub-0026001/ses-1/anat/sub-0026001_ses-1_T1w.nii.gz",
        "sub-0026001/ses-1/func/sub-0026001_ses-1_task-rest_run-1_bold.nii.gz",
    }
    assert same(
        raw / "sub-0026001/ses-1/anat/sub-0026001_ses-1_T1w.nii.gz",
        "ADHD200/RawData/Brown/0026001/session_1/anat_1/mprage.nii.gz",
    )
    # (the tables of the other sites and the images of the BIDS copy are
    # not downloaded)
    assert files(root / "sourcedata") == {
        "sub2site.json",
        "Brown_phenotypic.csv",
        "Brown/Brown_TestRelease_phenotypic.csv",
        "RawDataBIDS/Brown/participants.tsv",
        "RawDataBIDS/Brown/T1w.json",
    }
    sub2site = json.loads((root / "sourcedata/sub2site.json").read_text())
    assert sub2site == {"0026001": "Brown", "1018959": "KKI"}


def test_adhd200_harvest_mriqc_alone(tmp_path):
    # mriqc is not under `proc`; only the wanted pipeline is listed
    bx("adhd200", "harvest", tmp_path, "--keys", "mriqc", "--jobs", 2)
    root = tmp_path / "ADHD-200"
    assert files(root / "sourcedata") == {
        "sub2site.json",
        "mriqc/sub-0026001/ses-1/anat/sub-0026001_ses-1_T1w.json",
    }
