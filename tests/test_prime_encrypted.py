"""
The encrypted PRIME-DE collections (`bx prime-nimh`, `-nimh-ct`,
`-oxford`, `-carmen-lyon`, `-ucdavis-amaral`): harvest downloads the
ciphertext and says how to get the password and decrypt it; roast reads
only the copy that the user decrypted (a synthetic "decrypted" archive
here: the real contents were never seen), never the ciphertext;
brainspresso never asks for a password.
"""

import base64
import builtins
import dataclasses
import getpass
import gzip
import json
import os
import shlex
import types
from pathlib import Path

import pytest
from cli_utils import bx
from roast_utils import init_layout, layout_of, make_tar, nii_bytes, open_spy
from test_prime import PAGES, Host, js, serve

from brainspresso.actions.state import read_task_states
from brainspresso.datasets.base import Args
from brainspresso.datasets.indi.prime import collection as collection_module
from brainspresso.datasets.indi.prime import roaster
from brainspresso.datasets.indi.prime.collection import (
    ANY,
    DECRYPT,
    shell_quote,
)
from brainspresso.datasets.indi.prime.collections import COLLECTIONS
from brainspresso.datasets.indi.prime.dataset import dataset
from brainspresso.datasets.indi.prime.umbrella.dataset import PrimeUmbrella
from brainspresso.datasets.options import SiteOptions
from brainspresso.sources import fcp
from brainspresso.sources.s3 import S3Bucket

ENCRYPTED = ("carmen-lyon", "nimh", "nimh-ct", "oxford", "ucdavis-amaral")
NIMH = COLLECTIONS["nimh"]
#: What `openssl enc -aes-256-cbc -a` writes (base64 of `Salted__`...)
CIPHERTEXT = base64.b64encode(b"Salted__" + bytes(range(64))) + b"\n"


@pytest.fixture
def no_prompt(monkeypatch):
    """Fail if anything asks for a password (input, getpass)."""

    def refuse(*args, **kwargs):
        raise AssertionError("asked for input")

    monkeypatch.setattr(builtins, "input", refuse)
    monkeypatch.setattr(getpass, "getpass", refuse)


@pytest.fixture
def host(monkeypatch, no_prompt):
    fake = Host()
    url, stop = serve(fake.app())
    monkeypatch.setattr(
        fcp, "get_bucket", lambda: S3Bucket("fcp-indi", endpoint=url)
    )
    monkeypatch.setattr(collection_module, "FILES", f"{url}/indi/files")
    yield fake
    stop()


def nimh_members() -> dict:
    """A "decrypted" NIMH archive: P1 (`site-<name>/`), a bold sidecar
    without TaskName, a folder outside the subjects (the NMT package of
    nimh-ct's page)"""
    sub = "sub-032111/ses-001"
    return {
        f"site-NIMH/{sub}/anat/sub-032111_ses-001_run_1_T1w.nii.gz": nii_bytes(),  # noqa: E501
        f"site-NIMH/{sub}/func/sub-032111_ses-001_task-rest_run-1_bold.json": js(  # noqa: E501
            {"RepetitionTime": 2.4}
        ),
        f"site-NIMH/{sub}/func/sub-032111_ses-001_task-rest_run-1_bold"
        ".nii.gz": nii_bytes((2, 2, 2, 3), tr=2.4),
        "site-NIMH/NMT/NMT.nii.gz": nii_bytes(),
        "site-NIMH/dataset_description.json": js({"Name": "NIMH"}),
    }


def source(
    root: Path, site="nimh", decrypted=True, cipher=True, members=None
) -> Path:
    """The harvested files of an encrypted collection: its ciphertext,
    the page tables, and (`decrypted`) the copy that the user decrypted"""
    c = COLLECTIONS[site]
    src = root / "sourcedata"
    src.mkdir(parents=True, exist_ok=True)
    [archive] = c.archives
    if cipher:
        (src / archive).write_bytes(CIPHERTEXT)
    if decrypted:
        make_tar(
            src / c.decrypted_name(archive),
            nimh_members() if members is None else members,
        )
    (src / "phenotype").mkdir(exist_ok=True)
    for table in c.phenotypes:
        (src / "phenotype" / table.file).write_bytes(
            (PAGES / table.file).read_bytes()
        )
    return root


def flat(tmp_path, site="nimh") -> Path:
    root = tmp_path / "PRIME-DE" / site
    init_layout(root, "flat")
    return root


# ----------------------------------------------------------------------
#   Declarations
# ----------------------------------------------------------------------


@pytest.mark.parametrize("site", ENCRYPTED)
def test_declarations(site):
    """Encrypted archives (`<name>_encrypted.tar.gz`; never the junk
    `NIMH_encrypted.tar_test.gz`), how to get the password, any wrapper,
    the INDI command; their READMEs say what roast reads"""
    c = COLLECTIONS[site]
    assert c.encrypted and c.kind == "raw" and c.wrapper == ANY
    [archive] = c.archives
    assert archive.endswith("_encrypted.tar.gz")
    assert c.decrypted_name(archive) == archive.replace(
        "_encrypted.tar.gz", ".tar.gz"
    )
    assert c.password and c.password in c.readme()
    assert (
        "decrypted" in c.readme()
        and "decrypted copy"
        in c.description()["GeneratedBy"][0]["Description"]
    )
    # (the path rule of the platform: `shell_quote`)
    assert c.decrypt_command(archive, "src") == DECRYPT.format(
        src=shell_quote(Path("src") / archive),
        dst=shell_quote(Path("src") / c.decrypted_name(archive)),
    )
    assert c.decrypt_command(archive).startswith(
        "openssl aes-256-cbc -d -a -in "
    )
    lines = c.access_guidance("/data/x")
    assert any(c.decrypt_command(archive, "/data/x") in line for line in lines)
    assert "never asks for, stores or sends the password" in lines[-1]
    assert c.url in lines[0]


def test_no_test_archive_and_aliases():
    archives = [a for c in COLLECTIONS.values() for a in c.archives]
    assert "NIMH_encrypted.tar_test.gz" not in archives
    assert {c.site for c in COLLECTIONS.values() if c.encrypted} == set(
        ENCRYPTED
    )
    ds = PrimeUmbrella()
    assert sorted(ds.select_sites(["nimh1", "nimh2", "ucdavis-2"])) == [
        "nimh",
        "nimh-ct",
        "ucdavis-amaral",
    ]
    assert COLLECTIONS["oxford"].agreement.endswith("oxford_agreement.html")
    assert (
        "do not report the scanner manufacturer"
        in COLLECTIONS["oxford"].readme()
    )
    assert "CMIDataUsage@childmind.org" in COLLECTIONS["carmen-lyon"].password
    assert COLLECTIONS["carmen-lyon"].licence.startswith("LicenseRef-")


@pytest.mark.parametrize("windows", [False, True])
def test_shell_quote(windows):
    """POSIX: `shlex.quote` (none for a safe path); Windows:
    `subprocess.list2cmdline` (double quotes for spaces); the parsed
    command gives the paths back"""
    if windows:
        assert (
            shell_quote(r"C:\data\x.tar.gz", windows=True)
            == r"C:\data\x.tar.gz"
        )
        assert (
            shell_quote(r"C:\my data\x.tar.gz", windows=True)
            == r'"C:\my data\x.tar.gz"'
        )
    else:
        for path in (
            "/data/x.tar.gz",
            "/my data/x.tar.gz",
            "/it's/x",
            "/a;rm -rf/x",
            "/$HOME/x",
        ):
            quoted = shell_quote(path, windows=False)
            assert shlex.split(quoted) == [path]
        assert shell_quote("/data/x.tar.gz", windows=False) == "/data/x.tar.gz"
        assert shell_quote("/my data/x", windows=False) == "'/my data/x'"


@pytest.mark.skipif(os.name == "nt", reason="POSIX shell syntax")
def test_decrypt_command_parses_back():
    """The printed command is one a POSIX shell reads as the paths"""
    command = NIMH.decrypt_command("NIMH_encrypted.tar.gz", "/my data's")
    assert shlex.split(command) == [
        "openssl",
        "aes-256-cbc",
        "-d",
        "-a",
        "-in",
        "/my data's/NIMH_encrypted.tar.gz",
        "-out",
        "/my data's/NIMH.tar.gz",
    ]


def test_decrypt_command_on_windows():
    """On Windows the printed command has Windows paths, quoted for cmd
    (the default of this platform: `windows=None`)"""
    command = NIMH.decrypt_command(
        "NIMH_encrypted.tar.gz", r"C:\my data", windows=True
    )
    if os.name == "nt":
        assert (
            NIMH.decrypt_command("NIMH_encrypted.tar.gz", r"C:\my data")
            == command
        )
    else:
        assert NIMH.decrypt_command(
            "NIMH_encrypted.tar.gz", "/d"
        ) == NIMH.decrypt_command("NIMH_encrypted.tar.gz", "/d", windows=False)
    assert command == (
        "openssl aes-256-cbc -d -a -in "
        r'"C:\my data\NIMH_encrypted.tar.gz" -out '
        r'"C:\my data\NIMH.tar.gz"'
    )


# ----------------------------------------------------------------------
#   Harvest
# ----------------------------------------------------------------------


@pytest.mark.requires_prime_data
def test_harvest_downloads_ciphertext_and_says_how_to_decrypt(
    tmp_path, host, capsys
):
    """The ciphertext and the page table are downloaded (not the test
    copy of the bucket); the output says how to get the password and the
    command; nothing asks for it (`no_prompt`)"""
    host.put("NIMH_encrypted.tar.gz", CIPHERTEXT)
    host.put("NIMH_encrypted.tar_test.gz", CIPHERTEXT)
    host.files["NIMH-L.csv"] = (PAGES / "NIMH-L.csv").read_bytes()
    bx("prime-nimh", "harvest", tmp_path, "--layout", "flat")
    src = tmp_path / "PRIME-DE" / "nimh" / "sourcedata"
    assert (src / "NIMH_encrypted.tar.gz").read_bytes() == CIPHERTEXT
    assert not (src / "NIMH_encrypted.tar_test.gz").exists()
    assert (src / "phenotype" / "NIMH-L.csv").is_file()
    out = capsys.readouterr().out
    assert "CMIDataUsage@childmind.org" in out
    assert NIMH.decrypt_command("NIMH_encrypted.tar.gz", src) in out
    assert "failed" not in out
    assert "never asks for, stores or sends the password" in out
    # `--keys meta`: no ciphertext, no guidance
    bx("prime-nimh", "harvest", tmp_path, "--keys", "meta")
    assert "openssl" not in capsys.readouterr().out
    # the roast of the ciphertext alone: refused, with the same guidance
    report = roaster.python_roast("nimh")(src.parent, display=False)
    [error] = [str(e) for e in report.errors]
    assert "NIMH.tar.gz not found" in error and "openssl" in error


def test_harvest_failed_download_says_so(tmp_path, host, capsys):
    """The ciphertext not on the bucket: the harvest fails, and says
    which download failed, with no decryption command"""
    with pytest.raises(AssertionError):
        bx("prime-nimh", "harvest", tmp_path, "--keys", "raw")
    out = capsys.readouterr().out
    assert "the download of NIMH_encrypted.tar.gz failed" in out
    assert "openssl" not in out


def test_info_with_a_layout(tmp_path, capsys):
    """`info` of a dataset on disk: the command with its `sourcedata/`"""
    root = flat(tmp_path)
    layout = layout_of(root)
    dataset("prime-nimh").info(layout)
    out = capsys.readouterr().out
    assert (
        NIMH.decrypt_command("NIMH_encrypted.tar.gz", Path(layout.source))
        in out
    )


# ----------------------------------------------------------------------
#   Roast
# ----------------------------------------------------------------------


def test_roast_without_the_decrypted_copy(tmp_path, monkeypatch, no_prompt):
    """No decrypted copy: one error that says how to get it; the
    ciphertext is never opened; nothing is written for the images"""
    root = source(flat(tmp_path), decrypted=False)
    opened = open_spy(monkeypatch, roaster)
    report = roaster.python_roast("nimh")(root, display=False)
    [error] = [str(e) for e in report.errors]
    assert (
        "NIMH.tar.gz not found: roast reads the copy of "
        "NIMH_encrypted.tar.gz that you decrypted" in error
    )
    assert "openssl aes-256-cbc -d -a -in" in error
    assert "CMIDataUsage@childmind.org" in error
    assert opened == []
    assert not list(root.glob("sub-*"))
    # neither the ciphertext: harvest it first
    other = source(flat(tmp_path / "b"), decrypted=False, cipher=False)
    [error] = [
        str(e)
        for e in roaster.python_roast("nimh")(other, display=False).errors
    ]
    assert "harvest it first" in error


@pytest.mark.parametrize(
    "content,what",
    [
        (CIPHERTEXT, "is still encrypted"),
        (b"PK\x03\x04 a zip", "is not a gzip archive"),
    ],
)
def test_roast_refuses_what_is_not_decrypted(
    tmp_path, monkeypatch, content, what
):
    """The ciphertext renamed (or another file) as the decrypted copy:
    refused, never opened as an archive"""
    root = source(flat(tmp_path), decrypted=False)
    (root / "sourcedata" / "NIMH.tar.gz").write_bytes(content)
    opened = open_spy(monkeypatch, roaster)
    [error] = [
        str(e)
        for e in roaster.python_roast("nimh")(root, display=False).errors
    ]
    assert f"NIMH.tar.gz {what}" in error and "openssl" in error
    assert opened == []


@pytest.mark.requires_prime_data
def test_roast_the_decrypted_copy(tmp_path, monkeypatch, no_prompt):
    """The decrypted copy, in any one folder: the generic repairs
    (`run_1`, TaskName), the page table (species, age), members outside
    the subject folders skipped; its shard is the task of the encrypted
    archive"""
    root = source(flat(tmp_path))
    opened = open_spy(monkeypatch, roaster)
    report = roaster.python_roast("nimh")(root, display=False)
    assert not report.errors, report.errors
    assert opened == ["NIMH.tar.gz"]
    sub = root / "sub-032111" / "ses-001"
    assert (sub / "anat" / "sub-032111_ses-001_run-1_T1w.nii.gz").is_file()
    bold = json.loads(
        (
            sub / "func" / "sub-032111_ses-001_task-rest_run-1_bold.json"
        ).read_text(encoding="utf-8")
    )
    assert bold["TaskName"] == "rest"
    assert not (root / "NMT").exists()
    rows = (root / "participants.tsv").read_text(encoding="utf-8").splitlines()
    assert rows == [
        "participant_id\tspecies\tsex\tage\tweight",
        "sub-032111\tMacaca mulatta\tF\t6\t7.5",
    ]
    states = read_task_states(layout_of(root).state)
    assert "roast/raw/NIMH_encrypted.tar.gz" in states
    assert any("outside the subject folders" in m for _, _, m in report.notes)
    readme = (root / "README").read_text(encoding="utf-8")
    assert "decrypted" in readme and "CMIDataUsage" in readme


@pytest.mark.requires_prime_data
def test_roast_decrypted_option(tmp_path, no_prompt, caplog):
    """`--decrypted PATH` (elsewhere, any name), a tree at the root of
    the archive, two-digit labels (carmen-lyon); the page table's
    weights of each session (0: none)"""
    root = source(
        flat(tmp_path, "carmen-lyon"), site="carmen-lyon", decrypted=False
    )
    elsewhere = tmp_path / "mine" / "carmen.tgz"
    make_tar(
        elsewhere,
        {
            "sub-01/ses-01/anat/sub-01_ses-01_T1w.nii.gz": nii_bytes(),
            "sub-01/ses-01/dwi/sub-01_ses-01_dwi.nii.gz": nii_bytes(),
        },
    )
    bx("prime-carmen-lyon", "roast", "--out", root, "--decrypted", elsewhere)
    assert (root / "sub-01/ses-01/anat/sub-01_ses-01_T1w.nii.gz").is_file()
    header, row = (
        (root / "participants.tsv").read_text(encoding="utf-8").splitlines()
    )
    assert header.split("\t") == [
        "participant_id",
        "species",
        "sex",
        "age",
        "weight",
        "weight_ses01",
        "weight_ses02",
        "study_year",
    ]
    assert row.split("\t") == [
        "sub-01",
        "Macaca fascicularis",
        "M",
        "5",
        "n/a",
        "7.55",
        "n/a",
        "2016",
    ]
    # a missing path: the error names it
    bx(
        "prime-carmen-lyon",
        "roast",
        "--out",
        root,
        "--decrypted",
        tmp_path / "nope.tar.gz",
        "--keys",
        "T1w",
        fails=True,
    )
    assert (
        f"{tmp_path / 'nope.tar.gz'} not found: roast reads the copy "
        f"of carmen_lyon_encrypted.tar.gz that you decrypted" in caplog.text
    )


@pytest.mark.requires_prime_data
def test_roast_curated_table(tmp_path):
    """ucdavis-amaral: its page table (a row per scan age) is curated,
    the bundled table has a row per subject with its cohort"""
    root = source(
        flat(tmp_path, "ucdavis-amaral"),
        site="ucdavis-amaral",
        members={
            "x/sub-204010/ses-001/anat/"
            "sub-204010_ses-001_T1w.nii.gz": nii_bytes()
        },
    )
    report = roaster.python_roast("ucdavis-amaral")(root, display=False)
    assert not report.errors, report.errors
    assert (root / "participants.tsv").read_text(
        encoding="utf-8"
    ).splitlines() == [
        "participant_id\tspecies\tsex\tage\tweight\tcohort",
        "sub-204010\tMacaca mulatta\tF\tn/a\tn/a\t2007",
    ]
    assert not [m for _, _, m in report.notes if "participants" in m]


# ----------------------------------------------------------------------
#   Command line, umbrella
# ----------------------------------------------------------------------


def test_info_and_help(capsys):
    bx("prime-oxford", "info")
    out = capsys.readouterr().out
    assert "access: encrypted (Accept the agreement" in out
    command = COLLECTIONS["oxford"].decrypt_command(
        "oxford_encrypted.tar.gz", Path("sourcedata")
    )
    assert f"decrypt: {command}" in out
    assert shlex.split(command, posix=os.name != "nt")[-3:] == [
        str(Path("sourcedata") / "oxford_encrypted.tar.gz"),
        "-out",
        str(Path("sourcedata") / "oxford.tar.gz"),
    ]
    assert "unverified" in out
    bx("prime-oxford", "roast", "--help")
    out = capsys.readouterr().out
    assert "--decrypted" in out and "encrypted" in out
    bx("prime-ecnu", "roast", "--help")
    assert "--decrypted" not in capsys.readouterr().out


def test_umbrella(tmp_path, capsys):
    """`bx prime info` lists the encrypted collections; a harvest without
    `--site` leaves them out (not the collection of derivatives)"""
    bx("prime", "info")
    out = capsys.readouterr().out
    for site in ENCRYPTED:
        assert any(
            line.split()[:2] == [site, f"prime-{site}"] and "encrypted" in line
            for line in out.splitlines()
        ), site
    ds = PrimeUmbrella()
    layout = ds.layout(tmp_path / "PRIME-DE")
    sites = ds.command_sites(layout, Args.of(ds, "harvest"), "harvest")
    assert not set(ENCRYPTED) & set(sites) and "georgetown" in sites
    args = Args.of(ds, "harvest", sites=SiteOptions(site=("nimh1",)))
    assert ds.command_sites(layout, args, "harvest") == ["nimh"]


@pytest.mark.requires_prime_data
def test_umbrella_roast_of_a_decrypted_site(tmp_path, no_prompt):
    """`bx prime roast --site nimh` in a sites layout: the collection's
    roast (its decrypted copy), the parent's tables"""
    top = tmp_path / "PRIME-DE"
    init_layout(top / "nimh", "flat")
    source(top / "nimh")
    bx("prime", "roast", "--out", top, "--site", "nimh")
    assert (top / "nimh" / "sub-032111").is_dir()
    rows = (top / "participants.tsv").read_text(encoding="utf-8").splitlines()
    assert rows[1].split("\t")[:2] == ["sub-032111", "nimh"]


def test_decrypted_option_with_several_archives(tmp_path):
    """`--decrypted` names one archive: refused for a collection of
    several, each decrypted copy goes next to its encrypted archive"""
    parts = dataclasses.replace(
        NIMH, archives=("a_encrypted.tar.gz", "b_encrypted.tar.gz")
    )
    ctx = types.SimpleNamespace(
        options={"decrypted": str(tmp_path / "x")}, source=tmp_path
    )
    path, fail = roaster.decrypted_archive(ctx, parts, "a_encrypted.tar.gz")
    assert path is None
    assert (
        "--decrypted names one archive, and the collection has 2"
        in fail.message
    )
    ctx.options = {}
    make_tar(tmp_path / "a.tar.gz", {"x": b"x"})
    path, fail = roaster.decrypted_archive(ctx, parts, "a_encrypted.tar.gz")
    assert fail is None and path == tmp_path / "a.tar.gz"


#: A tree at the root of a "decrypted" archive, with BIDS folders that are
#: not raw (they must stay out of raw: never taken for a wrapper)
ROOT_TREE = {
    "derivatives/nmt/sub-01/ses-01/anat/sub-01_ses-01_T1w.nii.gz": nii_bytes(
        value=2
    ),
    "code/sub-01/run.sh": b"echo\n",
    "sub-01/ses-01/anat/sub-01_ses-01_T1w.nii.gz": nii_bytes(),
    "dataset_description.json": js({"Name": "x"}),
}


def test_any_wrapper_keeps_bids_folders_out_of_raw(tmp_path):
    """A tree at the root: `derivatives/`, `code/` are not stripped into
    raw (skipped, with a note); in a wrapper (shown by a member below it,
    `X/sub-...`), only that folder is stripped, and a folder before it
    (`NMT/`) is not"""
    c = COLLECTIONS["carmen-lyon"]
    assert c.remap(
        ("derivatives", "nmt", "sub-01", "anat", "sub-01_T1w.nii.gz")
    ).startswith("derivatives/")
    assert c.detect_wrapper(("derivatives", "sub-01", "x")) is None
    assert c.detect_wrapper(("site-x", "sub-01", "anat")) == "site-x"
    assert c.detect_wrapper(("site-x", "dataset_description.json")) == "site-x"
    assert c.detect_wrapper(("NMT", "NMT.nii.gz")) is None
    assert (
        c.remap(
            ("site-x", "derivatives", "a", "sub-01", "x.nii.gz"),
            wrapper="site-x",
        )
        == "derivatives/a/sub-01/x.nii.gz"
    )
    assert (
        c.subject_of(("site-x", "sub-01", "anat", "sub-01_T1w.nii.gz")) == "01"
    )
    root = source(
        flat(tmp_path / "a", "carmen-lyon"),
        site="carmen-lyon",
        members=ROOT_TREE,
    )
    report = roaster.python_roast("carmen-lyon")(root, display=False)
    assert not report.errors, report.errors
    t1 = root / "sub-01/ses-01/anat/sub-01_ses-01_T1w.nii.gz"
    assert gzip.decompress(t1.read_bytes()) == gzip.decompress(nii_bytes())
    assert not (root / "code").exists()
    assert any(
        "outside the subject folders" in m and "derivatives/nmt" in m
        for _, _, m in report.notes
    ), report.notes
    wrapped = {
        "NMT/NMT.nii.gz": nii_bytes(value=3),
        **{f"site-x/{k}": v for k, v in ROOT_TREE.items()},
    }
    other = source(
        flat(tmp_path / "b", "carmen-lyon"),
        site="carmen-lyon",
        members=wrapped,
    )
    report = roaster.python_roast("carmen-lyon")(other, display=False)
    assert not report.errors, report.errors
    assert gzip.decompress(
        (other / "sub-01/ses-01/anat/sub-01_ses-01_T1w.nii.gz").read_bytes()
    ) == gzip.decompress(nii_bytes())
    assert not (other / "NMT.nii.gz").exists()
    assert not list(other.glob("sub-01/**/*nmt*"))
