"""The parts: configs, units, declarations, tools, environments, kitchen."""

from __future__ import annotations

import os
import string
from pathlib import Path
from typing import Literal

import pytest
from brainfilter import BidsFilter, BidsPath
from braingrinder import (
    SESSION,
    SUBJECT,
    Claim,
    Config,
    Grinder,
    Host,
    Image,
    ImageRecipe,
    Input,
    Installation,
    Kitchen,
    NoInstallation,
    Output,
    Stage,
    Tool,
    Unit,
    command,
    find_units,
    install,
)
from braingrinder.convert import convert
from braingrinder.tools import license_files

# --- configs ------------------------------------------------------------


class SegmentConfig(Config):
    """Options of a segmentation."""

    biasreg: float = 1e-4
    """Regularisation of the bias field."""

    ngauss: tuple[int, ...] = (1, 1, 2)
    """Gaussians per class."""

    cleanup: Literal[0, 1, 2] = 1


def test_config_is_a_frozen_dataclass_with_docs():
    config = SegmentConfig()
    assert config.to_dict() == {
        "biasreg": 1e-4,
        "ngauss": (1, 1, 2),
        "cleanup": 1,
    }
    assert SegmentConfig.__field_docs__ == {
        "biasreg": "Regularisation of the bias field.",
        "ngauss": "Gaussians per class.",
    }
    with pytest.raises(AttributeError):
        config.biasreg = 1


def test_config_from_data_and_replace():
    config = SegmentConfig.from_dict({"ngauss": [2, 2], "cleanup": 2})
    assert config.ngauss == (2, 2)
    assert config.replace(biasreg=0.1).biasreg == 0.1
    with pytest.raises(ValueError, match="has no option bias"):
        config.replace(bias=1)
    with pytest.raises(ValueError, match="has no option x"):
        SegmentConfig.from_dict({"x": 1})


def test_grinder_options():
    class Segment(Grinder):
        name, version = "segment", "1"
        Config = SegmentConfig

    assert Segment().config == SegmentConfig()
    assert Segment(biasreg=1.0).config.biasreg == 1.0
    assert Segment(
        SegmentConfig(cleanup=0), biasreg=2.0
    ).config == SegmentConfig(biasreg=2.0, cleanup=0)

    class Plain(Grinder):
        name, version = "plain", "1"

    with pytest.raises(TypeError, match="takes no option"):
        Plain(x=1)


# --- units --------------------------------------------------------------


def test_units_of_a_dataset(raw):
    units = find_units(BidsPath(raw), SESSION, dataset="raw")
    assert [u.label for u in units] == [
        "sub-01/ses-1",
        "sub-01/ses-2",
        "sub-02",
        "sub-03",
        "sub-04",
    ]
    first = units[0]
    assert (first.sub, first.ses) == ("01", "1")
    assert units[2].ses is None
    assert (first.prefix, units[2].prefix) == ("sub-01_ses-1", "sub-02")
    assert [p.name for p in first.files(suffix="T1w")] == [
        "sub-01_ses-1_T1w.nii.gz"
    ]
    assert [u.label for u in find_units(BidsPath(raw), SUBJECT)] == [
        "sub-01",
        "sub-02",
        "sub-03",
        "sub-04",
    ]
    [dataset] = find_units(BidsPath(raw), ())
    assert dataset.label == "dataset"


def test_units_compare_and_contain():
    session = Unit(SESSION, ("01", "1"), "ds")
    subject = Unit(SUBJECT, ("01",), "ds")
    assert subject.contains(session)
    assert subject.contains(subject)
    assert not session.contains(subject)
    assert not Unit(SUBJECT, ("02",), "ds").contains(session)
    assert not Unit(SUBJECT, ("01",), "other").contains(session)
    assert session == Unit(SESSION, ("01", "1"), "ds", raw="anything")
    assert len({session, Unit(SESSION, ("01", "1"), "ds")}) == 1
    with pytest.raises(ValueError, match="needs 2 labels"):
        Unit(SESSION, ("01",))


def test_a_unit_is_a_filter():
    unit = Unit(SESSION, ("01", None))
    assert unit.filter.matches("sub-01/anat/sub-01_T1w.nii.gz")
    assert not unit.filter.matches("sub-01/ses-1/anat/sub-01_ses-1_T1w.nii.gz")
    combined = BidsFilter(suffix="T1w") & unit
    assert combined.matches("sub-01/anat/sub-01_T1w.nii.gz")
    assert not combined.matches("sub-01/func/sub-01_task-x_bold.nii.gz")


# --- declarations -------------------------------------------------------


def test_declarations_are_checked():
    with pytest.raises(TypeError, match="needs a Input"):

        class NoDecl(Stage):
            class Inputs:
                t1w: BidsPath

    with pytest.raises(TypeError, match="is a list"):

        class ListOut(Stage):
            class Inputs:
                t1w: BidsPath = Input(suffix="T1w")

            class Outputs:
                many: list[BidsPath] = Output(like="t1w")

    with pytest.raises(TypeError, match="Claim field goes with"):

        class ClaimOut(Stage):
            class Outputs:
                folder: Claim = Output(path="sub-{sub}/")

    with pytest.raises(TypeError, match="`t2w`, which is not an input"):

        class Unlike(Stage):
            class Inputs:
                t1w: BidsPath = Input(suffix="T1w")

            class Outputs:
                x: BidsPath = Output(like="t2w")

    with pytest.raises(TypeError, match="either `like` or `path`"):
        Output()


def test_declarations_make_dataclasses():
    class Both(Stage):
        class Inputs:
            t1w: BidsPath = Input(suffix="T1w")
            t2w: BidsPath | None = Input(suffix="T2w")
            bold: list[BidsPath] = Input(suffix="bold", copy=True)

        class Outputs:
            folder: Claim = Output(path="sub-{sub}/", claim=True)

    slots = Both.Inputs.__slots_decl__
    assert (slots["t1w"].many, slots["t1w"].optional) == (False, False)
    assert slots["t2w"].optional
    assert slots["bold"].many and slots["bold"].decl.copy
    assert Both.Outputs.__slots_decl__["folder"].claim
    assert Both.Inputs(t1w="a").t2w is None


# --- tools --------------------------------------------------------------


class AFNI(Tool):
    probe = ("afni", "-ver")
    commands = ("3dcalc",)

    @command("3dSkullStrip")
    def skullstrip(self, src, dst):
        return ["-input", src, "-prefix", dst]

    @command
    def mri_convert(self, src, dst):
        return [src, dst]


def test_commands_are_declared():
    declared = AFNI.declared()
    assert declared[:2] == ("afni", "3dcalc")  # probe, commands
    assert set(declared[2:]) == {"3dSkullStrip", "mri_convert"}
    assert AFNI.name == "afni"


def test_commands_run_only_bound():
    tool = AFNI()
    with pytest.raises(ValueError, match="has no command 'nope'"):
        tool.command("nope")
    with pytest.raises(RuntimeError, match="only during a task"):
        tool.skullstrip("a", "b")
    with pytest.raises(AttributeError, match="no attribute or command"):
        tool.nope  # noqa: B018


def test_bound_commands_run_in_the_kitchen(tmp_path):
    class Echo(Tool):
        probe = ("echo-it", "--version")

    kitchen = Kitchen.open(tmp_path)
    installation = Installation(Host(), {"echo-it": ("echo",)})
    tool = Echo().bind(kitchen, installation)
    tool.echo_it("hello", kitchen.inp / "x")
    [log] = kitchen.logs.iterdir()
    assert log.read_text().splitlines()[-1] == f"hello {kitchen.inp / 'x'}"


def test_install_picks_the_first_method_that_works(tmp_path, monkeypatch):
    bin = tmp_path / "bin"
    bin.mkdir()
    for name in ("afni", "3dcalc", "3dSkullStrip", "mri_convert"):
        exe = bin / name
        exe.write_text("#!/bin/sh\n")
        exe.chmod(0o755)
    monkeypatch.setenv("PATH", str(bin))
    found = install(AFNI(), ("image", "host"))
    assert found.method == "host"
    assert isinstance(found.environment, Host)
    (bin / "3dcalc").unlink()
    with pytest.raises(NoInstallation) as e:
        install(AFNI(), ("image", "env", "host"))
    assert "image: no recipe" in str(e.value)
    assert "env: not implemented yet" in str(e.value)
    assert "host: not found" in str(e.value)

    class Imaged(AFNI):
        image = ImageRecipe("afni/afni:latest")

    with pytest.raises(NoInstallation, match="no container runtime"):
        install(Imaged(), ("image",))
    (bin / "apptainer").write_text("#!/bin/sh\n")
    (bin / "apptainer").chmod(0o755)
    found = install(Imaged(), ("image", "host"))
    assert found.method == "image"
    assert found.environment == Image("afni/afni:latest", "apptainer")


# --- environments -------------------------------------------------------


def test_image_command_lines(tmp_path):
    kitchen = tmp_path / "k"
    raw = tmp_path / "raw"
    docker = Image("afni/afni:latest").command(
        ["3dcalc", "/work/in/a.nii"],
        kitchen=kitchen,
        variables={"TMPDIR": "/work/tmp"},
        mounts=[raw],
    )
    assert docker[:3] == ["docker", "run", "--rm"]
    assert docker[docker.index("--volume") + 1] == f"{kitchen}:/work"
    assert f"{raw}:{raw}:ro" in docker
    assert "HOME=/work/tmp" in docker
    assert docker[-4:] == [
        "--entrypoint",
        "3dcalc",
        "afni/afni:latest",
        "/work/in/a.nii",
    ]
    apptainer = Image("afni/afni:latest", "apptainer").command(
        ["3dcalc"],
        kitchen=kitchen,
        variables={},
        mounts=[],
    )
    assert apptainer[:3] == ["apptainer", "exec", "--cleanenv"]
    assert apptainer[-2:] == ["docker://afni/afni:latest", "3dcalc"]
    image = Image("x")
    assert (
        image.translate(kitchen / "in" / "a.nii", kitchen) == "/work/in/a.nii"
    )
    assert image.translate(kitchen, kitchen) == "/work"
    assert image.translate(raw / "a", kitchen) == os.fspath(raw / "a")
    with pytest.raises(ValueError, match="unknown container runtime"):
        Image("x", "podman")


def test_host_setup_lines():
    line = Host(setup=("module load fs",)).command(
        ["recon-all", "-all"], kitchen=Path("."), variables={}, mounts=[]
    )
    assert line == [
        "bash",
        "-c",
        'module load fs; exec "$@"',
        "bash",
        "recon-all",
        "-all",
    ]


# --- kitchen ------------------------------------------------------------


def test_prep_writes_text_files(tmp_path):
    kitchen = Kitchen.open(tmp_path)
    path = kitchen.prep(
        "t1w = '{t1w}'; x = {{1}}\n", name="batch.m", t1w=kitchen.inp / "a.nii"
    )
    assert path == kitchen.tmp / "batch.m"
    assert path.read_text() == f"t1w = '{kitchen.inp / 'a.nii'}'; x = {{1}}\n"
    kitchen.environment = Image("x")
    path = kitchen.prep("{t1w}", t1w=kitchen.inp / "a.nii")
    assert path.read_text() == "/work/in/a.nii"
    template = tmp_path / "segment.m.tmpl"
    template.write_text("$t1w")
    path = kitchen.prep(
        string.Template(template.read_text()), name="s.m", t1w="x"
    )
    assert path.read_text() == "x"
    path = kitchen.prep(template)
    assert path.name == "segment.m"
    kitchen.clean()
    assert not kitchen.root.exists()


def test_csv_tables_are_served_as_tsv(tmp_path):
    src = tmp_path / "vol.csv"
    src.write_text("subject,total intracranial\nsub-01,1500.5\n")
    convert(src, tmp_path / "vol.tsv")
    assert (
        tmp_path / "vol.tsv"
    ).read_text() == "subject\ttotal intracranial\nsub-01\t1500.5\n"


def test_missing_licence_files_are_left_out(tmp_path):
    licence = tmp_path / "license.txt"
    licence.write_text("x")

    class Licensed(Tool):
        files = {"FS_LICENSE": str(tmp_path / "nowhere.txt")}

    assert license_files(Installation(Host()), Licensed()) == {}
    given = Installation(Host(), files={"FS_LICENSE": str(licence)})
    assert license_files(given, Licensed()) == {"FS_LICENSE": str(licence)}
