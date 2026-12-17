"""Running grinders locally: units, the kitchen, conversions, reports."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from braingrinder import (
    SESSION,
    BidsPath,
    Config,
    Grinder,
    Input,
    Output,
    Tool,
    command,
)

from .conftest import gunzipped


class Upper(Tool):
    """The test tool: reads and writes .nii (inputs are decompressed)."""

    probe = ("upper", "--version")
    reads = (".nii",)
    writes = ".nii"

    @command("upper")
    def shout(self, src, dst):
        return [src, dst]

    @command("upper")
    def beside(self, prefix, src):
        return ["--prefix", prefix, src]


class ShoutConfig(Config):
    also_quiet: bool = False
    """Also write a copy, as it came."""


class Shout(Grinder):
    """Upper-case each T1w."""

    name = "shout"
    version = "0.1.0"
    level = SESSION
    Config = ShoutConfig
    tool = Upper()

    class Inputs:
        t1w: BidsPath = Input(datatype="anat", suffix="T1w")

    class Outputs:
        loud: BidsPath = Output(like="t1w", desc="loud")
        quiet: BidsPath | None = Output(
            like="t1w", desc="quiet", when="also_quiet"
        )

    def process(self, kitchen, inputs, outputs):
        self.tool.shout(inputs.t1w, outputs.loud)
        if outputs.quiet is not None:
            outputs.quiet.write_bytes(inputs.t1w.read_bytes())


def statuses(report):
    return {r.unit: r.status for r in report.results}


def test_grind_runs_each_unit(raw, upper, tmp_path):
    scratch = tmp_path / "scratch"
    report = Shout().grind(raw, installation=upper, scratch=scratch)
    assert statuses(report) == {
        "sub-01/ses-1": "done",
        "sub-01/ses-2": "done",
        "sub-02": "done",
        "sub-03": "blocked",
        "sub-04": "blocked",
    }
    assert report.ok
    reasons = {r.unit: r.reason for r in report.results}
    assert reasons["sub-03"].startswith("2 files for t1w in sub-03")
    assert reasons["sub-04"] == "no file for t1w in sub-04"
    out = raw / "derivatives" / "shout"
    # decompressed for the tool, compressed again when served
    loud = out / "sub-01/ses-1/anat/sub-01_ses-1_desc-loud_T1w.nii.gz"
    assert gunzipped(loud) == "HELLO 01-1"
    assert (
        gunzipped(out / "sub-02/anat/sub-02_desc-loud_T1w.nii.gz")
        == "HELLO 02"
    )
    # what the option did not ask for is not written
    assert not list(out.rglob("*desc-quiet*"))
    sidecar = json.loads(
        loud.with_name("sub-01_ses-1_desc-loud_T1w.json").read_text()
    )
    assert sidecar == {
        "Sources": ["bids:raw:sub-01/ses-1/anat/sub-01_ses-1_T1w.nii.gz"],
    }
    description = json.loads((out / "dataset_description.json").read_text())
    assert description["DatasetType"] == "derivative"
    assert description["GeneratedBy"][0]["Name"] == "shout"
    assert (
        description["GeneratedBy"][0]["Description"] == "Upper-case each T1w."
    )
    assert description["DatasetLinks"] == {"raw": "../.."}
    # kitchens are cleaned
    assert list(scratch.iterdir()) == []


def test_grind_skips_what_is_present(raw, upper):
    Shout().grind(raw, installation=upper, sub="02")
    again = Shout().grind(raw, installation=upper, sub="02")
    assert statuses(again) == {"sub-02": "present"}
    redo = Shout().grind(raw, installation=upper, sub="02", redo=True)
    assert statuses(redo) == {"sub-02": "done"}


def test_grind_selects_subjects_and_sessions(raw, upper):
    report = Shout().grind(raw, installation=upper, sub=["01"], ses="2")
    assert statuses(report) == {"sub-01/ses-2": "done"}


def test_options_change_the_outputs(raw, upper):
    report = Shout(also_quiet=True).grind(raw, installation=upper, sub="02")
    assert statuses(report) == {"sub-02": "done"}
    quiet = raw / "derivatives/shout/sub-02/anat/sub-02_desc-quiet_T1w.nii.gz"
    assert gunzipped(quiet) == "hello 02"


def test_local_stage_copies_the_inputs(raw, upper, tmp_path):
    report = Shout().grind(raw, installation=upper, sub="02", stage="local")
    assert statuses(report) == {"sub-02": "done"}


class Segment(Grinder):
    """A tool that names its outputs itself, next to its input."""

    name = "segment"
    version = "0.1.0"
    tool = Upper()

    class Inputs:
        t1w: BidsPath = Input(datatype="anat", suffix="T1w")

    class Outputs:
        gm: BidsPath = Output(like="t1w", label="GM", suffix="probseg")

    def process(self, kitchen, inputs, outputs):
        self.tool.beside("c1", inputs.t1w)

    def pickup(self, inputs, outputs):
        t1w = inputs.t1w
        return {"gm": t1w.with_name("c1" + t1w.name)}


def test_pickup_finds_what_the_tool_named(raw, upper):
    report = Segment().grind(raw, installation=upper, sub="02")
    assert statuses(report) == {"sub-02": "done"}
    gm = raw / "derivatives/segment/sub-02/anat/sub-02_label-GM_probseg.nii.gz"
    assert gunzipped(gm) == "HELLO 02"


class Failing(Shout):
    name = "failing"

    def process(self, kitchen, inputs, outputs):
        self.tool.command("upper", "--fail")


def test_a_failed_task_is_reported_and_its_kitchen_kept(raw, upper, tmp_path):
    report = Failing().grind(
        raw,
        installation=upper,
        sub="02",
        scratch=tmp_path / "s",
        keep_failed=True,
    )
    [result] = report.results
    assert result.status == "failed"
    assert "exited with status 3" in result.reason
    assert not report.ok
    kitchen = Path(result.kitchen)
    assert (kitchen / "logs" / "error.txt").exists()
    task = json.loads((kitchen / "task.json").read_text())
    assert task["unit"] == {
        "level": ["sub", "ses"],
        "labels": ["02", None],
        "dataset": str(raw),
    }
    assert task["inputs"]["t1w"].endswith("raw/sub-02/anat/sub-02_T1w.nii.gz")
    log = next((kitchen / "logs").glob("*-upper.log")).read_text()
    assert "--fail" in log
    report = Failing().grind(
        raw, installation=upper, sub="02", scratch=tmp_path / "t"
    )
    assert report.results[0].kitchen is None
    assert list((tmp_path / "t").iterdir()) == []


class Lazy(Shout):
    name = "lazy"

    def process(self, kitchen, inputs, outputs):
        pass


def test_an_output_not_written_fails(raw, upper):
    [result] = Lazy().grind(raw, installation=upper, sub="02").results
    assert result.status == "failed"
    assert "output loud was not written" in result.reason


class Escape(Grinder):
    name = "escape"
    version = "0.1.0"

    class Outputs:
        out: BidsPath = Output(path="../elsewhere/sub-{sub}.txt")


def test_an_output_outside_the_derivative_is_refused(raw):
    with pytest.raises(ValueError, match="not in the derivative dataset"):
        Escape().grind(raw)


def test_grinder_needs_name_and_version(raw):
    class Nameless(Grinder):
        pass

    with pytest.raises(TypeError, match="no name or version"):
        Nameless().grind(raw)


class Versioned(Shout):
    """Its folder is named after an option."""

    name = "versioned"

    def folder(self):
        return f"{self.name}-v2"

    # one unit per T1w image: files of other suffixes make no unit
    level = ("sub", "ses", "acq")
    scope = {"suffix": "T1w"}


def test_folder_and_scope(raw, upper):
    report = Versioned().grind(raw, installation=upper)
    assert statuses(report) == {
        "sub-01/ses-1": "done",
        "sub-01/ses-2": "done",
        "sub-02": "done",
        "sub-03/acq-a": "done",
        "sub-03/acq-b": "done",
    }  # no unit for sub-04 (no T1w)
    assert (
        raw
        / "derivatives"
        / "versioned-v2"
        / "sub-03/anat/sub-03_acq-b_desc-loud_T1w.nii.gz"
    ).exists()


class Paired(Shout):
    """A T1w stage that also reads the T2w of its unit."""

    name = "paired"
    level = ("sub", "ses", "acq")
    scope = {"suffix": "T1w"}

    class Inputs:
        t1w: BidsPath = Input(datatype="anat", suffix="T1w")
        bold: list[BidsPath] | None = Input(datatype="func", suffix="bold")

    def process(self, kitchen, inputs, outputs):
        assert inputs.bold is not None and len(inputs.bold) == 1
        super().process(kitchen, inputs, outputs)


def test_the_scope_makes_units_not_their_inputs(raw, upper):
    (raw / "sub-02" / "func").mkdir()
    (raw / "sub-02/func/sub-02_task-rest_bold.nii.gz").write_bytes(
        (raw / "sub-02/anat/sub-02_T1w.nii.gz").read_bytes()
    )
    report = Paired().grind(raw, installation=upper, sub="02")
    assert statuses(report) == {"sub-02": "done"}
