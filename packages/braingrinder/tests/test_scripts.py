"""Scripts shipped with a grinder, run as commands of its tool."""
from __future__ import annotations

import sys
from pathlib import Path

from braingrinder import (
    BidsPath,
    Config,
    Grinder,
    Host,
    Input,
    Installation,
    Output,
    Script,
    Tool,
    command,
)

from .conftest import SCRIPT, gunzipped

SCRIPTS = Path(__file__).with_name("scripts")


class Exclaim(Tool):
    """exclaim.py, shipped with the grinder; reads and writes .nii."""

    scripts = {"exclaim": SCRIPTS / "exclaim.py"}
    reads = (".nii",)
    writes = ".nii"

    @command("exclaim")
    def run(self, src, dst, times):
        return [src, dst, "--times", times]


class ExclaimConfig(Config):
    times: int = 2
    """How many exclamation marks."""


class Loud(Grinder):
    """Upper-case each T1w, with exclamation marks."""

    name = "loud"
    version = "0.1.0"
    Config = ExclaimConfig
    tool = Exclaim()

    class Inputs:
        t1w: BidsPath = Input(datatype="anat", suffix="T1w")

    class Outputs:
        loud: BidsPath = Output(like="t1w", desc="loud")

    def process(self, kitchen, inputs, outputs):
        self.tool.run(inputs.t1w, outputs.loud, self.config.times)


#: An environment with a Python: what `python` is there
PYTHON = Installation(Host(), {"python": (sys.executable,)})


def test_a_script_runs_with_its_interpreter(raw):
    report = Loud(times=3).grind(raw, installation=PYTHON, sub="02")
    assert [r.status for r in report.results] == ["done"]
    out = raw / "derivatives/loud/sub-02/anat/sub-02_desc-loud_T1w.nii.gz"
    assert gunzipped(out) == "HELLO 02!!!"


def test_the_users_own_install_of_the_command_wins(raw):
    # upper.py takes SRC DST too, but writes no "!" (and ignores --times)
    own = Installation(Host(), {
        "python": (sys.executable,),
        "exclaim": (sys.executable, str(SCRIPT)),
    })

    class Plain(Exclaim):
        @command("exclaim")
        def run(self, src, dst, times):
            return [src, dst]

    class Quiet(Loud):
        name = "quiet"
        tool = Plain()

    report = Quiet().grind(raw, installation=own, sub="02")
    assert [r.status for r in report.results] == ["done"]
    out = raw / "derivatives/quiet/sub-02/anat/sub-02_desc-loud_T1w.nii.gz"
    assert gunzipped(out) == "HELLO 02"


def test_scripts_are_commands_and_need_their_interpreter(tmp_path,
                                                         monkeypatch):
    assert set(Exclaim.declared()) == {"exclaim", "python"}
    assert Exclaim.shipped()["exclaim"].runner == "python"
    monkeypatch.setenv("PATH", str(tmp_path))
    assert Exclaim().find() is None            # no python on PATH
    python = tmp_path / "python"
    python.write_text("#!/bin/sh\n")
    python.chmod(0o755)
    assert Exclaim().find() is not None        # the script is not looked for


def test_interpreters():
    assert Script(Path("a.sh")).runner == "bash"
    assert Script(Path("a.R")).runner == "Rscript"
    assert Script(Path("a")).runner is None
    assert Script(Path("a.py"), interpreter="python3").runner == "python3"


def test_a_script_without_interpreter_runs_itself(raw, tmp_path):
    script = tmp_path / "exclaim"
    script.write_text(
        f"#!{sys.executable}\n" + (SCRIPTS / "exclaim.py").read_text()
    )

    class Itself(Exclaim):
        scripts = {"exclaim": Script(script)}

    class Direct(Loud):
        name = "direct"
        tool = Itself()

    assert Itself.declared() == ("exclaim",)
    report = Direct().grind(raw, installation=Installation(Host()),
                            sub="02")
    assert [r.status for r in report.results] == ["done"]
