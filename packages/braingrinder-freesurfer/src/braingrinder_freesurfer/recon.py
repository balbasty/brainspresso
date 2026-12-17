"""recon-all: FreeSurfer's cortical reconstruction, one session at a time."""
from __future__ import annotations

from typing import Any

from braingrinder import (
    SESSION,
    BidsPath,
    Blocked,
    Claim,
    Input,
    Output,
    Resources,
)

from braingrinder_freesurfer.config import FreeSurferConfig
from braingrinder_freesurfer.grinder import FreeSurferGrinder

__all__ = ["ReconAll", "ReconAllConfig"]


class ReconAllConfig(FreeSurferConfig):
    """Options of recon-all."""

    t2pial: bool = False
    """Refine the pial surface with the session's T2w image."""

    flairpial: bool = False
    """Refine the pial surface with the session's FLAIR image."""


class ReconAll(FreeSurferGrinder):
    """Reconstruct the cortex of each session (recon-all -all)."""

    name = "freesurfer"
    version = "0.1.0"
    code_url = "https://surfer.nmr.mgh.harvard.edu/fswiki/recon-all"
    Config = ReconAllConfig
    needs = "recon-all"
    level = SESSION
    scope = {"datatype": "anat", "suffix": "T1w"}
    resources = Resources(cpus=1, mem="8G", time="24:00:00")

    class Inputs:
        # every T1w of the session: recon-all averages them
        t1w: list[BidsPath] = Input(datatype="anat", suffix="T1w")
        t2w: list[BidsPath] | None = Input(datatype="anat", suffix="T2w")
        flair: list[BidsPath] | None = Input(datatype="anat",
                                             suffix="FLAIR")

    class Outputs:
        # the FreeSurfer subject: sub-01_ses-1/ (sub-01/ without session)
        subject: Claim = Output(path="{prefix}/", claim=True)

    def inputs(self, unit: Any) -> Any:  # noqa: ANN401
        """Select the images; a T2w or FLAIR asked for must be one."""
        inputs = super().inputs(unit)
        for option, field, what in (("t2pial", "t2w", "T2w"),
                                    ("flairpial", "flair", "FLAIR")):
            found = getattr(inputs, field) or []
            if getattr(self.config, option) and len(found) != 1:
                raise Blocked(
                    f"--{option} needs one {what} in {unit.label}, "
                    f"not {len(found)}"
                )
        return inputs

    def process(self, kitchen: Any, inputs: Any, outputs: Any) -> None:  # noqa: ANN401
        """Run `recon-all -all` (subjects in the kitchen's out/)."""
        c = self.config
        args: list = [a for image in inputs.t1w for a in ("-i", image)]
        if c.t2pial:
            args += ["-T2", inputs.t2w[0], "-T2pial"]
        if c.flairpial:
            args += ["-FLAIR", inputs.flair[0], "-FLAIRpial"]
        self.tool.recon_all(outputs.subject.name, *args, "-all",
                            threads=c.threads)
