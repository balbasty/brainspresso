"""SAMSEG: whole-brain segmentation of one or several contrasts."""
from __future__ import annotations

from pathlib import Path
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

__all__ = ["CONTRASTS", "Samseg", "SamsegConfig"]

#: The contrasts SAMSEG can use, by input field
CONTRASTS = {"T1w": "t1w", "T2w": "t2w", "FLAIR": "flair"}


class SamsegConfig(FreeSurferConfig):
    """Options of SAMSEG."""

    contrasts: tuple[str, ...] = ("T1w",)
    """Contrasts segmented together (T1w, T2w, FLAIR): one image each."""

    lesion: bool = False
    """Also segment white matter lesions."""

    pallidum_separate: bool = False
    """Segment the pallidum as its own structure."""

    save_posteriors: bool = False
    """Also write the posteriors of every structure."""

    save_warp: bool = False
    """Also write the warp to the atlas."""

    def __post_init__(self) -> None:
        """Check the release and the contrasts."""
        super().__post_init__()
        unknown = sorted(set(self.contrasts) - set(CONTRASTS))
        if unknown or not self.contrasts:
            raise ValueError(
                f"--contrasts are among {', '.join(CONTRASTS)}, "
                f"not {self.contrasts!r}"
            )


class Samseg(FreeSurferGrinder):
    """Segment each session with SAMSEG (one image per contrast)."""

    name = "samseg"
    version = "0.1.0"
    code_url = "https://surfer.nmr.mgh.harvard.edu/fswiki/Samseg"
    Config = SamsegConfig
    needs = "samseg"
    level = SESSION
    scope = {"datatype": "anat", "suffix": list(CONTRASTS)}
    resources = Resources(cpus=1, mem="8G", time="2:00:00")

    class Inputs:
        t1w: list[BidsPath] | None = Input(datatype="anat", suffix="T1w")
        t2w: list[BidsPath] | None = Input(datatype="anat", suffix="T2w")
        flair: list[BidsPath] | None = Input(datatype="anat",
                                             suffix="FLAIR")

    class Outputs:
        # what run_samseg writes (seg.mgz, samseg.stats...), apart from
        # the BIDS folders: sourcedata/samseg/sub-01_ses-1/
        folder: Claim = Output(path="sourcedata/samseg/{prefix}/",
                               claim=True)
        # its segmentation, as BIDS: named after the first contrast
        dseg: BidsPath = Output(path="{prefix}_desc-samseg_dseg.nii.gz")

    def inputs(self, unit: Any) -> Any:  # noqa: ANN401
        """Select one image of each contrast asked for."""
        inputs = super().inputs(unit)
        for contrast in self.config.contrasts:
            found = getattr(inputs, CONTRASTS[contrast]) or []
            if len(found) != 1:
                raise Blocked(
                    f"samseg needs one {contrast} in {unit.label}, "
                    f"not {len(found)}"
                )
        return inputs

    def _images(self, inputs: Any) -> list:  # noqa: ANN401
        return [getattr(inputs, CONTRASTS[c])[0]
                for c in self.config.contrasts]

    def outputs(self, derivative: Any, inputs: Any, unit: Any) -> Any:  # noqa: ANN401
        """Name the segmentation after the first contrast's image."""
        outputs = super().outputs(derivative, inputs, unit)
        first = self._images(inputs)[0]
        dseg = first.derive(derivative, desc="samseg", suffix="dseg",
                            extension=".nii.gz")
        return type(outputs)(folder=outputs.folder, dseg=dseg)

    def process(self, kitchen: Any, inputs: Any, outputs: Any) -> None:  # noqa: ANN401
        """Run `run_samseg` into the subject's folder."""
        c = self.config
        self.tool.samseg(
            self._images(inputs), outputs.folder, threads=c.threads,
            lesion=c.lesion, pallidum_separate=c.pallidum_separate,
            save_posteriors=c.save_posteriors, save_warp=c.save_warp,
        )

    def pickup(self, inputs: Any, outputs: Any) -> dict[str, Path]:  # noqa: ANN401
        """The segmentation is the folder's `seg.mgz` (served as NIfTI)."""
        return {"folder": outputs.folder,
                "dseg": Path(outputs.folder) / "seg.mgz"}
