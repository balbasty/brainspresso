"""
SynthStrip and SynthSeg: one image in, its outputs out.

Both run on each T1w image (one unit per image); both run from
FreeSurfer's images, and SynthStrip also from its own, smaller ones.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from braingrinder import BidsPath, Config, Grinder, Input, Output

from braingrinder_freesurfer.config import FreeSurferConfig
from braingrinder_freesurfer.grinder import IMAGE, FreeSurferGrinder
from braingrinder_freesurfer.versions import (
    SYNTHSTRIP_LATEST,
    SYNTHSTRIP_VERSIONS,
    VERSIONS,
    SynthStripVersion,
    Version,
)

__all__ = ["SynthSeg", "SynthSegConfig", "SynthStrip", "SynthStripConfig"]


# --- SynthStrip --------------------------------------------------------


class SynthStripConfig(Config):
    """Options of SynthStrip."""

    version: SynthStripVersion = SYNTHSTRIP_LATEST
    """SynthStrip release (its own image) that runs."""

    freesurfer: Version | None = None
    """Run FreeSurfer's copy of SynthStrip, of this release, instead."""

    border: float = 1
    """Mask border threshold, in mm."""

    no_csf: bool = False
    """Exclude CSF from the brain border."""

    threads: int = 1
    """CPU threads (left out by releases without the option)."""

    def __post_init__(self) -> None:
        """Check the releases."""
        if self.version not in SYNTHSTRIP_VERSIONS:
            raise ValueError(
                f"unknown SynthStrip release {self.version!r} "
                f"(releases: {', '.join(SYNTHSTRIP_VERSIONS)})"
            )
        if self.freesurfer is not None:
            release = VERSIONS.get(self.freesurfer)
            if release is None or not release.has("synthstrip"):
                raise ValueError(
                    f"FreeSurfer {self.freesurfer} has no SynthStrip "
                    "(it is in 7.3.0 and later)"
                )


class SynthStrip(Grinder):
    """Skull-strip each T1w image (SynthStrip)."""

    name = "synthstrip"
    version = "0.1.0"
    code_url = "https://surfer.nmr.mgh.harvard.edu/docs/synthstrip/"
    Config = SynthStripConfig
    level = IMAGE
    scope = {"suffix": "T1w"}

    class Inputs:
        image: BidsPath = Input(datatype="anat", suffix="T1w")

    class Outputs:
        brain: BidsPath = Output(like="image", desc="brain")
        mask: BidsPath = Output(like="image", desc="brain", suffix="mask")

    def __init__(self, config: Any = None, **options: Any) -> None:
        super().__init__(config, **options)
        if self.config.freesurfer is not None:
            self.tool = VERSIONS[self.config.freesurfer]()
        else:
            self.tool = SYNTHSTRIP_VERSIONS[self.config.version]()

    def folder(self) -> str:
        """Return `synthstrip-<release>` (`synthstrip-fs8.2.0`)."""
        if self.config.freesurfer is not None:
            return f"{self.name}-fs{self.config.freesurfer}"
        return f"{self.name}-{self.config.version}"

    def process(self, kitchen: Any, inputs: Any, outputs: Any) -> None:
        """Run `mri_synthstrip`."""
        c = self.config
        self.tool.synthstrip(
            inputs.image,
            out=outputs.brain,
            mask=outputs.mask,
            border=c.border,
            no_csf=c.no_csf,
            threads=c.threads,
        )


# --- SynthSeg ----------------------------------------------------------


class SynthSegConfig(FreeSurferConfig):
    """Options of SynthSeg."""

    parc: bool = False
    """Also parcellate the cortex."""

    robust: bool = False
    """Robust predictions (slower; for clinical data)."""

    fast: bool = False
    """Bypass some processing, for speed."""

    ct: bool = False
    """The images are CT scans (FreeSurfer 7.4.1 and later)."""

    keepgeom: bool = False
    """Keep the geometry of the input (FreeSurfer 8.0.0 and later)."""

    volumes: bool = True
    """Also write the volumes of the structures (a table)."""

    qc: bool = False
    """Also write quality scores (a table)."""


class SynthSeg(FreeSurferGrinder):
    """Segment each T1w image (SynthSeg)."""

    name = "synthseg"
    version = "0.1.0"
    code_url = "https://surfer.nmr.mgh.harvard.edu/fswiki/SynthSeg"
    Config = SynthSegConfig
    needs = "synthseg"
    level = IMAGE
    scope = {"suffix": "T1w"}

    class Inputs:
        image: BidsPath = Input(datatype="anat", suffix="T1w")

    class Outputs:
        dseg: BidsPath = Output(
            like="image", desc="synthseg", suffix="dseg", extension=".nii.gz"
        )
        volumes: BidsPath | None = Output(
            like="image",
            desc="synthseg",
            suffix="volumes",
            extension=".tsv",
            when="volumes",
        )
        qc: BidsPath | None = Output(
            like="image",
            desc="synthseg",
            suffix="qc",
            extension=".tsv",
            when="qc",
        )

    def __init__(self, config: Any = None, **options: Any) -> None:
        super().__init__(config, **options)
        for option, feature in (
            ("ct", "synthseg-ct"),
            ("keepgeom", "synthseg-keepgeom"),
        ):
            if getattr(self.config, option) and not self.tool.has(feature):
                raise ValueError(
                    f"--{option} needs FreeSurfer "
                    f"{self.tool.FEATURES[feature]} or later, not "
                    f"{self.config.version}"
                )

    def process(self, kitchen: Any, inputs: Any, outputs: Any) -> None:
        """Run `mri_synthseg` (tables written as `.csv`)."""
        c = self.config
        self.tool.synthseg(
            inputs.image,
            outputs.dseg,
            vol=_csv(outputs.volumes),
            qc=_csv(outputs.qc),
            parc=c.parc,
            robust=c.robust,
            fast=c.fast,
            ct=c.ct,
            keepgeom=c.keepgeom,
            threads=c.threads,
        )

    def pickup(self, inputs: Any, outputs: Any) -> dict[str, Path]:
        """SynthSeg writes its tables as `.csv` (served as `.tsv`)."""
        made = dict(super().pickup(inputs, outputs))
        for name in ("volumes", "qc"):
            if made.get(name) is not None:
                made[name] = _csv(made[name])
        return made


def _csv(path: Path | None) -> Path | None:
    """Return the `.csv` sibling of a `.tsv` path."""
    return None if path is None else path.with_suffix(".csv")
