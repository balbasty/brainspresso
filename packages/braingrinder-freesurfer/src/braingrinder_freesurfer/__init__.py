"""
Grinders of FreeSurfer.

* `SynthStrip`, `SynthSeg`: one image in, its outputs out;
* `FreeSurfer` and its releases (`VERSIONS`), `SynthStripRelease` and its
  releases (`SYNTHSTRIP_VERSIONS`): the tools.

recon-all (cross-sectional, longitudinal) and SAMSEG are to come.
"""
from braingrinder_freesurfer.config import FreeSurferConfig
from braingrinder_freesurfer.grinder import IMAGE, FreeSurferGrinder
from braingrinder_freesurfer.synth import (
    SynthSeg,
    SynthSegConfig,
    SynthStrip,
    SynthStripConfig,
)
from braingrinder_freesurfer.tool import FreeSurfer, SynthStripRelease
from braingrinder_freesurfer.versions import (
    LATEST,
    SYNTHSTRIP_LATEST,
    SYNTHSTRIP_VERSIONS,
    VERSIONS,
)

__all__ = [
    "IMAGE", "LATEST", "SYNTHSTRIP_LATEST", "SYNTHSTRIP_VERSIONS",
    "VERSIONS", "FreeSurfer", "FreeSurferConfig", "FreeSurferGrinder",
    "SynthSeg", "SynthSegConfig", "SynthStrip", "SynthStripConfig",
    "SynthStripRelease",
]
