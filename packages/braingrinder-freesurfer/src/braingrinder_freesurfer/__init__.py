"""
Grinders of FreeSurfer.

* `ReconAll`: recon-all, one session at a time;
* `Samseg`: SAMSEG, one or several contrasts;
* `SynthStrip`, `SynthSeg`: one image in, its outputs out;
* `FreeSurfer` and its releases (`VERSIONS`), `SynthStripRelease` and its
  releases (`SYNTHSTRIP_VERSIONS`): the tools.

The longitudinal stream of recon-all is to come.
"""

from braingrinder_freesurfer.config import FreeSurferConfig
from braingrinder_freesurfer.grinder import IMAGE, FreeSurferGrinder
from braingrinder_freesurfer.recon import ReconAll, ReconAllConfig
from braingrinder_freesurfer.samseg import Samseg, SamsegConfig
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
    "IMAGE",
    "LATEST",
    "SYNTHSTRIP_LATEST",
    "SYNTHSTRIP_VERSIONS",
    "VERSIONS",
    "FreeSurfer",
    "FreeSurferConfig",
    "FreeSurferGrinder",
    "ReconAll",
    "ReconAllConfig",
    "Samseg",
    "SamsegConfig",
    "SynthSeg",
    "SynthSegConfig",
    "SynthStrip",
    "SynthStripConfig",
    "SynthStripRelease",
]
