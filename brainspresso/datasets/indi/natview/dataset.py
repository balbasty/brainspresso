"""
Naturalistic viewing: simultaneous EEG-fMRI (NATVIEW): `bx natview`.

The BrainVision headers and markers of the bucket are dropped: their
`.eeg` is not there (the EEGLAB `.set` holds the data).

Curated files and fill-in sidecar templates, if any: `templates/` next
to this module (`Project.template_dir`).
"""

from __future__ import annotations

from logging import getLogger

from brainspresso.datasets.indi.dataset import project_dataset
from brainspresso.datasets.indi.engine import Project, Site

lg = getLogger(__name__)


class NATVIEW(Project):
    name = "natview"
    folder = "NATVIEW"
    category = "retro"
    title = "Naturalistic viewing: simultaneous EEG-fMRI (NATVIEW)"
    help = """
Naturalistic viewing: an open-access dataset using simultaneous EEG-fMRI

* **Modalities**    T1w, movie/task/rest fMRI with simultaneous EEG,
                    eye tracking, physiology; 2 sessions
* **Populations**   22 healthy adults
* **Host**          s3://fcp-indi (INDI), no login needed
"""
    license = "CC BY 4.0"
    sites = (Site("", "NATVIEW_EEGFMRI/raw_data"),)
    # nycq and last_night_sleep have one row per session, which BIDS
    # phenotype files do not allow: they go to sourcedata/phenotype
    phenotype = ("psqi",)

    def remap(self, items):
        mapped = list(super().remap(items))
        paths = {path for path, _ in mapped}
        for path, it in mapped:
            name = path.rsplit("/", 1)[-1]
            # The bucket has the EEGLAB `.set` of each recording, and a
            # BrainVision header and markers without their `.eeg`: a
            # BrainVision recording without data is dropped
            stem, dot, ext = path.rpartition(".")
            if dot and ext in ("vhdr", "vmrk") and f"{stem}.eeg" not in paths:
                lg.debug(f"natview: {path} dropped (no {stem}.eeg)")
                continue
            # (`nycq.json` parses as a top-level sidecar: at the root)
            if path in (name, f"sourcedata/{name}") and name.split(".")[0] in (
                "nycq",
                "last_night_sleep",
            ):
                path = f"sourcedata/phenotype/{name}"
            yield path, it


#: catalog entry (`bx natview`)
dataset = project_dataset(NATVIEW)
