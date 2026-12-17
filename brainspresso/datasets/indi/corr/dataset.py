"""`bx corr`: Consortium for Reliability and Reproducibility."""

from pathlib import Path

from brainspresso.datasets.base import Dataset, KeySpec
from brainspresso.datasets.indi.corr.harvest import (
    DEFAULTS,
    LABELS,
    sources,
)
from brainspresso.datasets.indi.corr.roaster import KEYS as ROAST_ALIASES
from brainspresso.datasets.indi.corr.roaster import roast_corr

HELP = """
CoRR dataset (controls)

* **Project**       Consortium for Reliability and Reproducibility (CoRR)
* **Modalities**    T1w, rest, DWI, CBF, ASL
* **Populations**   Controls
* **URL**           https://fcon_1000.projects.nitrc.org/indi/CoRR/html/index.html
"""  # noqa: E501

KEYS = ("raw", "meta")
SITES = (
    "BMB",
    "BNU",
    "DC",
    "HNU",
    "IACAS",
    "IBA",
    "IPCAS",
    "JHNU",
    "LMU",
    "MPG",
    "MRN",
    "NKI",
    "NYU",
    "SWU",
    "UM",
    "UPSM",
    "Utah",
    "UWM",
    "XHCUMS",
)


class CoRR(Dataset):
    """CoRR: s3://fcp-indi, else NITRC tarballs (login)."""

    name = "corr"
    folder = "CoRR"
    indi_category = "retro"
    title = "CoRR"
    help = HELP
    keys = KeySpec(None, KEYS, KEYS)
    subject_width = 0  # host `0003001` <-> BIDS `3001`
    site_names = SITES
    credentials = "login"
    template_dir = Path(__file__).parent / "templates"
    roaster = staticmethod(roast_corr)

    def keys_for(self, command):
        """Roast keys: those of the roaster."""
        if command == "roast":
            return KeySpec(ROAST_ALIASES)
        return self.keys

    @property
    def defaults(self):
        """s3, then nitrc."""
        return DEFAULTS

    def index_subject(self, parts, archive):
        """
        Subject of a tarball member.

        The first folder named by a number, among the first two
        (`0003001/session_1/...`, `<Site>_<n>/0003001/...`: `0003001` is
        `3001`, as in the bucket); else, the one subject that the name
        of the tarball gives (`Utah_2_0026017_part1.tar.gz` holds
        `session_6/rest_10/rest.nii`, of `0026017`; not a range
        `BMB_1_0003001_0003042`).
        """
        for part in parts[:2][: len(parts) - 1]:
            label = LABELS.to_bids(part)
            if label is not None:
                return label
        stem = archive.split(".", 1)[0]
        ids = [t for t in stem.split("_") if len(t) >= 5 and t.isdigit()]
        return LABELS.to_bids(ids[0]) if len(ids) == 1 else None

    def sources(self, args=None):
        """s3://fcp-indi, NITRC tarballs."""
        return sources()
