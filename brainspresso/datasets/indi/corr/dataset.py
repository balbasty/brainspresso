"""`bx corr`: Consortium for Reliability and Reproducibility."""
from brainspresso.datasets.base import Dataset, KeySpec
from brainspresso.datasets.indi.corr.harvest import (
    DEFAULTS,
    LABELS,
    sources,
)

HELP = """
CoRR dataset (controls)

* **Project**       Consortium for Reliability and Reproducibility (CoRR)
* **Modalities**    T1w, rest, DWI, CBF, ASL
* **Populations**   Controls
* **URL**           https://fcon_1000.projects.nitrc.org/indi/CoRR/html/index.html
"""  # noqa: E501

KEYS = ("raw", "meta")
SITES = (
    'BMB', 'BNU', 'DC', 'HNU', 'IACAS', 'IBA', 'IPCAS', 'JHNU', 'LMU', 'MPG',
    'MRN', 'NKI', 'NYU', 'SWU', 'UM', 'UPSM', 'Utah', 'UWM', 'XHCUMS',
)


class CoRR(Dataset):
    """CoRR: s3://fcp-indi, else NITRC tarballs (login)."""

    name = "corr"
    folder = "CoRR"
    indi_category = "retro"
    title = "CoRR"
    help = HELP
    keys = KeySpec(None, KEYS, KEYS)
    subject_width = 0           # host `0003001` <-> BIDS `3001`
    site_names = SITES
    credentials = "login"

    @property
    def defaults(self):
        """s3, then nitrc."""
        return DEFAULTS

    def index_subject(self, parts):
        """
        Subject of a tarball member (`<Site>_<n>/<id>/session_<n>/...`).

        The first folder named by a number, among the first two
        (`0003001` is `3001`, as in the bucket).
        """
        for part in parts[:2][:len(parts) - 1]:
            label = LABELS.to_bids(part)
            if label is not None:
                return label
        return None

    def sources(self, args=None):
        """s3://fcp-indi, NITRC tarballs."""
        return sources()
