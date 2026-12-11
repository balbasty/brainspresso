"""`bx gsp`: Brain Genomics Superstruct Project."""
from pathlib import Path

from brainspresso.datasets.base import Dataset, KeySpec
from brainspresso.datasets.gsp.harvest import sources
from brainspresso.datasets.gsp.roaster import KEYS as ROAST_ALIASES

HELP = """
GSP dataset (controls, genomics)

* **Project**       Brain Genomics Superstruct Project
* **Modalities**    T1w, rest
* **Populations**   Controls (healthy young adults, 18-35)
* **License**       GSP Open Access Data Use Terms
* **URL**           https://doi.org/10.7910/DVN/25833
"""  # noqa: E501

KEYS = ("raw", "meta")


class GSP(Dataset):
    """GSP, from Harvard Dataverse (token required)."""

    name = "gsp"
    folder = "GSP"
    title = "GSP"
    help = HELP
    keys = KeySpec(None, KEYS, KEYS)
    subject_width = 4
    has_sessions = True         # (roast; harvest: the parts hold all)
    harvest_subjects = False
    credentials = "token"
    harvest_jobs = 1
    template_dir = Path(__file__).parent / "templates"

    def keys_for(self, command):
        """Roast keys: those of the roaster."""
        if command == "roast":
            return KeySpec(ROAST_ALIASES)
        return self.keys

    def sources(self, args=None):
        """Harvard Dataverse (roasted by `roaster.roast_gsp`)."""
        return sources()

    def describe(self, command):
        """Roast: sessions and tables."""
        if command == "roast":
            return (
                "Convert the source data of GSP to BIDS.\n\n"
                "`ses-1` is the scan of the main release (every subject), "
                "`ses-2` the retest scan of the 69 test-retest subjects. "
                "The tables are trimmed to the subjects and sessions on "
                "disk (all of them are in the pristine copies, "
                "`.brainspresso/orig/`)."
            )
        return super().describe(command)
