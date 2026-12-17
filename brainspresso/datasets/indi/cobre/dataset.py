"""`bx cobre`: COBRE (schizophrenia)."""

from pathlib import Path

from brainspresso.datasets.base import Dataset, KeySpec
from brainspresso.datasets.indi.cobre.harvest import sources
from brainspresso.datasets.indi.cobre.roaster import KEYS as ROAST_ALIASES
from brainspresso.datasets.indi.cobre.roaster import (
    parse_member,
    participant_label,
)

HELP = """
COBRE dataset (schizophrenia)

* **Project**       Center for Biomedical Research Excellence (COBRE)
* **Modalities**    T1w, rest
* **Populations**   Controls, Schizophrenia
* **License**       CC BY-NC
* **Funding**       NIH 1P20 RR021938-01A2
* **URL**           https://fcon_1000.projects.nitrc.org/indi/retro/cobre.html
"""  # noqa: E501

KEYS = ("raw", "meta")
ROAST_KEYS = ("meta", "T1w", "func")


class COBRE(Dataset):
    """COBRE, from NITRC (login required)."""

    name = "cobre"
    folder = "COBRE"
    indi_category = "retro"
    title = "COBRE"
    help = HELP
    keys = KeySpec(None, KEYS, KEYS)
    subject_width = 7
    harvest_subjects = False
    credentials = "login"
    download = {"on_error": "raise"}
    template_dir = Path(__file__).parent / "templates"

    def keys_for(self, command):
        """Roast keys: those of the roaster."""
        if command == "roast":
            return KeySpec(ROAST_ALIASES, ROAST_KEYS, ROAST_KEYS)
        return self.keys

    def index_subject(self, parts, archive):
        """Subject of a tarball member (`COBRE/<id>/session_1/...`)."""
        if len(parts) < 3 or not parts[1].isdigit():
            return None
        return participant_label(parts[1])

    def index_needs(self, parts, archive, wants):
        """
        Whether the roaster reads a member of no subject (archive indexes).

        The roaster reads the scans that `roaster.parse_member` names
        (`COBRE/<id>/session_1/<scan>_1/<scan>.nii.gz`), the tables are
        files of their own: a member that it reads keeps the tarball
        (one whose folder is not a number has no subject in the index),
        the others (a README) do not.
        """
        return parse_member("/".join(parts)) is not None

    def sources(self, args=None):
        """NITRC files (roasted by `roaster.roast_cobre`)."""
        return sources()

    def describe(self, command):
        """Roast: how the participants table is trimmed."""
        if command == "roast":
            return (
                "Convert the source data of COBRE to BIDS.\n\n"
                "`participants.tsv` lists the subjects whose folder is on "
                "disk (all of them are in the pristine copy, "
                "`.brainspresso/orig/`): a roast of `--keys meta` alone, "
                "before any image, writes its header only."
            )
        return super().describe(command)
