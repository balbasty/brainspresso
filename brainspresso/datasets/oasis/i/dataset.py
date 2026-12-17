"""`bx oasis1`: OASIS-1 (cross-sectional, adult lifespan, dementia)."""

import re
from pathlib import Path
from typing import Annotated

from cyclopts import Parameter

from brainspresso.datasets.base import Dataset, KeySpec
from brainspresso.datasets.oasis.i.harvest import WUSTL
from brainspresso.datasets.oasis.i.roaster import KEYS as ROAST_ALIASES
from brainspresso.datasets.oasis.i.roaster import ROAST_KEYS, check_discs
from brainspresso.datasets.options import OptionGroup, option_group

HELP = """
OASIS-1 dataset (adult lifespan, dementia)

* **Project**       Open Access Series of Imaging Studies (OASIS)
* **Subproject**    Cross-sectional data across the adult lifespan (OASIS-1)
* **Modalities**    T1w
* **Populations**   Controls, Dementia
* **Funding**       NIH: P50 AG05681, P01 AG03991, P01 AG026276,
                    R01 AG021910, P20 MH071616, U24 RR021382
* **Reference**     https://doi.org/10.1162/jocn.2007.19.9.1498
* **URL**           https://sites.wustl.edu/oasisbrains/home/oasis-1/
"""  # noqa: E501

KEYS = ("raw", "fs", "meta", "reliability", "facts")
DISCS = tuple(range(1, 13))
#: A folder or file of a subject in a disc (`OAS1_0001_MR1[_mpr-1...]`)
SUBJECT = re.compile(r"OAS1_(\d+)_MR\d+(?:_.*)?")


@option_group("OASIS-1", 50)
class DiscOptions(OptionGroup):
    """
    `--discs`.

    Attributes
    ----------
    discs : tuple[int, ...]
        Discs to harvest or roast (empty: all)
    """

    discs: Annotated[
        tuple[int, ...],
        Parameter(
            help="Only these discs (1 to 12; default: all). A named disc "
            "that is not in sourcedata/ is an error for roast, other "
            "missing discs are skipped",
            consume_multiple=True,
        ),
    ] = ()

    def source_options(self, dataset):
        """
        Return the options of the sources.

        Parameters
        ----------
        dataset : Dataset
            The dataset

        Returns
        -------
        dict
            `{"discs": frozenset, "named_discs": frozenset}` (empty
            `--discs`: all, none named)
        """
        return {
            "discs": frozenset(self.discs or DISCS),
            "named_discs": frozenset(self.discs),
        }


class OASIS1(Dataset):
    """OASIS-1, from download.nrg.wustl.edu (no login)."""

    name = "oasis1"
    folder = "OASIS-1"
    title = "OASIS-1"
    help = HELP
    keys = KeySpec(None, KEYS, KEYS)
    subject_width = 4
    harvest_subjects = False
    template_dir = Path(__file__).parent / "templates"
    requires = {"roast": ("openpyxl",)}
    extra = "oasis1"

    def keys_for(self, command):
        """
        Return the keys of a command.

        Parameters
        ----------
        command : str
            Name of the command

        Returns
        -------
        KeySpec
            Those of the roaster for `roast`, else those of the sources
        """
        if command == "roast":
            return KeySpec(ROAST_ALIASES, ROAST_KEYS, ROAST_KEYS)
        return self.keys

    def options(self, command):
        """
        Return the extra option groups of a command.

        Parameters
        ----------
        command : str
            Name of the command

        Returns
        -------
        dict
            `--discs` (harvest, roast)
        """
        return (
            {"discs": DiscOptions} if command in ("harvest", "roast") else {}
        )

    def sources(self, args=None):
        """
        Return the sources of the dataset.

        Parameters
        ----------
        args : Args, optional
            Values of the command line (unused)

        Returns
        -------
        dict[str, Source]
            The WUSTL discs and spreadsheets
        """
        return {"wustl": WUSTL()}

    def index_subject(self, parts, archive):
        """
        Return the subject of a disc member (archive indexes).

        `disc1/OAS1_0001_MR1/RAW/OAS1_0001_MR1_mpr-1_anon.img` (image
        discs) and `disc1/OAS1_0001_MR1/mri/aseg.mgz` (FreeSurfer
        discs) are of `0001`: the subject of the file name if it names
        one (the roaster reads the subject of a raw scan there), else
        that of the nearest folder; every session (`MR2` are repeats,
        not converted, but of the same subject).

        Parameters
        ----------
        parts : tuple[str]
            Normalised parts of the member's path
        archive : str
            File name of the disc (unused)

        Returns
        -------
        str | None
            Subject label (4 digits); None for other files
        """
        for part in reversed(parts):
            match = SUBJECT.fullmatch(part)
            if match:
                return f"{int(match[1]):04d}"
        return None

    def index_needs(self, parts, archive, wants):
        """
        No member of no subject is needed (archive indexes).

        The roaster reads the members of subject folders only (raw
        scans, processed images, FreeSurfer trees); the tables and the
        fact sheet are files of their own: a disc of no selected
        subject is not downloaded. (A FreeSurfer disc may list the
        image disc of the same number for the runs of its subjects:
        only those of its subjects, which make that disc kept too.)
        """
        return False

    def roast_options(self, args):
        """
        Return the options of the roaster.

        Parameters
        ----------
        args : Args
            Values of the command line

        Returns
        -------
        dict
            `{"discs": [...]}` when `--discs` is given (a missing named
            disc is then an error), else `{}` (every disc; missing ones
            are skipped with a warning)
        """
        discs = args.extra("discs", "discs", ())
        return {"discs": sorted(set(discs))} if discs else {}

    def check(self, command, args):
        """
        Check the options of a command (also `--discs`: 1 to 12).

        Parameters
        ----------
        command : str
            Name of the command
        args : Args
            Values of the command line

        Raises
        ------
        UsageError
            If an option value cannot be used
        """
        super().check(command, args)
        check_discs(args.extra("discs", "discs", ()))
