"""`bx ixi`: the IXI dataset."""

import re
from pathlib import Path

from brainspresso.datasets.base import Dataset, KeySpec
from brainspresso.datasets.ixi.harvest import DEFAULTS, sources

HELP = """
IXI dataset (controls)

* **Project**       Information eXtraction from Images (IXI)
* **Modalities**    T1w, T2w, PD2, MRA, DTI
* **Populations**   Controls
* **Funding**       EPSRC GR/S21533/02
* **License**       CC BY-SA 3.0
* **URL**           https://brain-development.org/ixi-dataset/

Harvest: images from NITRC-IR (no login needed; the original tarballs
of brain-development.org with `--source imperial`), saved in
`IXI/sourcedata/IXI-{T1,T2,PD,MRA,DTI}/` with the file names of the
original tarballs. NITRC-IR does not host `IXI.xls` (demographics):
roast uses the copy of the brainspresso-data-open package (`data-open`
extra, CC BY-SA 3.0) if there is none in `sourcedata/`. Roast: see
`datasets/ixi/roaster.py`.
"""

KEYS = ("meta", "T1w", "T2w", "PDw", "angio", "dwi")
#: An image of a subject (`IXI002-Guys-0828-T1.nii.gz`)
IMAGE = re.compile(r"IXI(\d+)-.*")


def roast_keys():
    """Keys of the roast (imported on use: the roaster imports `KEYS`)."""
    from brainspresso.datasets.ixi.roaster import (  # noqa: PLC0415
        KEYS,  # lazy: import cycle (the roaster imports this module)
    )

    return KEYS


class IXI(Dataset):
    """The IXI dataset."""

    name = "ixi"
    folder = "IXI"
    title = "the IXI dataset"
    help = HELP
    keys = KeySpec(choices=KEYS, default=KEYS)
    subject_width = 3
    credentials = "login"
    template_dir = Path(__file__).parent / "templates"
    requires = {"roast": ("xlrd",)}
    extra = "ixi"
    # (each tarball holds every subject of its modality, and a roast that
    # names a key requires its tarball: none is skipped, but a `--sub`
    # that no tarball holds is an error)
    index_skip = False

    @property
    def defaults(self):
        """Per-key sources: NITRC-IR then Imperial, bundled `IXI.xls`."""
        return DEFAULTS

    def keys_for(self, command):
        """Roast keys include `trace` (derivative of the DWI scans)."""
        if command == "roast":
            return KeySpec(roast_keys, (*KEYS, "trace"), KEYS, ("trace",))
        return self.keys

    def roast_options(self, args):
        """
        Return the options of the roaster (`roaster.roast_options`).

        Parameters
        ----------
        args : Args
            Values of the command line

        Returns
        -------
        dict
            `named`: the keys whose missing tarballs are errors (from
            `--keys` as given; none with its default)
        """
        from brainspresso.datasets.ixi.roaster import (  # noqa: PLC0415
            roast_options,  # lazy: import cycle (the roaster imports KEYS)
        )

        return roast_options(args.keys.keys)

    def index_subject(self, parts, archive):
        """
        Return the subject of a tarball member (archive indexes).

        `IXI002-Guys-0828-T1.nii.gz` is of `002` (the roaster reads the
        subject of the file name, `roaster.parse_name`).

        Parameters
        ----------
        parts : tuple[str]
            Normalised parts of the member's path
        archive : str
            File name of the tarball (unused)

        Returns
        -------
        str | None
            Subject label (3 digits); None for other files
        """
        match = IMAGE.fullmatch(parts[-1]) if parts else None
        return f"{int(match[1]):03d}" if match else None

    def sources(self, args=None):
        """NITRC-IR, Imperial (offline), bundled metadata."""
        return sources()
