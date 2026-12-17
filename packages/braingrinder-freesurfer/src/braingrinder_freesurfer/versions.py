"""
The releases: one small class each.

Adding a release is adding a class here (its version and image) and to
`VERSIONS` and its `Literal`. What a release can do follows from its
version (`FreeSurfer.FEATURES`).
"""

from __future__ import annotations

from typing import Literal

from braingrinder import ImageRecipe

from braingrinder_freesurfer.tool import FreeSurfer, SynthStripRelease

__all__ = [
    "LATEST",
    "SYNTHSTRIP_LATEST",
    "SYNTHSTRIP_VERSIONS",
    "VERSIONS",
    "SynthStripVersion",
    "Version",
]


def _image(version: str) -> ImageRecipe:
    return ImageRecipe(f"freesurfer/freesurfer:{version}")


class FreeSurfer600(FreeSurfer):
    version = "6.0"
    image = _image(version)


class FreeSurfer711(FreeSurfer):
    version = "7.1.1"
    image = _image(version)


class FreeSurfer720(FreeSurfer):
    version = "7.2.0"
    image = _image(version)


class FreeSurfer730(FreeSurfer):
    version = "7.3.0"
    image = _image(version)


class FreeSurfer731(FreeSurfer):
    version = "7.3.1"
    image = _image(version)


class FreeSurfer732(FreeSurfer):
    version = "7.3.2"
    image = _image(version)


class FreeSurfer741(FreeSurfer):
    version = "7.4.1"
    image = _image(version)


class FreeSurfer800(FreeSurfer):
    version = "8.0.0"
    image = _image(version)


class FreeSurfer810(FreeSurfer):
    version = "8.1.0"
    image = _image(version)


class FreeSurfer820(FreeSurfer):
    version = "8.2.0"
    image = _image(version)


#: FreeSurfer releases (those with an image `freesurfer/freesurfer:<v>`)
VERSIONS: dict[str, type[FreeSurfer]] = {
    cls.version: cls
    for cls in (
        FreeSurfer600,
        FreeSurfer711,
        FreeSurfer720,
        FreeSurfer730,
        FreeSurfer731,
        FreeSurfer732,
        FreeSurfer741,
        FreeSurfer800,
        FreeSurfer810,
        FreeSurfer820,
    )
}
#: The release grinders use by default
LATEST = "8.2.0"
#: A FreeSurfer release, as an option (its choices in the help)
Version = Literal[
    "6.0",
    "7.1.1",
    "7.2.0",
    "7.3.0",
    "7.3.1",
    "7.3.2",
    "7.4.1",
    "8.0.0",
    "8.1.0",
    "8.2.0",
]


class SynthStrip18(SynthStripRelease):
    version = "1.8"
    image = ImageRecipe("freesurfer/synthstrip:1.8")


#: SynthStrip's own releases (checked: 1.8; earlier ones can be added)
SYNTHSTRIP_VERSIONS: dict[str, type[SynthStripRelease]] = {
    cls.version: cls for cls in (SynthStrip18,)
}
SYNTHSTRIP_LATEST = "1.8"
SynthStripVersion = Literal["1.8"]
