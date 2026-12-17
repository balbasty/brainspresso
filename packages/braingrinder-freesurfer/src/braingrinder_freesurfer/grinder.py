"""The base of FreeSurfer grinders: one release, chosen by an option."""
from __future__ import annotations

from typing import Any, ClassVar

from braingrinder import Grinder

from braingrinder_freesurfer.versions import VERSIONS

__all__ = ["IMAGE", "FreeSurferGrinder"]

#: One unit per image: the entities that tell two images of a session apart
IMAGE = ("sub", "ses", "acq", "ce", "rec", "run", "echo", "part")


class FreeSurferGrinder(Grinder):
    """
    A grinder that runs one FreeSurfer release.

    Its `Config` has a `version` (`FreeSurferConfig`); its tool is that
    release's, and its derivative folder is named after it
    (`synthseg-8.2.0`), so that outputs of two releases never mix.

    Attributes
    ----------
    needs : str | None
        The feature the grinder needs (`"synthseg"`): a release without
        it is refused when the grinder is made
    """

    needs: ClassVar[str | None] = None

    def __init__(self, config: Any = None, **options: Any) -> None:  # noqa: ANN401
        super().__init__(config, **options)
        release = VERSIONS[self.config.version]
        if self.needs and not release.has(self.needs):
            raise ValueError(
                f"{self.name} needs FreeSurfer "
                f"{release.FEATURES[self.needs]} or later, not "
                f"{release.version}"
            )
        self.tool = release()

    def folder(self) -> str:
        """Return `<name>-<FreeSurfer release>`."""
        return f"{self.name}-{self.config.version}"
