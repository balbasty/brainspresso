"""Options every FreeSurfer grinder has."""

from __future__ import annotations

from braingrinder import Config

from braingrinder_freesurfer.versions import LATEST, VERSIONS, Version

__all__ = ["FreeSurferConfig"]


class FreeSurferConfig(Config):
    """Options every FreeSurfer grinder has."""

    version: Version = LATEST
    """FreeSurfer release that runs (its image, or the host's install)."""

    threads: int = 1
    """CPU threads."""

    def __post_init__(self) -> None:
        """Check the release."""
        if self.version not in VERSIONS:
            raise ValueError(
                f"unknown FreeSurfer release {self.version!r} "
                f"(releases: {', '.join(VERSIONS)})"
            )
