"""
The FreeSurfer tools: what every version shares.

`FreeSurfer` is the tool of FreeSurfer releases; `versions.py` has one
small class per release (its version and image). `SynthStripRelease` is
the tool of SynthStrip's own releases (its standalone images). Commands
shared by both (`mri_synthstrip`) are helpers of a mixin, so their
arguments are built in one place.

A command or an option that a release does not have is a **feature** with
the version it appeared in (`FEATURES`): `has(feature)` tells, helpers
leave out what a release lacks, and grinders refuse an option it cannot
honour.
"""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any, ClassVar

from braingrinder import Host, Installation, Tool, ToolError, command
from braingrinder.tools import license_files

__all__ = ["FreeSurfer", "SynthStripRelease", "Versioned", "parse_version"]

#: Where to get FreeSurfer's licence
REGISTRATION = "https://surfer.nmr.mgh.harvard.edu/registration.html"


def parse_version(version: str) -> tuple[int, ...]:
    """Return a version as numbers: `"7.4.1"` -> `(7, 4, 1)`."""
    return tuple(int(part) for part in re.findall(r"\d+", version))


class Versioned(Tool):
    """
    A tool whose subclasses are its releases.

    Attributes
    ----------
    version : str
        The release (set by each subclass); also its `requires`
    FEATURES : dict[str, str]
        The release each feature appeared in
    """

    version: ClassVar[str] = ""
    FEATURES: ClassVar[dict[str, str]] = {}
    #: Commands that need a feature, by command
    COMMAND_FEATURES: ClassVar[dict[str, str]] = {}

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        if cls.__dict__.get("version"):
            cls.requires = cls.version
            if "name" not in cls.__dict__ or cls.name == cls.__name__.lower():
                cls.name = cls.__mro__[1].name  # a release: its family's

    @classmethod
    def has(cls, feature: str) -> bool:
        """Tell whether this release has a feature."""
        since = cls.FEATURES.get(feature)
        if since is None:
            raise KeyError(f"unknown feature {feature!r}")
        return parse_version(cls.version) >= parse_version(since)

    @classmethod
    def declared(cls) -> tuple[str, ...]:
        """Return the commands of this release (not those it lacks)."""
        return tuple(
            name
            for name in super().declared()
            if name not in cls.COMMAND_FEATURES
            or cls.has(cls.COMMAND_FEATURES[name])
        )


class SynthStripCommand(Versioned):
    """The `mri_synthstrip` command."""

    @command("mri_synthstrip")
    def synthstrip(
        self,
        image: Any,
        *,
        out: Any = None,
        mask: Any = None,
        border: float = 1,
        no_csf: bool = False,
        threads: int | None = None,
    ) -> list:
        """
        Skull-strip an image.

        `threads` is left out by releases without it.
        """
        args: list = ["-i", image]
        if out is not None:
            args += ["-o", out]
        if mask is not None:
            args += ["-m", mask]
        args += ["-b", border]
        if no_csf:
            args.append("--no-csf")
        if threads and self.has("synthstrip-threads"):
            args += ["-t", threads]
        return args


class FreeSurfer(SynthStripCommand):
    """
    FreeSurfer: what its releases share.

    Each release is a subclass (`versions.py`). Its image is FreeSurfer's
    (`freesurfer/freesurfer:<version>`); on the host, `find()` takes the
    install of `$FREESURFER_HOME` if its build stamp is this release.
    """

    name = "freesurfer"
    probe = ("recon-all", "--version")
    files = {
        "FS_LICENSE": os.environ.get("FS_LICENSE", "~/.freesurfer/license.txt")
    }
    FEATURES = {
        "recon-all": "6.0",
        "samseg": "7.1.1",  # run_samseg
        "synthstrip": "7.3.0",
        "synthseg": "7.3.2",  # SynthSeg's wiki: "v7.3.2 onwards"
        "synthseg-ct": "7.4.1",
        "synthseg-keepgeom": "8.0.0",
        "synthstrip-threads": "8.0.0",
    }
    COMMAND_FEATURES = {
        "mri_synthstrip": "synthstrip",
        "mri_synthseg": "synthseg",
        "run_samseg": "samseg",
    }

    def find(self) -> Installation | None:
        """
        Return the install of `$FREESURFER_HOME`, if it is this release.

        Read from its `build-stamp.txt`; run after its
        `SetUpFreeSurfer.sh`.
        """
        home = os.environ.get("FREESURFER_HOME")
        if not home:
            return None
        stamp = Path(home) / "build-stamp.txt"
        if not stamp.exists() or not _stamped(stamp.read_text(), self.version):
            return None
        setup = f'source "{home}/SetUpFreeSurfer.sh" > /dev/null'
        return Installation(
            Host(setup=(setup,), env={"FREESURFER_HOME": home}),
            method="host",
        )

    def variables(self, kitchen: Any) -> dict[str, Any]:
        """Subjects are read and written in the kitchen's `out/`."""
        return {"SUBJECTS_DIR": kitchen.out}

    def licence(self) -> str:
        """
        Return the licence file that commands will see.

        Raises
        ------
        ToolError
            If there is none (recon-all cannot run without it)
        """
        installation = self._installation or Installation(Host())
        found = license_files(installation, self).get("FS_LICENSE")
        if found is None:
            raise ToolError(
                "FreeSurfer needs its licence file: put it at "
                "~/.freesurfer/license.txt, set $FS_LICENSE, or give it "
                "in the tool's installation (files = {FS_LICENSE = ...}); "
                f"it is free, from {REGISTRATION}"
            )
        return found

    @command("recon-all")
    def recon_all(self, subject: str, *args: Any, threads: int = 1) -> list:
        """
        Run recon-all on a subject of `$SUBJECTS_DIR` (the kitchen's out/).

        Raises
        ------
        ToolError
            If there is no licence file
        """
        self.licence()
        return ["-s", subject, *args, "-threads", threads]

    @command("run_samseg")
    def samseg(
        self,
        images: list,
        out: Any,
        *,
        threads: int = 1,
        lesion: bool = False,
        pallidum_separate: bool = False,
        save_posteriors: bool = False,
        save_warp: bool = False,
    ) -> list:
        """Segment images (one per contrast) with SAMSEG into `out`."""
        args: list = ["-i", *images, "-o", out, "--threads", threads]
        for flag, on in (
            ("--lesion", lesion),
            ("--pallidum-separate", pallidum_separate),
            ("--save-posteriors", save_posteriors),
            ("--save-warp", save_warp),
        ):
            if on:
                args.append(flag)
        return args

    @command("mri_synthseg")
    def synthseg(
        self,
        image: Any,
        out: Any,
        *,
        vol: Any = None,
        qc: Any = None,
        parc: bool = False,
        robust: bool = False,
        fast: bool = False,
        ct: bool = False,
        keepgeom: bool = False,
        threads: int = 1,
    ) -> list:
        """
        Segment an image with SynthSeg (on the CPU).

        Options a release lacks (`ct`, `keepgeom`) are refused.
        """
        for flag, feature in (
            ("ct", "synthseg-ct"),
            ("keepgeom", "synthseg-keepgeom"),
        ):
            if locals()[flag] and not self.has(feature):
                raise ValueError(
                    f"mri_synthseg of FreeSurfer {self.version} has no "
                    f"--{flag} (from {self.FEATURES[feature]})"
                )
        args: list = ["--i", image, "--o", out]
        if vol is not None:
            args += ["--vol", vol]
        if qc is not None:
            args += ["--qc", qc]
        for flag, on in (
            ("--parc", parc),
            ("--robust", robust),
            ("--fast", fast),
            ("--ct", ct),
            ("--keepgeom", keepgeom),
        ):
            if on:
                args.append(flag)
        args += ["--threads", threads, "--cpu"]
        return args


class SynthStripRelease(SynthStripCommand):
    """
    SynthStrip's own releases (`freesurfer/synthstrip:<version>`).

    Smaller than FreeSurfer's image. On the host, `find()` looks for
    `mri_synthstrip` on `PATH`.
    """

    name = "synthstrip"
    FEATURES = {
        "synthstrip": "1.0",
        "synthstrip-threads": "1.8",  # checked on 1.8 only
    }


def _stamped(stamp: str, version: str) -> bool:
    """
    Tell whether a build stamp names a release (`...-7.4.1-...`).

    Compared as numbers, missing parts being 0: release `6.0` is the
    stamp's `v6.0.0`, and `7.4` is not `7.4.1`.
    """
    wanted = parse_version(version)
    for token in re.findall(r"\d+(?:\.\d+)+", stamp):
        found = parse_version(token)
        size = max(len(found), len(wanted))
        if found + (0,) * (size - len(found)) == wanted + (0,) * (
            size - len(wanted)
        ):
            return True
    return False
