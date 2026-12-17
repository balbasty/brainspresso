"""
Environments: where programs run.

`Host` runs them on this machine (with setup lines such as `module load`,
variables and folders added to `PATH`); `Image` in a docker or apptainer
image, with the kitchen mounted at `/work` and the datasets read-only at
their own paths. Each turns a logical command line into the command line
to run, and runs it.
"""

from __future__ import annotations

import dataclasses
import os
import shlex
import subprocess
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import IO, ClassVar

__all__ = ["RUNTIMES", "Environment", "Host", "Image", "ToolError"]

#: Container runtimes an `Image` can use
RUNTIMES = ("docker", "apptainer")

#: Where the kitchen is mounted in a container
WORK = "/work"


class ToolError(RuntimeError):
    """A command of a tool failed."""


class Environment:
    """
    Where programs run.

    Subclasses build the host command line (`command`) and say how a
    path of the kitchen is seen by the program (`translate`).
    """

    kind: ClassVar[str] = ""

    def translate(self, path: str | os.PathLike, kitchen: Path) -> str:
        """Return a path as the program sees it."""
        return os.fspath(path)

    def command(
        self,
        argv: Sequence[str],
        *,
        kitchen: Path,
        variables: Mapping[str, str],
        mounts: Sequence[Path],
    ) -> list[str]:
        """Return the host command line that runs `argv`."""
        raise NotImplementedError

    def environ(self, variables: Mapping[str, str]) -> dict[str, str]:
        """Return the environment of the host process."""
        return dict(os.environ)

    def run(
        self,
        argv: Sequence[str],
        *,
        kitchen: Path,
        variables: Mapping[str, str],
        mounts: Sequence[Path],
        log: IO,
    ) -> subprocess.CompletedProcess:
        """
        Run a command, its output appended to `log`.

        Raises
        ------
        ToolError
            If it exits with an error, or cannot be started
        """
        line = self.command(
            argv, kitchen=kitchen, variables=variables, mounts=mounts
        )
        log.write(f"$ {shlex.join(line)}\n")
        log.flush()
        try:
            done = subprocess.run(
                line,
                cwd=kitchen,
                env=self.environ(variables),
                stdout=log,
                stderr=subprocess.STDOUT,
                check=False,
            )
        except OSError as e:
            raise ToolError(f"cannot run {argv[0]}: {e}") from e
        if done.returncode:
            raise ToolError(
                f"{argv[0]} exited with status {done.returncode} "
                f"(see {getattr(log, 'name', 'the log')})"
            )
        return done


@dataclasses.dataclass(frozen=True)
class Host(Environment):
    """
    This machine.

    Attributes
    ----------
    setup : tuple[str, ...]
        Shell lines run first (`module load freesurfer/7.4.1`)
    env : Mapping[str, str]
        Variables set for every command
    path : tuple[str, ...]
        Folders put first on `PATH`
    """

    kind: ClassVar[str] = "host"

    setup: tuple[str, ...] = ()
    env: Mapping[str, str] = dataclasses.field(default_factory=dict)
    path: tuple[str, ...] = ()

    def command(
        self,
        argv: Sequence[str],
        *,
        kitchen: Path,
        variables: Mapping[str, str],
        mounts: Sequence[Path],
    ) -> list[str]:
        """Return `argv`, after the setup lines if there are any."""
        if not self.setup:
            return list(argv)
        script = "; ".join(self.setup) + '; exec "$@"'
        return ["bash", "-c", script, "bash", *argv]

    def environ(self, variables: Mapping[str, str]) -> dict[str, str]:
        """Return this process's environment with the variables set."""
        env = {**os.environ, **self.env, **variables}
        if self.path:
            env["PATH"] = os.pathsep.join([*self.path, env.get("PATH", "")])
        return env


@dataclasses.dataclass(frozen=True)
class Image(Environment):
    """
    A container image.

    Attributes
    ----------
    image : str
        Image reference (`freesurfer/freesurfer:7.4.1`), or the path of
        an apptainer image file
    runtime : {"docker", "apptainer"}
        What runs it
    """

    kind: ClassVar[str] = "image"

    image: str
    runtime: str = "docker"

    def __post_init__(self) -> None:
        """Check the runtime."""
        if self.runtime not in RUNTIMES:
            raise ValueError(
                f"unknown container runtime {self.runtime!r} "
                f"(one of {', '.join(RUNTIMES)})"
            )

    def translate(self, path: str | os.PathLike, kitchen: Path) -> str:
        """Return a path of the kitchen as seen under `/work`."""
        path = Path(path)
        try:
            rel = path.relative_to(kitchen)
        except ValueError:
            return os.fspath(path)
        return WORK if rel == Path(".") else f"{WORK}/{rel.as_posix()}"

    def command(
        self,
        argv: Sequence[str],
        *,
        kitchen: Path,
        variables: Mapping[str, str],
        mounts: Sequence[Path],
    ) -> list[str]:
        """
        Return the `docker run` or `apptainer exec` command line.

        The program runs as the calling user, whose home in the image is
        not writable: `HOME` is the kitchen's `tmp/` unless set.
        """
        variables = {"HOME": f"{WORK}/tmp", **variables}
        if self.runtime == "docker":
            line = ["docker", "run", "--rm"]
            if hasattr(os, "getuid"):
                line += ["--user", f"{os.getuid()}:{os.getgid()}"]
            line += ["--volume", f"{kitchen}:{WORK}"]
            for m in mounts:
                line += ["--volume", f"{m}:{m}:ro"]
            line += ["--workdir", WORK]
            for k, v in variables.items():
                line += ["--env", f"{k}={v}"]
            # the command replaces the image's entry point, if it has one
            line += ["--entrypoint", argv[0]]
            return [*line, self.image, *argv[1:]]
        line = ["apptainer", "exec", "--cleanenv"]
        line += ["--bind", f"{kitchen}:{WORK}"]
        for m in mounts:
            line += ["--bind", f"{m}:{m}:ro"]
        line += ["--pwd", WORK]
        for k, v in variables.items():
            line += ["--env", f"{k}={v}"]
        image = self.image
        if "://" not in image and not Path(image).exists():
            image = f"docker://{image}"
        return [*line, image, *argv]
