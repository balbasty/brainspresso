"""
Tools: programs, their commands, and where they are installed.

```python
class AFNI(Tool):
    probe = ("afni", "-ver")              # its command: afni

    @command("3dSkullStrip")
    def skullstrip(self, src, dst):
        return ["-input", src, "-prefix", dst]
```

A tool's commands are its probe's, its helpers' (`@command`) and those
of its `commands` attribute. During a task the tool is **bound** to the
kitchen and to an installation: its commands are then methods
(`tool.recon_all(...)`, a dash becoming an underscore), any declared
command runs with `tool.command(name, *args)`, and a helper runs the
command with the arguments it returns.
"""

from __future__ import annotations

import copy
import dataclasses
import functools
import os
import shutil
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar

from braingrinder.environments import RUNTIMES, Environment, Host, Image

if TYPE_CHECKING:
    from braingrinder.kitchen import Kitchen

__all__ = [
    "ImageRecipe",
    "Installation",
    "NoInstallation",
    "Script",
    "Tool",
    "command",
    "install",
]

#: Interpreter of a script, by extension (none: the file runs itself)
INTERPRETERS = {
    ".py": "python",
    ".sh": "bash",
    ".R": "Rscript",
    ".r": "Rscript",
}

#: Brew methods, in the default order of preference
BREW = ("image", "env", "host")


def command(name: str | Callable | None = None) -> Callable:
    """
    Make a method a helper of a command.

    The method returns the command's arguments; the helper runs the
    command with them (the tool must be bound to a kitchen) and returns
    the finished process. `@command` alone runs the command named like
    the method.
    """

    def decorate(fn: Callable, cmd: str | None = None) -> Callable:
        cmd = cmd or fn.__name__

        @functools.wraps(fn)
        def helper(self: Tool, *args: Any, **kwargs: Any) -> Any:  # noqa: ANN401
            return self.command(cmd, *fn(self, *args, **kwargs))

        helper.__command__ = cmd  # type: ignore[attr-defined]
        return helper

    if callable(name):
        return decorate(name)
    return functools.partial(decorate, cmd=name)


@dataclasses.dataclass(frozen=True)
class Installation:
    """
    A tool on this machine.

    Attributes
    ----------
    environment : Environment
        Where its commands run
    commands : Mapping[str, tuple[str, ...]]
        The command line of a logical command, when it is not its name
    files : Mapping[str, str]
        Host files the tool needs (licences), by variable: mounted
        read-only, the variable set to their path
    method : str
        How it was obtained: "image", "env", "host", or "given"
    """

    environment: Environment
    commands: Mapping[str, tuple[str, ...]] = dataclasses.field(
        default_factory=dict
    )
    files: Mapping[str, str] = dataclasses.field(default_factory=dict)
    method: str = "given"

    def argv(self, name: str) -> list[str]:
        """Return the command line of a logical command."""
        return list(self.commands.get(name, (name,)))


@dataclasses.dataclass(frozen=True)
class Script:
    """
    A script shipped with a grinder, run as a command of its tool.

    Attributes
    ----------
    file : path or `importlib.resources` file
        The script (`files(__package__) / "n4.py"`)
    interpreter : str | None
        The logical command that runs it (default: by extension,
        `INTERPRETERS`; none: the file runs itself)
    """

    file: Any
    interpreter: str | None = None

    @property
    def name(self) -> str:
        """Return the file's name."""
        return self.file.name

    @property
    def runner(self) -> str | None:
        """Return the interpreter: given, else by extension."""
        if self.interpreter is not None:
            return self.interpreter
        return INTERPRETERS.get(os.path.splitext(self.name)[1])


@dataclasses.dataclass(frozen=True)
class ImageRecipe:
    """
    How to get a tool from an image.

    Attributes
    ----------
    image : str
        Image reference
    commands : Mapping[str, tuple[str, ...]]
        The command line of a logical command in the image
    """

    image: str
    commands: Mapping[str, tuple[str, ...]] = dataclasses.field(
        default_factory=dict
    )

    def installation(self, runtime: str) -> Installation:
        """Return the installation in an image run by `runtime`."""
        return Installation(
            Image(self.image, runtime), dict(self.commands), method="image"
        )


class NoInstallation(RuntimeError):
    """No brew method gives an installation of a tool here."""


class Tool:
    """
    A program.

    Attributes
    ----------
    name : str
        Its name (default: the class name, in lower case)
    probe : tuple[str, ...]
        A command line that prints its version (its first word is a
        command of the tool)
    requires : str | None
        The version it must have (not checked yet)
    commands : tuple[str, ...]
        Commands used without a helper, besides the probe's
    reads, writes : tuple[str, ...] | None, str | None
        Extensions it reads and writes (None: any, unchanged); inputs
        are converted when staged, outputs when served
    files : Mapping[str, str]
        Host files it needs (licences), by variable, with their default
        path
    scripts : Mapping[str, Script | path]
        Scripts shipped with the grinder, by command: copied into the
        kitchen and run with their interpreter
    image : ImageRecipe | None
        Its recipe for the image method
    """

    name: ClassVar[str | None] = None
    probe: ClassVar[tuple[str, ...]] = ()
    requires: ClassVar[str | None] = None
    commands: ClassVar[tuple[str, ...]] = ()
    reads: ClassVar[tuple[str, ...] | None] = None
    writes: ClassVar[str | None] = None
    files: ClassVar[Mapping[str, str]] = {}
    scripts: ClassVar[Mapping[str, Any]] = {}
    image: ClassVar[ImageRecipe | None] = None

    def __init__(self) -> None:
        self._kitchen: Kitchen | None = None
        self._installation: Installation | None = None

    def __init_subclass__(cls, **kwargs: Any) -> None:  # noqa: ANN401
        super().__init_subclass__(**kwargs)
        if cls.__dict__.get("name") is None:
            cls.name = cls.__name__.lower()

    def __repr__(self) -> str:
        """Show the tool, and whether it is bound."""
        bound = " (bound)" if self._kitchen is not None else ""
        return f"<{type(self).__name__} {self.name}{bound}>"

    @classmethod
    def shipped(cls) -> dict[str, Script]:
        """Return the tool's scripts, by command."""
        return {
            name: s
            if isinstance(s, Script)
            else Script(Path(s) if isinstance(s, str) else s)
            for name, s in cls.scripts.items()
        }

    @classmethod
    def declared(cls) -> tuple[str, ...]:
        """
        Return the tool's commands.

        Those of its probe, `commands`, scripts (and their
        interpreters) and helpers.
        """
        names = list(cls.probe[:1]) + list(cls.commands)
        for name, script in cls.shipped().items():
            names += [name] + ([script.runner] if script.runner else [])
        for attr in dir(cls):
            cmd = getattr(getattr(cls, attr, None), "__command__", None)
            if cmd:
                names.append(cmd)
        return tuple(dict.fromkeys(names))

    def find(self) -> Installation | None:
        """
        Return the tool's install on this machine, if it finds one.

        The host method. By default: every declared command on `PATH`,
        but scripts (shipped: their interpreters are looked for).
        """
        names = [n for n in self.declared() if n not in self.scripts]
        if names and all(shutil.which(n) for n in names):
            return Installation(Host(), method="host")
        return None

    def variables(self, kitchen: Kitchen) -> dict[str, str]:
        """Return variables the tool needs in a kitchen."""
        return {}

    def bind(self, kitchen: Kitchen, installation: Installation) -> Tool:
        """Return a copy of the tool bound to a kitchen."""
        bound = copy.copy(self)
        bound._kitchen = kitchen
        bound._installation = installation
        kitchen.add_scripts(bound)
        return bound

    def command(self, name: str, *args: Any) -> Any:  # noqa: ANN401
        """
        Run a declared command.

        Path arguments are given as the program sees them (under `/work`
        in an image).

        Raises
        ------
        ValueError
            If the command is not declared
        RuntimeError
            If the tool is not bound to a kitchen
        ToolError
            If the command fails
        """
        if name not in self.declared():
            raise ValueError(
                f"{type(self).__name__} has no command {name!r} "
                f"(declared: {', '.join(self.declared()) or 'none'})"
            )
        if self._kitchen is None or self._installation is None:
            raise RuntimeError(
                f"{type(self).__name__} runs {name!r} only during a task "
                "(bound to its kitchen)"
            )
        return self._kitchen._run(self, self._installation, name, args)

    def __getattr__(self, attr: str) -> Callable:
        """Return a declared command as a method (`recon_all`)."""
        if attr.startswith("_"):
            raise AttributeError(attr)
        for name in type(self).declared():
            if attr in (name, name.replace("-", "_")):
                return functools.partial(self.command, name)
        raise AttributeError(
            f"{type(self).__name__} has no attribute or command {attr!r}"
        )


def available_runtime(preferred: str | None = None) -> str | None:
    """Return a container runtime found on this machine."""
    order = [preferred] if preferred else list(RUNTIMES)
    return next((r for r in order if shutil.which(r)), None)


def install(
    tool: Tool,
    brew: Sequence[str] = BREW,
    *,
    runtime: str | None = None,
    given: Installation | None = None,
) -> Installation:
    """
    Return how a tool runs here: the first brew method that works.

    Parameters
    ----------
    tool : Tool
        The tool
    brew : sequence of {"image", "env", "host"}
        Methods, in order of preference
    runtime : str | None
        Container runtime for the image method (default: the first of
        docker, apptainer found)
    given : Installation | None
        The user's own installation: used as it is

    Raises
    ------
    NoInstallation
        If no method works, with what each said
    """
    if given is not None:
        return given
    tried = []
    for method in brew:
        if method == "image":
            if tool.image is None:
                tried.append("image: no recipe")
                continue
            found = available_runtime(runtime)
            if found is None:
                tried.append("image: no container runtime found")
                continue
            return tool.image.installation(found)
        if method == "host":
            found = tool.find()
            if found is not None:
                return found
            tried.append(
                "host: not found "
                + (
                    f"(looked for {', '.join(tool.declared())} on PATH)"
                    if tool.declared()
                    else "(no command declared)"
                )
            )
            continue
        if method == "env":
            tried.append("env: not implemented yet")
            continue
        raise ValueError(f"unknown brew method {method!r}")
    raise NoInstallation(
        f"no installation of {tool.name}: " + "; ".join(tried)
    )


def license_files(installation: Installation, tool: Tool) -> dict[str, str]:
    """
    Return the host files of a tool that exist, by variable.

    The installation's (the user's) before the tool's defaults. A file
    that does not exist is left out (not mounted, its variable not
    set): a command that needs it fails, and the tool says why.
    """
    files = {**tool.files, **installation.files}
    files = {k: os.path.expanduser(v) for k, v in files.items()}
    return {k: v for k, v in files.items() if os.path.exists(v)}
