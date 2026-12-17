"""
The kitchen: the temporary folder of one task.

```
<kitchen>/          mounted at /work in an image
├── in/             the inputs, at their paths in their dataset
├── out/            the outputs, at their paths in the derivative dataset
├── tmp/            scratch: batch files, intermediate files
├── logs/           one log per command
├── task.json       the resolved task
└── .grind/scripts/ the tool's scripts, copied when it is bound
```

Its steps: **stock** (stage the inputs: links, copies or conversions;
point the outputs at their places), **prep** (write text files), **cook**
(run the tool, through its bound commands), **pickup** (find the outputs,
in the stage), **serve** (convert and commit them to their
destinations), **clean** (remove the folder).
"""

from __future__ import annotations

import json
import os
import re
import shutil
import string
import tempfile
from collections.abc import Mapping
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any

from braingrinder import convert as _convert

if TYPE_CHECKING:
    from braingrinder.environments import Environment
    from braingrinder.tools import Installation, Tool

__all__ = ["Kitchen"]


class Kitchen:
    """
    The temporary folder of one task, and what happens in it.

    Attributes
    ----------
    root, inp, out, tmp, logs : Path
        The folder and its parts
    local : bool
        Inputs are copied into it (`--stage local`), not linked
    mounts : list[Path]
        Folders the links of `inp` point into (mounted read-only in an
        image, at their own paths)
    environment : Environment | None
        The environment of the stage's tool (for `prep`)
    """

    def __init__(self, root: str | os.PathLike, *, local: bool = False):
        self.root = Path(root)
        self.inp = self.root / "in"
        self.out = self.root / "out"
        self.tmp = self.root / "tmp"
        self.logs = self.root / "logs"
        self.local = local
        self.mounts: list[Path] = []
        self.environment: Environment | None = None
        self.scripts: dict[str, tuple[Path, str | None]] = {}
        self._count = 0

    @classmethod
    def open(
        cls,
        scratch: str | os.PathLike | None = None,
        *,
        local: bool = False,
        prefix: str = "kitchen-",
    ) -> Kitchen:
        """Make a new kitchen in `scratch` (default: the temp folder)."""
        if scratch is not None:
            Path(scratch).mkdir(parents=True, exist_ok=True)
        kitchen = cls(
            tempfile.mkdtemp(prefix=prefix, dir=scratch), local=local
        )
        for part in (kitchen.inp, kitchen.out, kitchen.tmp, kitchen.logs):
            part.mkdir()
        return kitchen

    def __truediv__(self, other: str | os.PathLike) -> Path:
        """Return a path in the kitchen."""
        return self.root / other

    def __repr__(self) -> str:
        """Show the folder."""
        return f"Kitchen({str(self.root)!r})"

    # --- stock ------------------------------------------------------

    def stock(
        self,
        src: Any,
        rel: PurePosixPath,
        *,  # noqa: ANN401
        reads: tuple[str, ...] | None = None,
        copy: bool = False,
        root: Path | None = None,
    ) -> Path:
        """
        Stage one input file at `in/<rel>`.

        Converted when its extension is not in `reads`, else copied
        (`--stage local`, or `copy`) or linked. `root` is the dataset it
        comes from, mounted read-only in an image when linked.
        """
        dst = self.inp / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        if reads and _convert.extension(src.name) not in reads:
            dst = _convert.with_extension(dst, reads[0])
            _convert.convert(src, dst)
            return dst
        if not (copy or self.local):
            try:
                target = os.fspath(src)
            except TypeError:
                target = None
            if target is not None:
                os.symlink(target, dst)
                if root is not None and root not in self.mounts:
                    self.mounts.append(root)
                return dst
        _convert.copy(src, dst)
        return dst

    def place(
        self,
        rel: PurePosixPath,
        *,
        writes: str | None = None,
        claim: bool = False,
    ) -> Path:
        """
        Return where an output is written: `out/<rel>`.

        With the extension the tool writes, unless it is a folder.
        """
        dst = self.out / rel
        if writes and not claim:
            dst = _convert.with_extension(dst, writes)
        dst.parent.mkdir(parents=True, exist_ok=True)
        return dst

    def add_scripts(self, tool: Tool) -> None:
        """Copy a tool's scripts into `.grind/scripts/`."""
        for name, script in tool.shipped().items():
            if name in self.scripts:
                continue
            path = self.root / ".grind" / "scripts" / script.name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(script.file.read_bytes())
            path.chmod(0o755)
            self.scripts[name] = (path, script.runner)

    # --- prep -------------------------------------------------------

    def prep(
        self,
        template: str | string.Template | Any,
        /,
        *,  # noqa: ANN401
        name: str | None = None,
        **fields: Any,  # noqa: ANN401
    ) -> Path:
        """
        Write a text file (a batch, a script) under `tmp/`.

        Parameters
        ----------
        template : str | string.Template | path
            `{field}` placeholders (double the braces for a literal
            one), or a `string.Template` (`$field`), or a file holding
            the text (its name, without `.tmpl`, is the default name)
        name : str | None
            Name of the file (default: `prep-<n>.txt`)
        **fields
            Values; paths are written as the tool sees them

        Returns
        -------
        Path
            The file
        """
        if hasattr(template, "read_text"):
            name = name or template.name.removesuffix(".tmpl")
            template = template.read_text()
        values = {k: self._arg(v) for k, v in fields.items()}
        if isinstance(template, string.Template):
            text = template.substitute(values)
        else:
            text = template.format(**values)
        self._count += 1
        path = self.tmp / (name or f"prep-{self._count}.txt")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
        return path

    # --- cook -------------------------------------------------------

    def _arg(self, value: Any, env: Environment | None = None) -> str:  # noqa: ANN401
        """Return an argument as the program sees it."""
        env = env or self.environment
        if isinstance(value, os.PathLike):
            return env.translate(value, self.root) if env else os.fspath(value)
        return str(value)

    def _run(
        self,
        tool: Tool,
        installation: Installation,
        name: str,
        args: tuple,
    ) -> Any:  # noqa: ANN401
        """Run a command of a bound tool (see `Tool.command`)."""
        from braingrinder.tools import license_files  # noqa: PLC0415 (cycle)

        env = installation.environment
        argv = self._line(installation, name, env) + [
            self._arg(a, env) for a in args
        ]
        files = license_files(installation, tool)
        variables: dict[str, str] = {"TMPDIR": self._arg(self.tmp, env)}
        variables.update(files)
        variables.update(
            {k: self._arg(v, env) for k, v in tool.variables(self).items()}
        )
        mounts = [*self.mounts, *(Path(f) for f in files.values())]
        self._count += 1
        log = self.logs / f"{self._count:02d}-{_safe(name)}.log"
        with open(log, "a") as stream:
            return env.run(
                argv,
                kitchen=self.root,
                variables=variables,
                mounts=mounts,
                log=stream,
            )

    def _line(
        self,
        installation: Installation,
        name: str,
        env: Environment,
    ) -> list[str]:
        """
        Return the command line of a logical command.

        The installation's, if it maps the command (the user's own
        install of a program); else a script's, run by its interpreter;
        else the command's name.
        """
        if name in installation.commands:
            return installation.argv(name)
        if name in self.scripts:
            path, runner = self.scripts[name]
            first = installation.argv(runner) if runner else []
            return [*first, self._arg(path, env)]
        return [name]

    # --- serve ------------------------------------------------------

    def serve(self, made: Path, dest: Any) -> Path:  # noqa: ANN401
        """
        Commit an output to its destination.

        Converted to the destination's extension if needed; written
        next to it under a temporary name, then renamed into place (a
        folder replaces the folder there).
        """
        dest = Path(os.fspath(dest))
        if not made.is_dir() and _convert.extension(
            made.name
        ) != _convert.extension(dest.name):
            converted = self.tmp / ".serve" / dest.name
            converted.parent.mkdir(parents=True, exist_ok=True)
            _convert.convert(made, converted)
            made = converted
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_name(f".{dest.name}.serving-{os.getpid()}")
        if made.is_dir():
            shutil.copytree(made, tmp, symlinks=True)
            if dest.is_dir() and not dest.is_symlink():
                shutil.rmtree(dest)
        else:
            shutil.copyfile(made, tmp)
        os.replace(tmp, dest)
        return dest

    # --- clean ------------------------------------------------------

    def clean(self) -> None:
        """Remove the kitchen."""
        shutil.rmtree(self.root, ignore_errors=True)


def _safe(name: str) -> str:
    """Return a name usable in a file name."""
    return re.sub(r"[^A-Za-z0-9._-]+", "_", name)


def write_json(path: Path, data: Mapping[str, Any]) -> None:
    """Write a JSON file (paths as strings)."""
    path.write_text(json.dumps(data, indent=2, default=os.fspath) + "\n")
