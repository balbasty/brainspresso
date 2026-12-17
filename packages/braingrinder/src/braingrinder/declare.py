"""
Declarations of the inputs and outputs of a stage.

```python
class Inputs:
    t1w: BidsPath = Input(datatype="anat", suffix="T1w")

class Outputs:
    gm: BidsPath = Output(like="t1w", space="T1w", label="GM",
                          suffix="probseg", extension=".nii.gz")
```

An input declares where its files come from (brainfilter conditions,
inside the unit); an output where it goes in the derivative dataset (the
path of an input derived with brainfilter's `derive`, or a path). The
type of a field says how many files it takes: `BidsPath` (one),
`BidsPath | None` (one at most), `list[BidsPath]` (at least one);
`Claim` marks an output folder.
"""

from __future__ import annotations

import dataclasses
import sys
import types
import typing
from typing import Any, Union

from brainfilter import BidsFilter

__all__ = ["Claim", "Input", "Output", "Slot", "declared"]


class Claim:
    """
    Type of an output folder whose content is only known afterwards.

    `subject: Claim = Output(path="sub-{sub}_ses-{ses}/", claim=True)`.
    The value of such a field is the folder's path.
    """


class Input:
    """
    Declare an input field.

    Parameters
    ----------
    filter : BidsFilter | None
        A filter (positional), combined with `conditions`
    copy : bool
        Always copy the files into the kitchen, never link them (for a
        tool that writes into its inputs)
    **conditions
        Conditions of a `BidsFilter` (`datatype="anat"`, `suffix="T1w"`,
        `MagneticFieldStrength=3`), applied inside the unit
    """

    def __init__(
        self,
        filter: BidsFilter | None = None,
        /,
        *,
        copy: bool = False,  # noqa: A002
        **conditions: Any,  # noqa: ANN401
    ) -> None:
        self.filter = filter
        self.copy = copy
        self.conditions = conditions

    def __repr__(self) -> str:
        """Show the declaration."""
        args = [repr(self.filter)] if self.filter is not None else []
        args += [f"{k}={v!r}" for k, v in self.conditions.items()]
        if self.copy:
            args.append("copy=True")
        return f"Input({', '.join(args)})"


class Output:
    """
    Declare an output field.

    Parameters
    ----------
    like : str | None
        Name of the input field whose path is derived into the
        derivative dataset (with brainfilter's `derive`)
    path : str | None
        Else, a path relative to the derivative dataset, with the unit's
        entities as `{sub}`, `{ses}`..., and the unit as a name prefix,
        `{prefix}` (`sub-01_ses-1`, or `sub-01` without session)
    when : str | None
        Name of a config field: the output is only written when it is
        true
    claim : bool
        A folder whose content is only known once the tool has run
    entities : dict | None
        Entities whose names are Python keywords (`{"from": "T1w"}`)
    **derive
        Keywords of `derive`: entities, `suffix`, `extension`, `datatype`
    """

    def __init__(
        self,
        like: str | None = None,
        path: str | None = None,
        *,
        when: str | None = None,
        claim: bool = False,
        entities: dict[str, Any] | None = None,
        **derive: Any,  # noqa: ANN401
    ) -> None:
        if (like is None) == (path is None):
            raise TypeError("an Output takes either `like` or `path`")
        if path is not None and (derive or entities):
            raise TypeError(
                "`derive` keywords go with `like`, not with `path`"
            )
        self.like = like
        self.path = path
        self.when = when
        self.claim = claim
        self.derive = {**(entities or {}), **derive}

    def __repr__(self) -> str:
        """Show the declaration."""
        args = (
            [f"like={self.like!r}"] if self.like else [f"path={self.path!r}"]
        )
        args += [f"{k}={v!r}" for k, v in self.derive.items()]
        if self.when:
            args.append(f"when={self.when!r}")
        if self.claim:
            args.append("claim=True")
        return f"Output({', '.join(args)})"


@dataclasses.dataclass(frozen=True)
class Slot:
    """
    A declared field, analysed.

    Attributes
    ----------
    name : str
        Name of the field
    decl : Input | Output
        Its declaration
    many : bool
        A list of files
    optional : bool
        None is allowed
    claim : bool
        An output folder
    """

    name: str
    decl: Input | Output
    many: bool = False
    optional: bool = False
    claim: bool = False


def declared(cls: type, kind: type, owner: type) -> type:
    """
    Make the `Inputs` or `Outputs` class of a stage a frozen dataclass.

    Every field gets the default None (an output not written, an
    optional input absent); its declaration and what its type means are
    kept in `__slots_decl__` (`{name: Slot}`).

    Parameters
    ----------
    cls : type
        The nested class, as written
    kind : type
        `Input` or `Output`
    owner : type
        The stage class (for messages and to resolve names)
    """
    if "__slots_decl__" in cls.__dict__:
        return cls
    module = sys.modules.get(cls.__module__)
    namespace = dict(vars(module)) if module else {}
    namespace.update({owner.__name__: owner})
    try:
        hints = typing.get_type_hints(cls, globalns=namespace)
    except NameError as e:
        raise TypeError(
            f"{owner.__name__}.{cls.__name__}: cannot resolve a type ({e})"
        ) from None
    slots = {}
    for name, hint in hints.items():
        if name.startswith("_"):
            continue
        decl = cls.__dict__.get(name)
        if not isinstance(decl, kind):
            raise TypeError(
                f"{owner.__name__}.{cls.__name__}.{name} needs a "
                f"{kind.__name__}(...) declaration"
            )
        slots[name] = _slot(name, decl, hint, owner)
    for base in cls.__bases__:
        slots = {**getattr(base, "__slots_decl__", {}), **slots}
    made = dataclasses.make_dataclass(
        cls.__name__,
        [(n, Any, dataclasses.field(default=None)) for n in slots],
        frozen=True,
        kw_only=True,
    )
    made.__module__ = cls.__module__
    made.__qualname__ = f"{owner.__qualname__}.{cls.__name__}"
    made.__doc__ = cls.__doc__
    made.__slots_decl__ = slots
    return made


def _slot(name: str, decl: Input | Output, hint: Any, owner: type) -> Slot:  # noqa: ANN401
    """Analyse the type of a field."""
    optional = False
    args = typing.get_args(hint)
    if (
        typing.get_origin(hint) in (Union, types.UnionType)
        and type(None) in args
    ):
        rest = [a for a in args if a is not type(None)]
        if len(rest) != 1:
            raise TypeError(f"{owner.__name__}: {name}: {hint} is ambiguous")
        optional, hint = True, rest[0]
    many = typing.get_origin(hint) is list
    if many:
        hint = typing.get_args(hint)[0] if typing.get_args(hint) else Any
    claim = hint is Claim
    if isinstance(decl, Output):
        if many:
            raise TypeError(
                f"{owner.__name__}: output {name} is a list: an output is "
                "one file, or one folder (Claim)"
            )
        if claim != decl.claim:
            raise TypeError(
                f"{owner.__name__}: output {name}: a Claim field goes "
                "with Output(claim=True), and only it"
            )
        optional = optional or decl.when is not None
    return Slot(name, decl, many=many, optional=optional, claim=claim)
