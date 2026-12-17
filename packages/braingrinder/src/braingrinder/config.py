"""
Configs: frozen dataclasses whose fields are documented by docstrings.

```python
class SegmentConfig(Config):
    biasreg: float = 1e-4
    \"\"\"Regularisation of the bias field.\"\"\"
```

A subclass of `Config` is made a frozen dataclass, and the docstring
under each field is kept in `__field_docs__` (for command-line help and
descriptions). A field whose default would be a list uses a tuple.
"""

from __future__ import annotations

import ast
import dataclasses
import inspect
import textwrap
from collections.abc import Mapping
from typing import Any, ClassVar

__all__ = ["Config", "attribute_docs"]


class Config:
    """
    Base class of the options of a grinder.

    Subclasses are frozen dataclasses: `Config()` has the defaults,
    `config.replace(field=value)` changes some, `to_dict` and
    `from_dict` convert to and from plain data (TOML, JSON).
    """

    #: Docstring of each field, by name
    __field_docs__: ClassVar[dict[str, str]] = {}

    def __init_subclass__(cls, **kwargs: Any) -> None:  # noqa: ANN401
        super().__init_subclass__(**kwargs)
        if "__dataclass_fields__" not in cls.__dict__:
            dataclasses.dataclass(frozen=True)(cls)
        docs: dict[str, str] = {}
        for base in reversed(cls.__mro__):
            docs.update(attribute_docs(base))
        cls.__field_docs__ = {
            f.name: docs[f.name]
            for f in dataclasses.fields(cls)
            if f.name in docs
        }

    @classmethod
    def names(cls) -> tuple[str, ...]:
        """Return the names of the fields."""
        return tuple(f.name for f in dataclasses.fields(cls))

    def to_dict(self) -> dict[str, Any]:
        """Return the fields as a dictionary."""
        return {name: getattr(self, name) for name in self.names()}

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Config:
        """
        Make a config from plain data.

        Lists (as TOML and JSON give them) become tuples.

        Raises
        ------
        ValueError
            If a key is not a field
        """
        cls._check(data)
        return cls(**{k: _frozen(v) for k, v in data.items()})

    def replace(self, **changes: Any) -> Config:  # noqa: ANN401
        """
        Return a copy with some fields changed.

        Raises
        ------
        ValueError
            If a name is not a field
        """
        self._check(changes)
        changes = {k: _frozen(v) for k, v in changes.items()}
        return dataclasses.replace(self, **changes)  # type: ignore[type-var]

    @classmethod
    def _check(cls, data: Mapping[str, Any]) -> None:
        unknown = sorted(set(data) - set(cls.names()))
        if unknown:
            raise ValueError(
                f"{cls.__name__} has no option {', '.join(unknown)} "
                f"(options: {', '.join(cls.names()) or 'none'})"
            )


def _frozen(value: Any) -> Any:  # noqa: ANN401
    """Return lists as tuples, recursively."""
    if isinstance(value, list):
        return tuple(_frozen(v) for v in value)
    return value


def attribute_docs(cls: type) -> dict[str, str]:
    """
    Return the docstrings written under the attributes of a class.

    Read from the source of the class; empty when it has none (a class
    made in an interactive session).
    """
    try:
        source = inspect.getsource(cls)
    except (OSError, TypeError):
        return {}
    try:
        tree = ast.parse(textwrap.dedent(source))
    except SyntaxError:
        return {}
    body = next((n.body for n in tree.body if isinstance(n, ast.ClassDef)), [])
    docs = {}
    for node, after in zip(body, body[1:]):
        if isinstance(node, ast.AnnAssign) and isinstance(
            node.target, ast.Name
        ):
            name = node.target.id
        elif (
            isinstance(node, ast.Assign)
            and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name)
        ):
            name = node.targets[0].id
        else:
            continue
        if (
            isinstance(after, ast.Expr)
            and isinstance(after.value, ast.Constant)
            and isinstance(after.value.value, str)
        ):
            docs[name] = inspect.cleandoc(after.value.value)
    return docs
