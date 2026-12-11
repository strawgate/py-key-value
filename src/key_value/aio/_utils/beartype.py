"""Beartype configuration and decorators for runtime type checking.

This module provides decorators for controlling beartype's runtime type checking
behavior. Use `bear_enforce` when you want type violations to raise exceptions
rather than warnings.

When `PY_KEY_VALUE_DISABLE_BEARTYPE` is set, every decorator here returns the
function unchanged and beartype is not imported.
"""

from collections.abc import Callable

from typing_extensions import ParamSpec, TypeVar

from key_value.aio import disable_beartype

P = ParamSpec(name="P")
R = TypeVar(name="R")


def _unchecked(func: Callable[P, R]) -> Callable[P, R]:
    return func


if disable_beartype:
    no_bear_type = _unchecked
    enforce_bear_type = _unchecked
else:
    from beartype import BeartypeConf, BeartypeStrategy, beartype

    no_bear_type_check_conf = BeartypeConf(strategy=BeartypeStrategy.O0)
    no_bear_type = beartype(conf=no_bear_type_check_conf)

    enforce_bear_type_conf = BeartypeConf(strategy=BeartypeStrategy.O1, violation_type=TypeError)
    enforce_bear_type = beartype(conf=enforce_bear_type_conf)


def no_bear_type_check(func: Callable[P, R]) -> Callable[P, R]:
    """Disable beartype checking for a function."""
    return no_bear_type(func)


def bear_enforce(func: Callable[P, R]) -> Callable[P, R]:
    """Enforce beartype with exceptions instead of warnings."""
    return enforce_bear_type(func)


# Legacy alias
bear_spray = no_bear_type_check
