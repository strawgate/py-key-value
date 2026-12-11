import os
import subprocess
import sys

import pytest

PUT_WITH_INT_KEY = """
import asyncio
import sys

from key_value.aio.stores.memory import MemoryStore


async def main() -> None:
    try:
        await MemoryStore().put(key=123, value={"a": 1})
    except TypeError:
        print("TypeError")
    else:
        print("accepted")
    print("beartype" in sys.modules)


asyncio.run(main())
"""


def run_put_with_int_key(disable_beartype: str | None) -> list[str]:
    env = {k: v for k, v in os.environ.items() if k != "PY_KEY_VALUE_DISABLE_BEARTYPE"}
    if disable_beartype is not None:
        env["PY_KEY_VALUE_DISABLE_BEARTYPE"] = disable_beartype
    result = subprocess.run([sys.executable, "-c", PUT_WITH_INT_KEY], env=env, capture_output=True, text=True, check=False)  # noqa: S603
    assert result.returncode == 0, result.stderr
    return result.stdout.split()


def test_enforced_methods_raise_type_error_by_default() -> None:
    assert run_put_with_int_key(disable_beartype=None) == ["TypeError", "True"]


@pytest.mark.parametrize("value", ["true", "1", "yes"])
def test_disable_env_var_turns_off_enforced_checks_and_skips_beartype_import(value: str) -> None:
    assert run_put_with_int_key(disable_beartype=value) == ["accepted", "False"]
