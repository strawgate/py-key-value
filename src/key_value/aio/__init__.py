import os

disable_beartype = os.environ.get("PY_KEY_VALUE_DISABLE_BEARTYPE", "false").lower() in ("true", "1", "yes")

if not disable_beartype:
    from beartype import BeartypeConf, BeartypeStrategy
    from beartype.claw import beartype_this_package

    beartype_this_package(conf=BeartypeConf(violation_type=UserWarning, strategy=BeartypeStrategy.O1))
