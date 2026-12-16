from functools import cache

from . import context, recovery, research, workbooks


@cache
def cases():
    return tuple(
        c for module in (workbooks, research, context, recovery) for c in module.cases()
    )
