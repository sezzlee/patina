from functools import cache

from . import (
    context,
    gateway,
    human,
    orchestration,
    recovery,
    repository,
    research,
    workbooks,
)


@cache
def cases():
    return tuple(
        c
        for module in (
            workbooks,
            research,
            context,
            recovery,
            gateway,
            human,
            orchestration,
            repository,
        )
        for c in module.cases()
    )
