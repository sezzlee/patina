CYCLE = 7
OFFSET = 2


def on_call(day, member):
    return day % CYCLE == member
