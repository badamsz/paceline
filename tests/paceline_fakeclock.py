"""A fake clock for the paceline tests (not conftest.py: vulndash's tests have one)."""


class Clock:
    """A fake monotonic clock whose sleep moves time on."""

    def __init__(self, t: float = 1000.0):
        self.t = t
        self.slept: list[float] = []

    def __call__(self) -> float:
        return self.t

    def sleep(self, s: float) -> None:
        self.slept.append(s)
        self.t += s

    async def asleep(self, s: float) -> None:
        self.sleep(s)
