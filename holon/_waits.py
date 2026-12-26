from __future__ import annotations

import asyncio
import random


class Waits:
    """Growing waits between attempts, spread out so that clients of one server do not return together."""

    def __init__(self) -> None:
        self.count = 0

    async def next(self) -> None:
        longest = min(0.5 * 2 ** min(self.count, 6), 30)
        self.count += 1
        await asyncio.sleep(random.uniform(longest / 2, longest))
