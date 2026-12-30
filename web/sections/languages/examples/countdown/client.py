import asyncio

import trevrpc
from gen.countdown_pb import StartRequest
from gen.countdown_trevrpc import CountdownClient

ADDRESS = "example.com:50051"


async def main() -> None:
    async with trevrpc.Channel(ADDRESS) as channel:
        client = CountdownClient(channel)
        async with client.start(
            StartRequest(seconds=3)
        ) as ticks:
            async for tick in ticks:
                print(tick.remaining)


asyncio.run(main())
