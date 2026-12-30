import asyncio

import trevrpc
from gen.parrot_pb import Phrase
from gen.parrot_trevrpc import ParrotClient

ADDRESS = "example.com:50051"


async def main() -> None:
    async with trevrpc.Channel(ADDRESS) as channel:
        client = ParrotClient(channel)
        async with client.repeat() as call:
            for text in ("hello", "pretty bird"):
                await call.send(Phrase(text=text))
                if reply := await call.recv():
                    print(reply.text)
            await call.close_send()
            # The call succeeded once its replies end.
            await call.recv()


asyncio.run(main())
