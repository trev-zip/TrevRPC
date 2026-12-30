import asyncio

import trevrpc
from gen.weather_pb import GetForecastRequest
from gen.weather_trevrpc import WeatherClient

ADDRESS = "example.com:50051"


async def main() -> None:
    async with trevrpc.Channel(ADDRESS) as channel:
        client = WeatherClient(channel)
        forecast = await client.get_forecast(
            GetForecastRequest(city="Oslo")
        )
        print(f"{forecast.summary}, {forecast.celsius} °C")


asyncio.run(main())
