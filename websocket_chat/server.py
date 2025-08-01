import asyncio
import logging
import websockets
import names
import aiohttp
import aiofile
from aiopath import AsyncPath
from websockets.legacy.server import WebSocketServerProtocol
from websockets.exceptions import ConnectionClosedOK
from datetime import datetime, timedelta
from typing import Dict, Any


logging.basicConfig(level=logging.INFO)
LOG_FILE = AsyncPath("exchange_commands.log")


class PrivatbankAPIClient:
    """
    Class for getting exchange rates from the PrivatBank API.
    """
    BASE_URL = "https://api.privatbank.ua/p24api/exchange_rates?json&date="

    def __init__(self, session: aiohttp.ClientSession):
        self.session = session

    async def fetch_exchange_rates(self, date: datetime) -> Dict[str, Any]:
        url = self.BASE_URL + date.strftime("%d.%m.%Y")
        async with self.session.get(url) as response:
            response.raise_for_status()
            return await response.json()


class CurrencyParser:
    """
    Class for filtering currency exchange data by specified target currencies.
    """
    @staticmethod
    def extract_relevant_rates(data: Dict[str, Any], target_currencies: set) -> Dict[str, Dict[str, Dict[str, float]]]:
        date = data.get("date")
        exchange_rates = data.get("exchangeRate", [])
        day_rates = {}
        for rate in exchange_rates:
            currency = rate.get("currency")
            if currency in target_currencies:
                day_rates[currency] = {
                    "sale": rate.get("saleRate", rate.get("saleRateNB")),
                    "purchase": rate.get("purchaseRate", rate.get("purchaseRateNB"))
                }
        if day_rates:
            return {date: day_rates}
        return {}


class Server:
    clients = set()

    async def register(self, ws: WebSocketServerProtocol):
        ws.name = names.get_full_name()
        self.clients.add(ws)
        logging.info(f'{ws.remote_address} connects')

    async def unregister(self, ws: WebSocketServerProtocol):
        self.clients.remove(ws)
        logging.info(f'{ws.remote_address} disconnects')

    async def send_to_clients(self, message: str):
        if self.clients:
            [await client.send(message) for client in self.clients]

    async def ws_handler(self, ws: WebSocketServerProtocol):
        await self.register(ws)
        try:
            await self.distribute(ws)
        except ConnectionClosedOK:
            pass
        finally:
            await self.unregister(ws)

    async def distribute(self, ws: WebSocketServerProtocol):
        async for message in ws:
            parts = message.strip().split()
            if parts and parts[0] == "exchange":
                await self.handle_exchange_command(ws, message)
            else:
                await self.send_to_clients(f"{ws.name}: {message}")

    async def handle_exchange_command(self, ws: WebSocketServerProtocol, command: str):
        parts = command.strip().split()
        days = 1
        currencies = {"EUR", "USD"}

        if len(parts) >= 2:
            if parts[1].isdigit():
                days = int(parts[1])
                if days < 1 or days > 10:
                    await ws.send("Error: days must be between 1 and 10!")
                    return
                if len(parts) > 2:
                    currencies = set(c.upper() for c in parts[2:])
            else:
                # If the second argument is not a number, we assume that these are currencies (default days=1)
                currencies = set(c.upper() for c in parts[1:])

        # Logging
        async with aiofile.AIOFile(LOG_FILE, "a") as afp:
            now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            await afp.write(f"{now_str} - {ws.name} requested exchange {days} days for {', '.join(currencies)}\n")

        async with aiohttp.ClientSession() as session:
            client = PrivatbankAPIClient(session)
            parser = CurrencyParser()
            results = []
            for i in range(days):
                date = datetime.now() - timedelta(days=i)
                try:
                    data = await client.fetch_exchange_rates(date)
                    filtered = parser.extract_relevant_rates(data, currencies)
                    if filtered:
                        results.append(filtered)
                except Exception as e:
                    await ws.send(f"Error fetching data for {date.strftime('%d.%m.%Y')}: {e}")
                    return

            msg_lines = []
            for day_data in results:
                for date_str, rates in day_data.items():
                    msg_lines.append(f"Date: {date_str}")
                    for curr, val in rates.items():
                        msg_lines.append(f"  {curr}: sale={val['sale']}, purchase={val['purchase']}")
            message = "\n".join(msg_lines) if msg_lines else "No data found!"
            await self.send_to_clients(f"Exchange rates:\n{message}")


async def main():
    server = Server()
    async with websockets.serve(server.ws_handler, 'localhost', 8080):
        await asyncio.Future()  # run forever


if __name__ == '__main__':
    asyncio.run(main())