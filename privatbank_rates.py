import aiohttp
import asyncio
import argparse
import json
from datetime import datetime, timedelta
from typing import List, Dict, Any, Set


class PrivatbankAPIClient:
    """
    Class for getting exchange rates from the PrivatBank API.
    """
    BASE_URL = "https://api.privatbank.ua/p24api/exchange_rates?json&date="

    def __init__(self, session: aiohttp.ClientSession):
        self.session = session

    async def fetch_exchange_rates(self, date: datetime) -> Dict[str, Any]:
        """
        Get currency rates for a specific date.
        """
        url = self.BASE_URL + date.strftime("%d.%m.%Y")
        try:
            async with self.session.get(url) as response:
                if response.status != 200:
                    raise Exception(f"HTTP Error: {response.status}")
                data = await response.json()
                return data
        except aiohttp.ClientError as e:
            raise Exception(f"Network error: {e}")
        except Exception as e:
            raise Exception(f"Failed to fetch exchange rates: {e}")


class CurrencyParser:
    """
    Class for filtering currency exchange data by specified target currencies.
    """
    @staticmethod
    def extract_relevant_rates(data: Dict[str, Any], target_currencies: Set[str]) -> Dict[str, Dict[str, Dict[str, float]]]:
        result = {}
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
            result[date] = day_rates
        return result


async def get_exchange_rates_for_last_days(days: int, currencies: Set[str]) -> List[Dict[str, Any]]:
    if days > 10 or days < 1:
        raise ValueError("You can only request a course for the last 1-10 days!")

    results = []
    async with aiohttp.ClientSession() as session:
        client = PrivatbankAPIClient(session)
        parser = CurrencyParser()
        for i in range(days):
            date = datetime.now() - timedelta(days=i)
            try:
                raw_data = await client.fetch_exchange_rates(date)
                filtered = parser.extract_relevant_rates(raw_data, currencies)
                if filtered:
                    results.append(filtered)
            except Exception as e:
                print(f"Error for date {date.strftime('%d.%m.%Y')}: {e}")
    return results


def parse_args():
    parser = argparse.ArgumentParser(description="Fetch PrivatBank exchange rates for last days")
    parser.add_argument("days", type=int, choices=range(1, 11), help="Number of days (1-10) to get exchange rates for")
    parser.add_argument("--currencies", "-c", nargs="*", default=["EUR", "USD"], help="List of currency codes (default: EUR USD)")
    return parser.parse_args()


def main():
    args = parse_args()
    days = args.days
    currencies = set(map(str.upper, args.currencies))
    try:
        results = asyncio.run(get_exchange_rates_for_last_days(days, currencies))
        print(json.dumps(results, indent=2, ensure_ascii=False))
    except ValueError as e:
        print(e)


if __name__ == "__main__":
    main()
