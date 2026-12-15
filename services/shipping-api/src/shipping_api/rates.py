"""Rate cards: the gross price of a shipment by zone, speed and weight band
(D55)."""

import json
from bisect import bisect_left
from dataclasses import dataclass
from importlib import resources
from itertools import pairwise

CURRENCY = "EUR"
ZONES = ("DE", "EU-1", "EU-2", "EU-3")
SPEEDS = ("standard", "express")
# One thousand tonnes: a sanity bound that no order comes near.
MAX_WEIGHT_GRAMS = 1_000_000_000
# EUR 10 million in minor units: order-api refuses a quote above it
# (maxQuoteAmount in its shipping.go), so no rate card may charge more.
MAX_AMOUNT = 1_000_000_000


@dataclass(frozen=True)
class RateCards:
    """Validated rate cards: each band's upper bound in grams and, per zone
    and speed, each band's gross price in minor units."""

    bounds: list[int]
    prices: dict[str, dict[str, list[int]]]

    def amount(self, zone: str, speed: str, weight_grams: int) -> int:
        """The price of the first band that holds the weight. A weight above
        the last bound is priced from the total weight alone, as full parcels
        at the last band's price plus the band of what is left; how the goods
        are really packed is not known here."""
        prices = self.prices[zone][speed]
        heaviest = self.bounds[-1]
        full = (weight_grams - 1) // heaviest
        rest = weight_grams - full * heaviest
        return full * prices[-1] + prices[bisect_left(self.bounds, rest)]


def _object(value: object, keys: tuple[str, ...], name: str) -> dict:
    if not isinstance(value, dict) or set(value) != set(keys):
        raise ValueError(f"{name} must be an object with the keys {', '.join(keys)}")
    return value


def _positive_integers(value: object, name: str) -> list[int]:
    # A bool is an int in Python; JSON's true is not a number.
    if not (
        isinstance(value, list)
        and value
        and all(isinstance(v, int) and not isinstance(v, bool) and v > 0 for v in value)
    ):
        raise ValueError(f"{name} must be a list of positive integers")
    return value


def parse(cards: object) -> RateCards:
    """Validates rate cards as their JSON holds them, raising ValueError
    naming the first thing wrong."""
    cards = _object(cards, ("currency", "band_max_grams", "prices"), "the rate cards")
    if cards["currency"] != CURRENCY:
        raise ValueError(f"currency must be {CURRENCY}")
    bounds = _positive_integers(cards["band_max_grams"], "band_max_grams")
    if any(a >= b for a, b in pairwise(bounds)):
        raise ValueError("band_max_grams must be in strictly increasing order")
    for zone, speeds in _object(cards["prices"], ZONES, "prices").items():
        for speed, prices in _object(speeds, SPEEDS, f"prices.{zone}").items():
            name = f"prices.{zone}.{speed}"
            _positive_integers(prices, name)
            if len(prices) != len(bounds) or any(a > b for a, b in pairwise(prices)):
                raise ValueError(
                    f"{name} must hold one price per band, in non-decreasing order"
                )
    parsed = RateCards(bounds, cards["prices"])
    for zone in ZONES:
        for speed in SPEEDS:
            # No price falls as the weight grows: the heaviest costs the most.
            if parsed.amount(zone, speed, MAX_WEIGHT_GRAMS) > MAX_AMOUNT:
                raise ValueError(
                    f"prices.{zone}.{speed} must not charge more than {MAX_AMOUNT}"
                    f" for {MAX_WEIGHT_GRAMS} g"
                )
    return parsed


def load() -> RateCards:
    """The rate cards the package ships, validated."""
    text = resources.files(__package__).joinpath("rate-cards.json").read_text("utf-8")
    return parse(json.loads(text))
