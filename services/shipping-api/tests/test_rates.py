"""The rate cards and the price of a shipment (D55)."""

import json
from importlib import resources

import pytest

from shipping_api import rates


def test_the_shipped_rate_cards_load(cards):
    """The file in the package passes its own validation."""
    assert cards.bounds == [1000, 5000, 10000, 31500]
    assert set(cards.prices) == set(rates.ZONES)
    assert cards.prices["DE"]["standard"] == [490, 590, 990, 1790]
    assert cards.prices["EU-3"]["express"] == [2790, 2990, 3590, 4790]


@pytest.mark.parametrize(
    "zone, speed, weight_grams, want",
    [
        ("DE", "standard", 1, 490),
        ("DE", "standard", 1000, 490),
        ("DE", "standard", 1001, 590),
        ("DE", "standard", 5000, 590),
        ("DE", "standard", 5001, 990),
        ("DE", "standard", 10000, 990),
        ("DE", "standard", 10001, 1790),
        ("DE", "standard", 31500, 1790),
        ("DE", "express", 1000, 1090),
        ("EU-1", "standard", 7500, 1390),
        ("EU-2", "express", 31500, 4290),
        # Above the last bound: full parcels, then the band of what is left.
        ("EU-3", "standard", 31501, 2790 + 1490),
        ("DE", "standard", 63000, 1790 + 1790),
        ("DE", "standard", 63001, 2 * 1790 + 490),
        ("EU-1", "express", 3 * 31500 + 5001, 3 * 3790 + 2590),
        ("DE", "standard", 1_000_000_000, 31746 * 1790 + 490),
    ],
)
def test_amount(cards, zone, speed, weight_grams, want):
    """A band holds the weights up to its bound, and a weight above the last
    bound is priced as several parcels."""
    assert cards.amount(zone, speed, weight_grams) == want


@pytest.fixture(name="parse")
def fixture_parse():
    """Parses the shipped rate cards after a change to their JSON."""
    shipped = resources.files("shipping_api").joinpath("rate-cards.json")

    def parse(change) -> rates.RateCards:
        cards = json.loads(shipped.read_text("utf-8"))
        change(cards)
        return rates.parse(cards)

    return parse


def test_equal_prices_in_neighbouring_bands_are_valid(parse):
    """Prices must not decrease, but two bands may cost the same."""
    cards = parse(lambda c: c["prices"]["DE"].update(standard=[490, 490, 990, 1790]))
    assert cards.amount("DE", "standard", 1001) == 490


def test_the_dearest_quote_may_be_order_apis_limit(parse):
    """order-api accepts a quote of exactly its limit, and so do the cards:
    1,000,000,000 g is 31,746 full parcels and one of 1,000 g."""
    cards = parse(
        lambda c: c["prices"]["EU-2"].update(express=[1000, 1000, 1000, 31500])
    )
    assert cards.amount("EU-2", "express", rates.MAX_WEIGHT_GRAMS) == rates.MAX_AMOUNT


def test_rate_cards_that_could_charge_above_order_apis_limit_are_refused(parse):
    """One cent above the limit for the heaviest weight stops the service,
    naming the zone and speed."""
    with pytest.raises(ValueError, match="prices.EU-2.express must not charge more"):
        parse(lambda c: c["prices"]["EU-2"].update(express=[1001, 1001, 1001, 31500]))


@pytest.mark.parametrize(
    "change, want_error",
    [
        (lambda c: c.update(currency="USD"), "currency must be EUR"),
        (lambda c: c.pop("currency"), "the rate cards must be an object with"),
        (lambda c: c.update(comment="x"), "the rate cards must be an object with"),
        (lambda c: c.update(band_max_grams=[]), "band_max_grams must be a list"),
        (lambda c: c.update(band_max_grams="1000"), "band_max_grams must be a list"),
        (
            lambda c: c.update(band_max_grams=[0, 5000, 10000, 31500]),
            "band_max_grams must be a list of positive integers",
        ),
        (
            lambda c: c.update(band_max_grams=[1000, 5000.5, 10000, 31500]),
            "band_max_grams must be a list of positive integers",
        ),
        (
            lambda c: c.update(band_max_grams=[True, 5000, 10000, 31500]),
            "band_max_grams must be a list of positive integers",
        ),
        (
            lambda c: c.update(band_max_grams=[1000, 1000, 10000, 31500]),
            "band_max_grams must be in strictly increasing order",
        ),
        (
            lambda c: c.update(band_max_grams=[5000, 1000, 10000, 31500]),
            "band_max_grams must be in strictly increasing order",
        ),
        (lambda c: c.update(prices=[]), "prices must be an object with"),
        (lambda c: c["prices"].pop("EU-3"), "prices must be an object with"),
        (
            lambda c: c["prices"].update(UK=c["prices"]["DE"]),
            "prices must be an object with",
        ),
        (
            lambda c: c["prices"]["DE"].pop("express"),
            "prices.DE must be an object with",
        ),
        (
            lambda c: c["prices"]["DE"].update(overnight=[1, 2, 3, 4]),
            "prices.DE must be an object with",
        ),
        (
            lambda c: c["prices"]["EU-1"].update(standard=[890, 990, 1390]),
            "prices.EU-1.standard must hold one price per band",
        ),
        (
            lambda c: c["prices"]["EU-1"].update(standard=[1, 2, 3, 4, 5]),
            "prices.EU-1.standard must hold one price per band",
        ),
        (
            lambda c: c["prices"]["EU-1"].update(express=[1990, 1790, 2590, 3790]),
            "prices.EU-1.express must hold .* in non-decreasing order",
        ),
        (
            lambda c: c["prices"]["EU-1"].update(express=[0, 1990, 2590, 3790]),
            "prices.EU-1.express must be a list of positive integers",
        ),
        (
            lambda c: c["prices"]["EU-1"].update(express=[17.9, 1990, 2590, 3790]),
            "prices.EU-1.express must be a list of positive integers",
        ),
    ],
)
def test_invalid_rate_cards_are_refused(parse, change, want_error):
    """Anything but EUR, increasing bounds, the four zones and two speeds and
    one price per band stops the service at startup."""
    with pytest.raises(ValueError, match=want_error):
        parse(change)


@pytest.mark.parametrize("cards", [[], "EUR", None])
def test_anything_but_an_object_is_refused(cards):
    """JSON that is no object holds no rate cards."""
    with pytest.raises(ValueError, match="the rate cards must be an object"):
        rates.parse(cards)
