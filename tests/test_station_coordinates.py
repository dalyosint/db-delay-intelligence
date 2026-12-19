import pytest

from ingestion.station_coordinates import main, normalize_eva, parse_rows

WIKIDATA_CSV = """eva,lat,lon
8000207,5.0943E1,6.95861E0
8000207,50.0,7.0
5401419,50.75,14.07
08000105,50.107155,8.663789
"""


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("8000207", "08000207"),
        ("08000207", "08000207"),
        (" 8011160 ", "08011160"),
        ("5401419", None),
        ("80", None),
    ],
)
def test_normalize_eva(raw, expected):
    assert normalize_eva(raw) == expected


def test_parse_keeps_german_first_coordinate_sorted():
    assert parse_rows(WIKIDATA_CSV) == [("08000105", 50.10715, 8.66379), ("08000207", 50.943, 6.95861)]


def test_main_writes_seed(tmp_path):
    class FakeSession:
        def get(self, url, params, headers, timeout):
            assert "P954" in params["query"]
            return type("R", (), {"text": WIKIDATA_CSV, "raise_for_status": lambda self: None})()

    out = tmp_path / "seed.csv"
    assert main(["--out", str(out)], session=FakeSession()) == 2
    assert out.read_text().splitlines() == [
        "eva,lat,lon",
        "08000105,50.10715,8.66379",
        "08000207,50.943,6.95861",
    ]
