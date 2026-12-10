"""Integration tests for dataset plugins.

Verifies that each plugin satisfies the Dataset protocol and can
create databases + insert data into a real ClickHouse instance.
"""

from __future__ import annotations

from collections.abc import Generator

import pytest
from clickhouse_driver import Client

from clickhouse_image import configured_clickhouse_is_before
from data_utils.tables import (
    Dataset, InsertConfig, InsertMode, QuerySet,
    SyntheticData, NycTaxi, UkHousePrices, WebAnalytics,
)


# ── Protocol conformance ───────────────────────────────────────────


# Instantiate with minimal config (no caps = plain MergeTree)
ALL_DATASETS: list[Dataset] = [
    SyntheticData(),
    NycTaxi(),
    UkHousePrices(),
    WebAnalytics(),
]


@pytest.mark.parametrize("dataset", ALL_DATASETS, ids=lambda ds: type(ds).__name__)
def test_satisfies_protocol(dataset: Dataset) -> None:
    """Each plugin instance must satisfy the runtime-checkable Dataset."""
    assert isinstance(dataset, Dataset)


@pytest.mark.parametrize("dataset", ALL_DATASETS, ids=lambda ds: type(ds).__name__)
def test_has_required_attrs(dataset: Dataset) -> None:
    """Each plugin must declare name and flag."""
    assert isinstance(dataset.name, str) and dataset.name
    assert isinstance(dataset.flag, str) and dataset.flag


# ── Integration tests (one per dataset) ───────────────────────────

SMALL_CONFIG = InsertConfig(rows=1000, partitions=1, batch_size=500)
requires_production_json = pytest.mark.skipif(
    configured_clickhouse_is_before(25, 3),
    reason="Native JSON is experimental before ClickHouse 25.3",
)


class TestSyntheticData:
    @pytest.fixture(autouse=True)
    def setup(self, client: Client) -> Generator[None]:
        self.dataset = SyntheticData()
        self.client = client
        yield
        client.execute("DROP TABLE IF EXISTS synthetic_data.user_tiers SYNC")
        client.execute("DROP TABLE IF EXISTS synthetic_data.events SYNC")
        client.execute("DROP DATABASE IF EXISTS synthetic_data SYNC")

    def test_create_and_insert(self) -> None:
        self.dataset.create(self.client)
        self.dataset.insert(self.client, SMALL_CONFIG)
        rows: int = self.client.execute("SELECT count() FROM synthetic_data.events")[0][0]
        assert rows == SMALL_CONFIG.rows

    def test_drop(self) -> None:
        self.dataset.create(self.client)
        self.dataset.drop(self.client)
        dbs: list[str] = [r[0] for r in self.client.execute("SHOW DATABASES")]
        assert "synthetic_data" not in dbs


class TestNycTaxi:
    @pytest.fixture(autouse=True)
    def setup(self, client: Client) -> Generator[None]:
        self.dataset = NycTaxi()
        self.client = client
        yield
        client.execute("DROP TABLE IF EXISTS nyc_taxi.locations SYNC")
        client.execute("DROP TABLE IF EXISTS nyc_taxi.trips SYNC")
        client.execute("DROP DATABASE IF EXISTS nyc_taxi SYNC")

    def test_create_and_insert(self) -> None:
        self.dataset.create(self.client)
        self.dataset.insert(self.client, SMALL_CONFIG)
        rows: int = self.client.execute("SELECT count() FROM nyc_taxi.trips")[0][0]
        assert rows == SMALL_CONFIG.rows


class TestUkHousePrices:
    @pytest.fixture(autouse=True)
    def setup(self, client: Client) -> Generator[None]:
        self.dataset = UkHousePrices()
        self.client = client
        yield
        client.execute("DROP TABLE IF EXISTS uk_price_paid.uk_price_paid SYNC")
        client.execute("DROP DATABASE IF EXISTS uk_price_paid SYNC")

    def test_create_and_insert(self) -> None:
        self.dataset.create(self.client)
        self.dataset.insert(self.client, SMALL_CONFIG)
        rows: int = self.client.execute("SELECT count() FROM uk_price_paid.uk_price_paid")[0][0]
        assert rows == SMALL_CONFIG.rows


class TestWebAnalytics:
    @pytest.fixture(autouse=True)
    def setup(self, client: Client) -> Generator[None]:
        self.dataset = WebAnalytics()
        self.client = client
        yield
        client.execute("DROP TABLE IF EXISTS web_analytics.pageviews SYNC")
        client.execute("DROP DATABASE IF EXISTS web_analytics SYNC")

    @requires_production_json
    def test_create_and_insert(self) -> None:
        self.dataset.create(self.client)
        self.dataset.insert(self.client, SMALL_CONFIG)
        rows: int = self.client.execute("SELECT count() FROM web_analytics.pageviews")[0][0]
        assert rows == SMALL_CONFIG.rows

    @requires_production_json
    def test_payload_columns_compare_json_storage_profiles(self) -> None:
        self.dataset.create(self.client)
        self.dataset.insert(self.client, SMALL_CONFIG)

        column_types: dict[str, str] = dict(self.client.execute(
            """
            SELECT name, type
            FROM system.columns
            WHERE database = 'web_analytics'
              AND table = 'pageviews'
              AND name LIKE 'payload%'
            """
        ))
        assert column_types["payload_string"] == "String"
        for limit in (8, 32, 64, 128):
            column_type = column_types[f"payload_json_paths_{limit}"]
            assert column_type.startswith("JSON(")
            assert f"max_dynamic_paths={limit}," in column_type

        source_count: int = self.client.execute(
            """
            SELECT count()
            FROM web_analytics.pageviews
            WHERE payload_json_paths_64.campaign.source IS NOT NULL
              AND payload_json_paths_64.campaign.source = payload_json_paths_8.campaign.source
              AND position(payload_string, '"campaign"') > 0
            """
        )[0][0]
        assert source_count == SMALL_CONFIG.rows

        # Top-level paths: 11 fixed + exp_0..49 + flag_0..38 = at most 100
        paths: int = self.client.execute(
            "SELECT length(groupUniqArrayArray(JSONAllPaths(payload_json_paths_128))) FROM web_analytics.pageviews"
        )[0][0]
        assert 11 < paths <= 100

        # meta.mixed_value holds several types; items is an array of nested JSON objects
        mixed_types: int = self.client.execute(
            "SELECT uniqExact(dynamicType(payload_json_paths_128.meta.mixed_value)) FROM web_analytics.pageviews"
        )[0][0]
        assert mixed_types > 1
        items_type: str = self.client.execute(
            "SELECT dynamicType(payload_json_paths_128.items) FROM web_analytics.pageviews LIMIT 1"
        )[0][0]
        # Nested objects get max_dynamic_paths / 4 and max_dynamic_types / 2 (128 / 4, 8 / 2)
        assert items_type.startswith("Array(JSON(")
        assert "max_dynamic_paths=32" in items_type and "max_dynamic_types=4" in items_type

        lcp_type: str = self.client.execute(
            "SELECT toTypeName(payload_json_paths_64.metrics.lcp_ms) FROM web_analytics.pageviews LIMIT 1"
        )[0][0]
        assert lcp_type == "UInt32"


# ── InsertConfig defaults ──────────────────────────────────────────


def test_insert_config_defaults() -> None:
    cfg = InsertConfig(rows=100, partitions=1, batch_size=50)
    assert cfg.mode is InsertMode.RESUME
    assert cfg.throttle_min == 0.0
    assert cfg.throttle_max == 0.0


def test_insert_config_frozen() -> None:
    cfg = InsertConfig(rows=100, partitions=1, batch_size=50)
    with pytest.raises(AttributeError):
        cfg.rows = 200  # type: ignore[misc]


# ── QuerySet tests ─────────────────────────────────────────────────


@pytest.mark.parametrize("dataset", ALL_DATASETS, ids=lambda ds: type(ds).__name__)
def test_queries_returns_queryset(dataset: Dataset) -> None:
    """Each dataset's queries property must return a QuerySet."""
    qs: QuerySet = dataset.queries
    assert isinstance(qs, QuerySet)


@pytest.mark.parametrize("dataset", ALL_DATASETS, ids=lambda ds: type(ds).__name__)
def test_queries_not_empty(dataset: Dataset) -> None:
    """Each dataset should provide at least some queries."""
    qs: QuerySet = dataset.queries
    total = len(qs.slow) + len(qs.fast) + len(qs.pk_generators) + len(qs.join_generators) + len(qs.settings_generators)
    assert total > 0, f"{type(dataset).__name__} has no queries"


@pytest.mark.parametrize("dataset", ALL_DATASETS, ids=lambda ds: type(ds).__name__)
def test_generators_return_sql(dataset: Dataset) -> None:
    """All query generators must return non-empty SQL strings."""
    qs: QuerySet = dataset.queries
    for gen in qs.pk_generators + qs.join_generators + qs.settings_generators:
        sql: str = gen()
        assert isinstance(sql, str) and sql.strip()
