"""Focused regressions for Iceberg layout and OSC index maintenance."""

from unittest.mock import MagicMock

import pytest

from kryptosm import iceberg, osc
from tests import create_spark_session_for_testing


def test_range_tables_set_iceberg_write_order_and_bloom_budget():
    spark = MagicMock()
    config = iceberg.TableConfig(distribution_mode="range", bloom_filter_max_bytes=8192)

    iceberg.create_nodes_table(spark, "cat.db.nodes", config=config)
    iceberg.create_index_tables(
        spark, "cat.db.node_to_ways", "cat.db.way_to_relations",
        node_to_relations="cat.db.node_to_relations",
        relation_to_relations="cat.db.relation_to_relations", config=config,
    )
    iceberg.create_osc_archive_table(spark, "cat.db.osc_changes", config=config)

    queries = [call.args[0] for call in spark.sql.call_args_list]
    assert "ALTER TABLE cat.db.nodes WRITE ORDERED BY id" in queries
    assert "ALTER TABLE cat.db.node_to_ways WRITE ORDERED BY node_id" in queries
    assert "ALTER TABLE cat.db.way_to_relations WRITE ORDERED BY way_id" in queries
    assert "ALTER TABLE cat.db.node_to_relations WRITE ORDERED BY node_id" in queries
    assert "ALTER TABLE cat.db.relation_to_relations WRITE ORDERED BY child_relation_id" in queries
    assert "ALTER TABLE cat.db.osc_changes WRITE ORDERED BY id" in queries
    creates = [query for query in queries if "CREATE TABLE " in query]
    assert len(creates) == 6
    for query in creates:
        assert "'write.parquet.bloom-filter-max-bytes'='8192'" in query
        assert "write.parquet.bloom-filter-max-bytes.column." not in query
        assert "write.sort-order" not in query


def test_non_range_tables_do_not_set_write_order():
    spark = MagicMock()
    iceberg.create_nodes_table(
        spark, "cat.db.nodes", config=iceberg.TableConfig(distribution_mode="none")
    )
    assert not any("WRITE ORDERED BY" in call.args[0] for call in spark.sql.call_args_list)


@pytest.mark.parametrize(
    "section,osm_type,refresh_names,args",
    [
        (
            "_apply_way_section", "way", ["refresh_node_to_ways"],
            ("ways", "nodes", "node_to_ways", "osc", None, False),
        ),
        (
            "_apply_relation_section", "relation",
            ["refresh_way_to_relations", "refresh_node_to_relations",
             "refresh_relation_to_relations"],
            ("relations", "ways", "nodes", "way_to_relations", "node_to_relations",
             "relation_to_relations", "osc", None, False),
        ),
    ],
)
def test_index_refresh_uses_direct_upserts_and_deletes(
    monkeypatch, section, osm_type, refresh_names, args
):
    spark = MagicMock()
    for name in (
        "load_with_geom", "all_dirty_ways", "build_way_linestrings",
        "promote_closed_ways_to_areas", "prepare_for_iceberg", "merge_upsert_delete",
        "all_dirty_relations", "relations_need_geometry", "construct_multipolygon",
        "relation_merge_geometry_data",
    ):
        monkeypatch.setattr(osc, name, MagicMock())
    refreshes = [MagicMock() for _ in refresh_names]
    for name, refresh in zip(refresh_names, refreshes):
        monkeypatch.setattr(osc, name, refresh)

    getattr(osc, section)(spark, *args)

    view_name = f"_changed_{osm_type}_ids"
    view_calls = [
        call.args[0] for call in spark.sql.call_args_list
        if f"FROM osc_{osm_type}_upserts" in call.args[0]
        and f"FROM osc_{osm_type}_deletes" in call.args[0]
    ]
    assert len(view_calls) == 1
    assert "UNION" in view_calls[0]
    assert f"dirty_{osm_type}" not in view_calls[0]
    spark.sql.return_value.createOrReplaceTempView.assert_any_call(view_name)
    for refresh in refreshes:
        assert refresh.call_count == 1
        assert refresh.call_args.args[-1] == view_name
    assert not any("DELETE FROM" in call.args[0] for call in spark.sql.call_args_list)


@pytest.mark.integration
def test_index_refresh_replaces_direct_edges_and_is_replayable(tmp_path):
    spark = create_spark_session_for_testing(str(tmp_path / "warehouse"), parallelism=2)
    n2w = "hadoop_catalog.refresh_test.node_to_ways"
    w2r = "hadoop_catalog.refresh_test.way_to_relations"
    n2r = "hadoop_catalog.refresh_test.node_to_relations"
    r2r = "hadoop_catalog.refresh_test.relation_to_relations"
    try:
        iceberg.create_index_tables(
            spark, n2w, w2r, n2r, r2r,
            config=iceberg.TableConfig(distribution_mode="none", bloom_filter_enabled=False),
        )

        def parents(values):
            spark.sql(f"""
                SELECT CAST(id AS BIGINT) AS id, array(CAST(child AS BIGINT)) AS refs
                FROM VALUES {values} AS v(id, child)
            """).createOrReplaceTempView("test_ways")
            spark.sql(f"""
                SELECT CAST(id AS BIGINT) AS id, map('type', 'multipolygon') AS tags,
                       array(
                           named_struct('type', 'way', 'ref', CAST(child AS BIGINT), 'role', ''),
                           named_struct('type', 'node', 'ref', CAST(child AS BIGINT), 'role', ''),
                           named_struct('type', 'relation', 'ref', CAST(child AS BIGINT), 'role', '')
                       ) AS members
                FROM VALUES {values} AS v(id, child)
            """).createOrReplaceTempView("test_relations")

        parents("(10, 1), (20, 2), (30, 3)")
        iceberg.populate_node_to_ways(spark, "test_ways", n2w)
        iceberg.populate_way_to_relations(spark, "test_relations", w2r)
        iceberg.populate_node_to_relations(spark, "test_relations", n2r)
        iceberg.populate_relation_to_relations(spark, "test_relations", r2r)

        # Parent 10 changes members, 20 is deleted, and 30 only has a
        # dependent geometry change. Replay the refresh after a partial apply.
        parents("(10, 4), (30, 3)")
        spark.sql("SELECT CAST(id AS BIGINT) AS id FROM VALUES (10), (20) AS v(id)") \
            .createOrReplaceTempView("changed_parent_ids")
        for _ in range(2):
            iceberg.refresh_node_to_ways(spark, "test_ways", n2w, "changed_parent_ids")
            iceberg.refresh_way_to_relations(spark, "test_relations", w2r, "changed_parent_ids")
            iceberg.refresh_node_to_relations(spark, "test_relations", n2r, "changed_parent_ids")
            iceberg.refresh_relation_to_relations(
                spark, "test_relations", r2r, "changed_parent_ids"
            )
            for table in (n2w, w2r, n2r, r2r):
                assert {tuple(row) for row in spark.table(table).collect()} == {(4, 10), (3, 30)}
    finally:
        spark.stop()
