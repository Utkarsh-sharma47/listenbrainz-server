import json
from unittest.mock import patch
from uuid import UUID

import pyarrow.parquet as pq

from listenbrainz.clickhouse.query_worker.listens.aggregates import LIVE_STREAM
from listenbrainz.clickhouse.query_worker.listens.deletions import delete_matching_listens
from listenbrainz.clickhouse.query_worker.metadata_tables import RELEASE_METADATA_CACHE
from listenbrainz.clickhouse.query_worker.releases import releases
from listenbrainz.clickhouse.query_worker.tests import ActivityTestCase, DumpImportTestCase, TEST_DATA_PATH
from listenbrainz.db import couchdb


RELEASE, UNCACHED, ARTIST = (str(UUID(int=i)) for i in range(3))


def create_release_cache(client):
    table = RELEASE_METADATA_CACHE
    client.command(f"CREATE TABLE {table.name} ({table.columns}) ENGINE = MergeTree ORDER BY {table.order_by}")


class ReleaseDumpTestCase(DumpImportTestCase):
    def test_full_and_incremental_imports_match_spark_results(self):
        self.load_spark_listens()
        create_release_cache(self.client)
        rows = pq.read_table(TEST_DATA_PATH / "release_metadata_cache.parquet")
        self.client.insert_arrow(RELEASE_METADATA_CACHE.name, rows)
        with patch.object(type(self.connection), "from_config", return_value=self.connection):
            batch, = (msg for msg in releases(["all_time"]) if msg["type"] == "clk_releases")
        expected = json.loads((TEST_DATA_PATH / "user_top_releases_output.json").read_text())
        self.assertEqual(batch["data"], expected[0]["data"])


class ReleasesTestCase(ActivityTestCase):
    query_name = "clickhouse.releases"

    def test_cached_metadata_unmapped_identity_and_deletions(self):
        create_release_cache(self.client)
        credits = [("Band", "", UUID(ARTIST))]
        self.client.insert(RELEASE_METADATA_CACHE.name, [(RELEASE, "Album", "Band", [ARTIST], credits, 1, RELEASE)],
                           column_names=["release_mbid", "release_name", "album_artist_name", "artist_credit_mbids",
                                         "artists", "caa_id", "caa_release_mbid"])
        self.client.command(f"""
            INSERT INTO listens (user_id, listened_at, recording_name, release_mbid, release_name, artist_name,
                                 artist_credit_mbids) VALUES
            (1, '2024-01-01', 'One', '{RELEASE}', 'Album (Deluxe)', 'band', []),
            (1, '2024-01-02', 'Two', '{RELEASE}', 'Album', 'Band', ['{ARTIST}']),
            (1, '2024-01-03', 'One', NULL, 'Demo', 'Band', []),
            (1, '2024-01-04', 'Two', NULL, 'DEMO', 'BAND', []),
            (1, '2024-01-05', 'One', NULL, 'Demo', 'Band', ['{ARTIST}']),
            (1, '2024-01-06', 'One', '{UNCACHED}', 'Demo', 'Band', []),
            (1, '2024-01-07', 'One', NULL, NULL, 'Band', []),
            (1, '2024-01-08', 'One', NULL, '', 'Band', [])
        """)
        doc = couchdb.fetch_exact_data(self.database_for(self.refresh(["all_time"])[-1]), "1")
        self.assertEqual(doc["count"], 4)
        unmapped = {"release_name": "Demo", "artist_name": "Band", "artists": None, "caa_id": None,
                    "caa_release_mbid": None, "listen_count": 1}
        self.assertEqual(doc["data"], [
            unmapped | {"release_name": "DEMO", "artist_name": "BAND", "release_mbid": None, "artist_mbids": [],
                        "listen_count": 2},
            {"release_name": "Album", "release_mbid": RELEASE, "artist_name": "Band", "artist_mbids": [ARTIST],
             "artists": [{"artist_credit_name": "Band", "join_phrase": "", "artist_mbid": ARTIST}],
             "caa_id": 1, "caa_release_mbid": RELEASE, "listen_count": 2},
            unmapped | {"release_mbid": UNCACHED, "artist_mbids": []},
            unmapped | {"release_mbid": None, "artist_mbids": [ARTIST]},
        ])

        # Counts keep the submitted fields, so a deletion does not depend on the cache contents.
        self.client.command(f"TRUNCATE TABLE {RELEASE_METADATA_CACHE.name}")
        delete_matching_listens(self.client, "listens", "release_name = 'Album (Deluxe)'", LIVE_STREAM)
        doc = couchdb.fetch_exact_data(self.database_for(self.refresh(["all_time"])[-1]), "1")
        self.assertEqual(doc["data"][-1],
                         unmapped | {"release_name": "Album", "release_mbid": RELEASE, "artist_mbids": [ARTIST]})

    def test_ranking_caps_rows_and_counts_all_releases(self):
        self.client.command("""
            INSERT INTO listens (user_id, listened_at, recording_name, release_name, artist_name)
            SELECT 1, toDateTime('2024-01-01'), 'Track', toString(number), 'Artist' FROM numbers(1003)
        """)
        doc = couchdb.fetch_exact_data(self.database_for(self.refresh(["all_time"])[-1]), "1")
        self.assertEqual(doc["count"], 1003)
        self.assertEqual([row["release_name"] for row in doc["data"]], sorted(map(str, range(1003)), reverse=True)[:1000])
