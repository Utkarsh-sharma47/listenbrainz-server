"""Per-user top releases from the daily recording counts and MusicBrainz release metadata."""
from itertools import groupby
from operator import itemgetter

from more_itertools import chunked

from listenbrainz.clickhouse.query_worker.listens.aggregate_tables import DAILY_RECORDING_COUNTS
from listenbrainz.clickhouse.query_worker.listens.aggregates import temporary_table
from listenbrainz.clickhouse.query_worker.metadata_tables import RELEASE_METADATA_CACHE
from listenbrainz.clickhouse.query_worker.top_entities import metadata_cache_snapshot, refresh_top_entities


# Recording counts keep the submitted release fields, so releases need no aggregate of their own.
TOP_RELEASES = """
    ENGINE = Memory AS
    WITH counts AS (
        SELECT user_id, recording_id, sum(listen_count) AS listens
          FROM user_recording_stats_daily
         WHERE user_id IN {users:Array(UInt32)} AND day >= {start:Date} AND day < {end:Date}
         GROUP BY user_id, recording_id
        HAVING listens > 0
    ), submitted AS (
        SELECT user_id, release_name, release_mbid, artist_name, artist_mbids, listens
          FROM counts ANY LEFT JOIN (
              SELECT recording_id, release_name, release_mbid, artist_name, artist_mbids, true AS matched
                FROM recording_metadata
               WHERE recording_id IN (SELECT recording_id FROM counts)
          ) AS metadata USING (recording_id)
         WHERE NOT throwIf(matched = 0, 'Missing metadata for a counted recording')
    ), resolved AS (
        -- As in Spark, a release in the cache takes its title and artist credit from MusicBrainz.
        SELECT user_id, release_mbid, listens, cached, artists, caa_id, caa_release_mbid,
               if(cached, cached_name, release_name) AS name, if(cached, cached_credit, artist_name) AS credit,
               if(cached, cached_mbids, artist_mbids) AS mbids
          FROM submitted ANY LEFT JOIN (
              SELECT release_mbid, release_name AS cached_name, album_artist_name AS cached_credit,
                     artist_credit_mbids AS cached_mbids, artists, caa_id, caa_release_mbid, true AS cached
                FROM stats_release_metadata_cache
               WHERE release_mbid IN (SELECT release_mbid FROM submitted)
          ) AS cache USING (release_mbid)
         WHERE notEmpty(name)
    ), releases AS (
        WITH min((name, credit)) AS names
        SELECT user_id, names.1 AS title, release_mbid, names.2 AS artist, mbids, any(cached) AS matched,
               any(artists) AS credits, any(caa_id) AS cover_id, any(caa_release_mbid) AS cover_mbid,
               sum(listens) AS plays
          FROM resolved
         GROUP BY user_id, lowerUTF8(name), release_mbid, lowerUTF8(credit), mbids
    )
    SELECT *, count() OVER (PARTITION BY user_id) AS total,
           row_number() OVER (PARTITION BY user_id ORDER BY plays DESC, title DESC,
               toString(release_mbid) DESC NULLS LAST, artist DESC, arrayMap(id -> toString(id), mbids) DESC
           ) AS position
      FROM releases
   QUALIFY position <= 1000
"""

RELEASE_ROWS = """
    SELECT user_id, total, plays, title, release_mbid, artist, mbids, matched, credits, cover_id, cover_mbid
      FROM top_releases
     ORDER BY user_id, position
"""


def _release_metadata(client):
    return metadata_cache_snapshot(client, RELEASE_METADATA_CACHE)


def _release_rows(client, users, start, end):
    for batch in chunked(users, 100):
        params = {"users": batch, "start": start.date(), "end": end.date()}
        with temporary_table(client, "top_releases", TOP_RELEASES, params), \
                client.query_rows_stream(RELEASE_ROWS, query_formats={"UUID": "string"}) as rows:
            for user_id, records in groupby(rows, itemgetter(0)):
                data = []
                for _, total, plays, title, mbid, artist, mbids, matched, artists, caa_id, caa_mbid in records:
                    data.append({"listen_count": plays, "release_name": title, "release_mbid": mbid,
                                 "artist_name": artist, "artist_mbids": mbids,
                                 "artists": artists if matched else None,
                                 "caa_id": caa_id, "caa_release_mbid": caa_mbid})
                yield {"user_id": user_id, "count": total, "data": data}


def releases(stats_ranges=None, incremental=False):
    yield from refresh_top_entities("releases", stats_ranges, DAILY_RECORDING_COUNTS, _release_metadata,
                                    _release_rows, incremental)
