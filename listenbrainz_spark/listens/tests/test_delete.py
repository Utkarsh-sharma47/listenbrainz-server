import os
import tempfile
import unittest
from datetime import datetime
from unittest.mock import patch

from pyspark.sql import Row

import listenbrainz_spark
from listenbrainz_spark.listens.data import filter_deleted_listens
from listenbrainz_spark.listens.delete import import_deleted_user_listen_history


def ts(day: int) -> datetime:
    return datetime(2026, 12, day)


class DeletedUserListenHistoryTestCase(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        listenbrainz_spark.init_test_session("test-deleted-user-listen-history")

    @classmethod
    def tearDownClass(cls):
        listenbrainz_spark.context.stop()

    def setUp(self):
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp_dir.cleanup)
        self.history_path = os.path.join(self.tmp_dir.name, "deleted-user-listen-history")

        hdfs_patcher = patch("listenbrainz_spark.hdfs_connection.client")
        hdfs_client = hdfs_patcher.start()
        self.addCleanup(hdfs_patcher.stop)
        hdfs_client.status.side_effect = lambda path, strict: True if os.path.exists(path) else None

    def import_history(self, rows):
        history_df = listenbrainz_spark.session.createDataFrame(
            [Row(id=i, user_id=user_id, max_created=max_created) for i, (user_id, max_created) in enumerate(rows)]
        )
        with patch("listenbrainz_spark.listens.delete.load_from_db", return_value=history_df):
            import_deleted_user_listen_history(self.tmp_dir.name)

    def test_first_import_keeps_latest_cutoff_per_user(self):
        self.import_history([(1, ts(10)), (1, ts(20)), (2, ts(5))])

        saved = listenbrainz_spark.session.read.parquet(self.history_path).collect()
        self.assertEqual(2, len(saved))
        self.assertEqual({1: ts(20), 2: ts(5)}, {row.user_id: row.max_created for row in saved})

    def test_filter_deleted_listens_after_first_import(self):
        self.import_history([(1, ts(10)), (1, ts(20))])
        listens_df = listenbrainz_spark.session.createDataFrame(
            [
                Row(listened_at=ts(1), created=ts(15), user_id=1, recording_msid="a"),
                Row(listened_at=ts(2), created=ts(25), user_id=1, recording_msid="b"),
                Row(listened_at=ts(3), created=ts(15), user_id=2, recording_msid="c"),
            ]
        )
        history_df = listenbrainz_spark.session.read.parquet(self.history_path)

        with patch("listenbrainz_spark.listens.data.get_deleted_users_listen_history_df", return_value=history_df):
            result = filter_deleted_listens(listens_df, self.tmp_dir.name)

        self.assertCountEqual(["b", "c"], [row.recording_msid for row in result.collect()])
