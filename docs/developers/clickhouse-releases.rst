User top releases
=================

Run ``python manage.py clickhouse releases --range month`` to refresh
per-user top releases. Omit ``--range`` to refresh all nine ranges.
The UTC boundaries follow :doc:`clickhouse-artists`.

Top releases read the daily counts and metadata described in
:doc:`clickhouse-recordings`, which keep the submitted release name and MBID
of every listen. They need no materialized table of their own, so
``python manage.py clickhouse init_schema`` is only needed for the recording
counts.

As in Spark, a release found in ``release_metadata_cache`` takes its title,
artist credit, artist MBIDs and cover art from MusicBrainz, so all listens of
that release count together. Other listens are grouped by the submitted release
title and artist name, compared case-insensitively, along with the release MBID
and the ordered artist MBIDs. Listens with a missing or empty title are excluded.

For each range the worker displays the lexicographically smallest remaining
combination of release title and artist name. It ranks releases by listen
count, breaking ties by title, release MBID, artist name and artist MBIDs in
descending order. Each document contains the total number of releases and up
to 1,000 releases.

The worker copies ``release_metadata_cache`` when a refresh starts. Run
``python manage.py clickhouse update_metadata_cache`` to update the
MusicBrainz fields for the next refresh. If the cache is missing, every release
uses its submitted metadata. Updating metadata does not require rebuilding the
daily counts.
