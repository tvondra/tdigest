-- Regression test for adding a value with a count exceeding BUFFER_SIZE in
-- tdigest_add_double_count(), then estimating ranks from the digest.
--
-- Adding the values one by one would mean too many compactions, so counts
-- larger than the buffer (BUFFER_SIZE = 10 * compression, i.e. 100 for the
-- smallest compression) are added as pre-generated centroids instead.
-- The two paths can give different estimates for multiple distinct values.

-- a single distinct value, so the result is exact on both sides of the
-- BUFFER_SIZE threshold
SELECT tdigest_percentile_of(tdigest(v, 100::bigint, 10), ARRAY[1.0]) FROM (VALUES (1.0)) AS t(v);
SELECT tdigest_percentile_of(tdigest(v, 101::bigint, 10), ARRAY[1.0]) FROM (VALUES (1.0)) AS t(v);
SELECT tdigest_percentile_of(tdigest(v, 1000000::bigint, 10), ARRAY[1.0]) FROM (VALUES (1.0)) AS t(v);

-- two distinct values, with the counts at and just above the
-- threshold
SELECT tdigest_percentile_of(tdigest(v, 100::bigint, 10), ARRAY[1.0, 2.0]) FROM (VALUES (1.0), (2.0)) AS t(v);
SELECT tdigest_percentile_of(tdigest(v, 101::bigint, 10), ARRAY[1.0, 2.0]) FROM (VALUES (1.0), (2.0)) AS t(v);

-- a larger compression means a larger buffer, so the very same count now
-- goes through the one-by-one path
SELECT tdigest_percentile_of(tdigest(v, 101::bigint, 100), ARRAY[1.0, 2.0]) FROM (VALUES (1.0), (2.0)) AS t(v);
