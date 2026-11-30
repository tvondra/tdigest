-- partitioned table: two partitions, each containing a t-digest with vastly
-- different compression values
CREATE TABLE combine_crash_test(k int, d tdigest) PARTITION BY LIST (k);
CREATE TABLE combine_crash_test_1 PARTITION OF combine_crash_test FOR VALUES IN (1);
CREATE TABLE combine_crash_test_2 PARTITION OF combine_crash_test FOR VALUES IN (2);

-- comp=10: BUFFER_SIZE=100 slots
INSERT INTO combine_crash_test SELECT 1, tdigest(v::float8, 10) FROM generate_series(1,100) v;

-- comp=10000: BUFFER_SIZE=100000 slots, with 10000 input values
INSERT INTO combine_crash_test SELECT 2, tdigest(v::float8, 10000) FROM generate_series(1,10000) v;

-- enough data to reliably trigger partitionwise aggregate
INSERT INTO combine_crash_test SELECT * FROM combine_crash_test;
INSERT INTO combine_crash_test SELECT * FROM combine_crash_test;
INSERT INTO combine_crash_test SELECT * FROM combine_crash_test;

ANALYZE combine_crash_test;

-- force partitionwise parallel aggregate
SET enable_partitionwise_aggregate = on;
SET max_parallel_workers_per_gather = 2;
SET parallel_leader_participation = off;
SET parallel_setup_cost = 0;
SET parallel_tuple_cost = 0;
SET min_parallel_table_scan_size = 0;

-- tdigest_combine(small, huge)
EXPLAIN (COSTS OFF)
SELECT tdigest(d) FROM combine_crash_test;

-- The digest itself can't be compared to an expected value. An aggregate
-- state takes its compression from the first digest it gets, and a combined
-- state from the first partial state it gets - i.e. from whichever of the
-- two workers finishes first. That's usually the one with the small digests,
-- as it has much less work to do, but nothing guarantees that. When the other
-- one wins, the result has compression 10000 and entirely different centroids.
--
-- So check only what does not depend on that order: all the values have to
-- be there, in a valid digest with one of the two compressions.
SELECT tdigest_count(d) AS count,
       tdigest_is_valid(d) AS valid,
       (d::json->>'compression')::int IN (10, 10000) AS compression_ok
  FROM (SELECT tdigest(d) AS d FROM combine_crash_test) AS s;

DROP TABLE combine_crash_test;
