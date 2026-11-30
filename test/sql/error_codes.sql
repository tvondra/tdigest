-- An invalid argument is a mistake of the user, so it has to be reported
-- with a proper error code. A plain elog(ERROR) reports an internal error
-- (XX000) instead, which makes it impossible to tell a bad percentile from
-- an actual bug, e.g. in an exception handler.
--
-- The messages are checked by the tests of the individual functions, this
-- only looks at the error codes.

CREATE FUNCTION tdigest_error_code(p_stmt text) RETURNS text
LANGUAGE plpgsql AS $$
BEGIN
    EXECUTE p_stmt;
    RETURN 'no error';
EXCEPTION WHEN OTHERS THEN
    RETURN SQLSTATE;
END;
$$;

CREATE TABLE tdigest_error_codes (id int, stmt text);

INSERT INTO tdigest_error_codes VALUES
    -- percentiles
    ( 1, $$SELECT tdigest_percentile(d, 1.5) FROM tdigest_error_digest$$),
    ( 2, $$SELECT tdigest_percentile(d, ARRAY[0.5, -0.1]) FROM tdigest_error_digest$$),
    -- trim thresholds
    ( 3, $$SELECT tdigest_avg(d, -0.5, 1.0) FROM tdigest_error_digest$$),
    ( 4, $$SELECT tdigest_sum(d, 0.0, 1.5) FROM tdigest_error_digest$$),
    ( 5, $$SELECT tdigest_avg(d, 0.75, 0.25) FROM tdigest_error_digest$$),
    -- compression
    ( 6, $$SELECT tdigest(v, 5) FROM generate_series(1, 3) v$$),
    ( 7, $$SELECT tdigest(v, NULL::int) FROM generate_series(1, 3) v$$),
    ( 8, $$SELECT tdigest(v, 1::bigint, NULL::int) FROM generate_series(1, 3) v$$),
    ( 9, $$SELECT tdigest_add(NULL::tdigest, 1.0, 100000)$$),
    (10, $$SELECT tdigest_add(NULL::tdigest, 1.0)$$),
    (11, $$SELECT tdigest_add(NULL::tdigest, ARRAY[1.0])$$),
    -- count
    (12, $$SELECT tdigest(v, 0::bigint, 100) FROM generate_series(1, 3) v$$),
    -- compact flag
    (13, $$SELECT tdigest_add(d, 1.0, NULL, NULL) FROM tdigest_error_digest$$),
    (14, $$SELECT tdigest_add(d, ARRAY[1.0], NULL, NULL) FROM tdigest_error_digest$$),
    (15, $$SELECT tdigest_union(d, d, NULL) FROM tdigest_error_digest$$),
    -- arrays
    (16, $$SELECT tdigest_percentile(d, '{}'::double precision[]) FROM tdigest_error_digest$$),
    (17, $$SELECT tdigest_add(d, '{{1,2},{3,4}}'::double precision[]) FROM tdigest_error_digest$$),
    (18, $$SELECT tdigest_percentile_of(d, ARRAY[1.0, NULL]) FROM tdigest_error_digest$$);

CREATE TABLE tdigest_error_digest AS
SELECT 'flags 1 count 3 compression 10 centroids 3 (1, 1) (2, 1) (3, 1)'::tdigest AS d;

SELECT id, tdigest_error_code(stmt) AS sqlstate, stmt
  FROM tdigest_error_codes ORDER BY id;

DROP TABLE tdigest_error_digest;
DROP TABLE tdigest_error_codes;
DROP FUNCTION tdigest_error_code(text);
