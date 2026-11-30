-- Regression test for the input function tdigest_in(), which parses the
-- textual representation of a t-digest.
--
-- The input is user supplied, so it has to be validated carefully - both
-- the syntax of the value and the sanity of the parsed data. The queries
-- exercise all the error checks in the input function, one by one.

\set VERBOSITY terse

-- a valid value, to make sure the checks don't reject correct input
SELECT 'flags 1 count 3 compression 10 centroids 2 (1, 1) (2, 2)'::tdigest;

--
-- syntax errors detected while parsing the individual fields
--

-- unexpected space (the value must not start with whitespace)
SELECT ' flags 1 count 3 compression 10 centroids 1 (1, 3)'::tdigest;

-- unexpected space (only a single space may separate the fields)
SELECT 'flags 1  count 3 compression 10 centroids 1 (1, 3)'::tdigest;

-- missing space (the fields have to be separated)
SELECT 'flags 1count 3 compression 10 centroids 1 (1, 3)'::tdigest;

-- unexpected keyword
SELECT 'flgs 1 count 3 compression 10 centroids 1 (1, 3)'::tdigest;

-- integer field that is not a number at all
SELECT 'flags x count 3 compression 10 centroids 1 (1, 3)'::tdigest;

-- integer field that does not fit into bigint
SELECT 'flags 1 count 99999999999999999999 compression 10 centroids 1 (1, 3)'::tdigest;

-- integer fields that fit into bigint but not into integer, both above
-- and below the integer range
SELECT 'flags 1 count 3 compression 3000000000 centroids 1 (1, 3)'::tdigest;
SELECT 'flags -3000000000 count 3 compression 10 centroids 1 (1, 3)'::tdigest;
SELECT 'flags 1 count 3 compression -3000000000 centroids 1 (1, 3)'::tdigest;
SELECT 'flags 1 count 3 compression 10 centroids -3000000000 (1, 3)'::tdigest;

-- the boundaries of the integer range pass the range check, the values are
-- then rejected by the checks of the individual fields
SELECT 'flags 2147483647 count 3 compression 10 centroids 1 (1, 3)'::tdigest;
SELECT 'flags -2147483648 count 3 compression 10 centroids 1 (1, 3)'::tdigest;

-- floating point field that is not a number at all
SELECT 'flags 1 count 3 compression 10 centroids 1 (x, 3)'::tdigest;

-- floating point field that does not fit into double precision
SELECT 'flags 1 count 3 compression 10 centroids 1 (1e400, 3)'::tdigest;

-- complete underflow must not silently turn a nonzero input into zero
SELECT 'flags 1 count 3 compression 10 centroids 1 (1e-400, 3)'::tdigest;
SELECT 'flags 1 count 3 compression 10 centroids 1 (-1e-400, 3)'::tdigest;
SELECT 'flags 0 count 3 compression 10 centroids 1 (1e-400, 3)'::tdigest;
SELECT 'flags 0 count 3 compression 10 centroids 1 (-1e-400, 3)'::tdigest;

--
-- sanity checks on the parsed header
--

-- unknown flags
SELECT 'flags 2 count 3 compression 10 centroids 1 (1, 3)'::tdigest;

-- compression out of the supported range
SELECT 'flags 1 count 3 compression 9 centroids 1 (1, 3)'::tdigest;
SELECT 'flags 1 count 3 compression 10001 centroids 1 (1, 3)'::tdigest;

-- non-positive total count
SELECT 'flags 1 count 0 compression 10 centroids 1 (1, 1)'::tdigest;

-- non-positive number of centroids
SELECT 'flags 1 count 3 compression 10 centroids 0'::tdigest;

-- more centroids than fit into the buffer (10 * compression)
SELECT 'flags 1 count 3 compression 10 centroids 101'::tdigest;

-- exactly as many centroids as fit into the buffer is fine
SELECT tdigest_count(('flags 1 count 100 compression 10 centroids 100 ' ||
                      (SELECT string_agg(format('(%s, 1)', i), ' ' ORDER BY i)
                         FROM generate_series(1, 100) AS s(i)))::tdigest);

--
-- sanity checks on the parsed centroids
--

-- centroid mean that is not a valid number
SELECT 'flags 1 count 3 compression 10 centroids 1 (NaN, 3)'::tdigest;
SELECT 'flags 1 count 3 compression 10 centroids 1 (Infinity, 3)'::tdigest;

-- non-positive centroid count
SELECT 'flags 1 count 3 compression 10 centroids 1 (1, 0)'::tdigest;

-- centroid count exceeding the total count
SELECT 'flags 1 count 3 compression 10 centroids 1 (1, 4)'::tdigest;

-- centroids not sorted by mean
SELECT 'flags 1 count 3 compression 10 centroids 2 (2, 1) (1, 2)'::tdigest;

-- centroid counts overflowing the total count
SELECT 'flags 1 count 9223372036854775807 compression 10 centroids 2 (1, 9223372036854775807) (2, 9223372036854775807)'::tdigest;

--
-- sanity checks on the value as a whole
--

-- more centroids than the header says
SELECT 'flags 1 count 1 compression 10 centroids 1 (1, 1) (2, 1)'::tdigest;

-- fewer centroids than the header says
SELECT 'flags 1 count 3 compression 10 centroids 3 (1, 1)'::tdigest;

-- centroid counts not adding up to the total count
SELECT 'flags 1 count 3 compression 10 centroids 1 (1, 1)'::tdigest;

--
-- soft errors
--

-- Since PostgreSQL 16 the caller of an input function may ask for the error
-- to be saved instead of thrown. That's how pg_input_is_valid() tests a value
-- without failing, and how COPY skips malformed rows with ON_ERROR ignore -
-- so the input function must not throw any of the errors above on its own.
--
-- Run one value for each error check (and a valid one) through
-- pg_input_is_valid() and pg_input_error_info(). None of them may raise an
-- error, and the saved message has to be the one an ordinary cast throws.
CREATE TABLE tdigest_parse_inputs (id int, v text);

INSERT INTO tdigest_parse_inputs VALUES
    ( 1, 'flags 1count 3 compression 10 centroids 1 (1, 3)'),
    ( 2, ' flags 1 count 3 compression 10 centroids 1 (1, 3)'),
    ( 3, 'flgs 1 count 3 compression 10 centroids 1 (1, 3)'),
    ( 4, 'flags x count 3 compression 10 centroids 1 (1, 3)'),
    ( 5, 'flags 1 count 9223372036854775808 compression 10 centroids 1 (1, 3)'),
    ( 6, 'flags 1 count 3 compression 2147483648 centroids 1 (1, 3)'),
    ( 7, 'flags 1 count 3 compression 10 centroids 1 (x, 3)'),
    ( 8, 'flags 1 count 3 compression 10 centroids 1 (1e400, 3)'),
    ( 9, 'flags 2 count 3 compression 10 centroids 1 (1, 3)'),
    (10, 'flags 1 count 3 compression 5 centroids 1 (1, 3)'),
    (11, 'flags 1 count 0 compression 10 centroids 1 (1, 3)'),
    (12, 'flags 1 count 3 compression 10 centroids 0'),
    (13, 'flags 1 count 3 compression 10 centroids 101 (1, 3)'),
    (14, 'flags 1 count 3 compression 10 centroids 1 (NaN, 3)'),
    (15, 'flags 1 count 3 compression 10 centroids 1 (1, 0)'),
    (16, 'flags 1 count 3 compression 10 centroids 1 (1, 4)'),
    (17, 'flags 1 count 9223372036854775807 compression 10 centroids 2 (1, 9223372036854775807) (2, 9223372036854775807)'),
    (18, 'flags 1 count 1 compression 10 centroids 1 (1, 1) (2, 1)'),
    (19, 'flags 1 count 3 compression 10 centroids 3 (1, 1)'),
    (20, 'flags 1 count 3 compression 10 centroids 1 (1, 1)'),
    (21, 'flags 1 count 3 compression 10 centroids 2 (1, 1) (2, 2)');

-- the message of the error an ordinary cast throws (NULL if there is none)
CREATE FUNCTION tdigest_parse_error(p_value text) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE
    d tdigest;
BEGIN
    d := p_value::tdigest;
    RETURN NULL;
EXCEPTION WHEN OTHERS THEN
    RETURN SQLERRM;
END;
$$;

-- Older releases have no soft errors (and no pg_input_is_valid), so there
-- is nothing to test. Fall back to the thrown error there, to get the same
-- output on all releases.
SELECT current_setting('server_version_num')::int >= 160000 AS has_soft_errors \gset

\if :has_soft_errors
CREATE FUNCTION tdigest_parse_soft(p_value text, OUT valid boolean, OUT message text)
LANGUAGE sql AS $$
    SELECT pg_input_is_valid(p_value, 'tdigest'),
           (pg_input_error_info(p_value, 'tdigest')).message;
$$;
\else
CREATE FUNCTION tdigest_parse_soft(p_value text, OUT valid boolean, OUT message text)
LANGUAGE sql AS $$
    SELECT tdigest_parse_error(p_value) IS NULL, tdigest_parse_error(p_value);
$$;
\endif

SELECT i.id, s.valid,
       s.message IS NOT DISTINCT FROM tdigest_parse_error(i.v) AS same_as_cast,
       s.message
  FROM tdigest_parse_inputs i, LATERAL tdigest_parse_soft(i.v) s
 ORDER BY i.id;

DROP FUNCTION tdigest_parse_soft(text);
DROP FUNCTION tdigest_parse_error(text);
DROP TABLE tdigest_parse_inputs;
