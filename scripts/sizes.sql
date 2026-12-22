-- Generate a table of digest sizes in a fresh session with tdigest installed.
CREATE TEMP TABLE t_random (c int, d_external tdigest, d_extended tdigest);
CREATE TEMP TABLE t_int    (c int, d_external tdigest, d_extended tdigest);

ALTER TABLE pg_temp.t_random ALTER COLUMN d_external SET STORAGE external;
ALTER TABLE pg_temp.t_random ALTER COLUMN d_extended SET STORAGE extended;

ALTER TABLE pg_temp.t_int    ALTER COLUMN d_external SET STORAGE external;
ALTER TABLE pg_temp.t_int    ALTER COLUMN d_extended SET STORAGE extended;

INSERT INTO pg_temp.t_int SELECT    10, d FROM (SELECT mod(i,10), tdigest(i, 10) d, NULL     FROM generate_series(1, 1000000) s(i) GROUP BY mod(i, 10)) AS q;
INSERT INTO pg_temp.t_int SELECT    50, d FROM (SELECT mod(i,10), tdigest(i, 50) d, NULL     FROM generate_series(1, 1000000) s(i) GROUP BY mod(i, 10)) AS q;
INSERT INTO pg_temp.t_int SELECT   100, d FROM (SELECT mod(i,10), tdigest(i, 100) d, NULL    FROM generate_series(1, 1000000) s(i) GROUP BY mod(i, 10)) AS q;
INSERT INTO pg_temp.t_int SELECT   200, d FROM (SELECT mod(i,10), tdigest(i, 200) d, NULL    FROM generate_series(1, 1000000) s(i) GROUP BY mod(i, 10)) AS q;
INSERT INTO pg_temp.t_int SELECT   500, d FROM (SELECT mod(i,10), tdigest(i, 500) d, NULL    FROM generate_series(1, 1000000) s(i) GROUP BY mod(i, 10)) AS q;
INSERT INTO pg_temp.t_int SELECT  1000, d FROM (SELECT mod(i,10),  tdigest(i, 1000) d, NULL  FROM generate_series(1, 1000000) s(i) GROUP BY mod(i, 10)) AS q;
INSERT INTO pg_temp.t_int SELECT  2000, d FROM (SELECT mod(i,10),  tdigest(i, 2000) d, NULL  FROM generate_series(1, 1000000) s(i) GROUP BY mod(i, 10)) AS q;
INSERT INTO pg_temp.t_int SELECT  5000, d FROM (SELECT mod(i,10),  tdigest(i, 5000) d, NULL  FROM generate_series(1, 1000000) s(i) GROUP BY mod(i, 10)) AS q;
INSERT INTO pg_temp.t_int SELECT 10000, d FROM (SELECT mod(i,10),  tdigest(i, 10000) d, NULL FROM generate_series(1, 1000000) s(i) GROUP BY mod(i, 10)) AS q;

INSERT INTO pg_temp.t_random SELECT    10, d FROM (SELECT mod(i,10), tdigest(random(), 10) d, NULL     FROM generate_series(1, 1000000) s(i) GROUP BY mod(i, 10)) AS q;
INSERT INTO pg_temp.t_random SELECT    50, d FROM (SELECT mod(i,10), tdigest(random(), 50) d, NULL     FROM generate_series(1, 1000000) s(i) GROUP BY mod(i, 10)) AS q;
INSERT INTO pg_temp.t_random SELECT   100, d FROM (SELECT mod(i,10), tdigest(random(), 100) d, NULL    FROM generate_series(1, 1000000) s(i) GROUP BY mod(i, 10)) AS q;
INSERT INTO pg_temp.t_random SELECT   200, d FROM (SELECT mod(i,10), tdigest(random(), 200) d, NULL    FROM generate_series(1, 1000000) s(i) GROUP BY mod(i, 10)) AS q;
INSERT INTO pg_temp.t_random SELECT   500, d FROM (SELECT mod(i,10), tdigest(random(), 500) d, NULL    FROM generate_series(1, 1000000) s(i) GROUP BY mod(i, 10)) AS q;
INSERT INTO pg_temp.t_random SELECT  1000, d FROM (SELECT mod(i,10),  tdigest(random(), 1000) d, NULL  FROM generate_series(1, 1000000) s(i) GROUP BY mod(i, 10)) AS q;
INSERT INTO pg_temp.t_random SELECT  2000, d FROM (SELECT mod(i,10),  tdigest(random(), 2000) d, NULL  FROM generate_series(1, 1000000) s(i) GROUP BY mod(i, 10)) AS q;
INSERT INTO pg_temp.t_random SELECT  5000, d FROM (SELECT mod(i,10),  tdigest(random(), 5000) d, NULL  FROM generate_series(1, 1000000) s(i) GROUP BY mod(i, 10)) AS q;
INSERT INTO pg_temp.t_random SELECT 10000, d FROM (SELECT mod(i,10),  tdigest(random(), 10000) d, NULL FROM generate_series(1, 1000000) s(i) GROUP BY mod(i, 10)) AS q;

UPDATE pg_temp.t_random SET d_extended = d_external;
UPDATE pg_temp.t_int SET d_extended = d_external;

-- The binary send format has the same length as the uncompressed payload:
-- 20 bytes of header plus 16 bytes per centroid, excluding the varlena header.
SELECT
  c AS compression,
  AVG(tdigest_count(d_external))::int AS items,
  AVG(regexp_replace(d_external::text, '.*centroids ([0-9]*) .*', '\1')::int) ::int AS centroids,
  AVG(octet_length(tdigest_send(d_external)))::int AS raw_length,
  AVG(pg_column_size(d_external))::int AS external_length,
  AVG(pg_column_size(d_extended))::int AS extended_length
FROM pg_temp.t_int GROUP BY c ORDER BY c;

SELECT
  c AS compression,
  AVG(tdigest_count(d_external))::int AS items,
  AVG(regexp_replace(d_external::text, '.*centroids ([0-9]*) .*', '\1')::int) ::int AS centroids,
  AVG(octet_length(tdigest_send(d_external)))::int AS raw_length,
  AVG(pg_column_size(d_external))::int AS external_length,
  AVG(pg_column_size(d_extended))::int AS extended_length
FROM pg_temp.t_random GROUP BY c ORDER BY c;
