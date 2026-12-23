\set ECHO none

-- disable the notices for the create script (shell types etc.)
SET client_min_messages = 'WARNING';
CREATE EXTENSION tdigest VERSION '1.0.0';
ALTER EXTENSION tdigest UPDATE TO '1.4.7';
-- Reproduce the catalog left by the original 1.0.0 and 1.0.1 scripts.
ALTER FUNCTION tdigest_deserial(bytea, internal) CALLED ON NULL INPUT;
ALTER EXTENSION tdigest UPDATE TO '2.0.0-dev';
SET client_min_messages = 'NOTICE';
SET extra_float_digits = 0;

\set ECHO all

-- The upgrade must repair the old deserializer even on existing installations.
SELECT proisstrict FROM pg_proc
 WHERE oid = 'tdigest_deserial(bytea,internal)'::regprocedure;

-- Set-returning function implementing a simple deterministic PRNG

CREATE OR REPLACE FUNCTION prng(nrows int, seed int = 23982, p1 bigint = 16807, p2 bigint = 0, n bigint = 2147483647) RETURNS SETOF double precision AS $$
DECLARE
    val INT := seed;
BEGIN
    FOR i IN 1..nrows LOOP
        val := (val * p1 + p2) % n;

        RETURN NEXT (val::double precision / n);
    END LOOP;

    RETURN;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION random_normal(nrows int, mean double precision = 0.5, stddev double precision = 0.1, minval double precision = 0.0, maxval double precision = 1.0, seed int = 23982, p1 bigint = 16807, p2 bigint = 0, n bigint = 2147483647) RETURNS SETOF double precision AS $$
DECLARE
    v BIGINT := seed;
    x DOUBLE PRECISION;
    y DOUBLE PRECISION;
    s DOUBLE PRECISION;
    r INT := nrows;
BEGIN

    WHILE true LOOP

        -- random x
        v := (v * p1 + p2) % n;
        x := 2 * v / n::double precision - 1.0;

        -- random y
        v := (v * p1 + p2) % n;
        y := 2 * v / n::double precision - 1.0;

        s := x^2 + y^2;

        IF s != 0.0 AND s < 1.0 THEN

            s = sqrt(-2 * ln(s) / s);

            x := mean + stddev * s * x;

            IF x >= minval AND x <= maxval THEN
                RETURN NEXT x;
                r := r - 1;
            END IF;

            EXIT WHEN r = 0;

            y := mean + stddev * s * y;

            IF y >= minval AND y <= maxval THEN
                RETURN NEXT y;
                r := r - 1;
            END IF;

            EXIT WHEN r = 0;

        END IF;

    END LOOP;

END;
$$ LANGUAGE plpgsql;

-- casts allowing us to inspect and forge the on-disk representation
CREATE CAST (tdigest AS bytea) WITHOUT FUNCTION;
CREATE CAST (bytea AS tdigest) WITHOUT FUNCTION;
