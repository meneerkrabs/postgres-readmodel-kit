-- Exercise incremental refresh and a rebuild under a repeatable synthetic load.
BEGIN;
\ir ../kit.sql
INSERT INTO rm.sample
SELECT i, 'station-' || (i % 173), i / 211, i FROM generate_series(1, 12000) i;
CREATE FUNCTION rm.check_projection() RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    FOR i IN 1..30 LOOP
        EXIT WHEN rm.refresh(13) = 0;
    END LOOP;
    IF EXISTS (SELECT FROM rm.dirty) OR EXISTS (
        (SELECT * FROM rm.latest EXCEPT ALL SELECT * FROM rm.winners)
        UNION ALL (SELECT * FROM rm.winners EXCEPT ALL SELECT * FROM rm.latest)
    ) THEN RAISE EXCEPTION 'projection diverged'; END IF;
END $$;
SELECT rm.check_projection();
SAVEPOINT before_change;
DELETE FROM rm.sample WHERE id % 5 = 0;
UPDATE rm.sample SET station = 'moved', tick = tick + 1 WHERE id % 11 = 0;
SELECT rm.check_projection();
ROLLBACK TO before_change;
SELECT rm.check_projection();
DELETE FROM rm.sample WHERE station LIKE '%3';
SELECT rm.rebuild();
SELECT rm.check_projection();
ROLLBACK;
