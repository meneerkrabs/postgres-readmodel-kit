CREATE SCHEMA rm;

CREATE TABLE rm.sample (
    id bigint PRIMARY KEY,
    station text NOT NULL,
    tick bigint NOT NULL,
    reading integer NOT NULL
);
CREATE INDEX ON rm.sample (station, tick DESC, id DESC);

CREATE VIEW rm.winners AS
SELECT DISTINCT ON (station) station, id, tick, reading
FROM rm.sample ORDER BY station, tick DESC, id DESC;

CREATE TABLE rm.dirty (
    station text PRIMARY KEY,
    ticket bigint GENERATED ALWAYS AS IDENTITY UNIQUE
);

CREATE FUNCTION rm.enqueue() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- A conflict must wait for a worker deleting this ticket, not drop the event.
    INSERT INTO rm.dirty(station)
    SELECT DISTINCT k FROM (VALUES (OLD.station), (NEW.station)) AS keys(k)
    WHERE k IS NOT NULL ORDER BY k
    ON CONFLICT (station) DO UPDATE SET station = excluded.station;
    RETURN NULL;
END $$;
CREATE TRIGGER changed AFTER INSERT OR UPDATE OR DELETE ON rm.sample
FOR EACH ROW EXECUTE FUNCTION rm.enqueue();

CREATE TABLE rm.head (
    singleton boolean PRIMARY KEY CHECK (singleton),
    generation bigint NOT NULL
);
INSERT INTO rm.head VALUES (true, 1);
CREATE TABLE rm.snapshot (
    generation bigint NOT NULL,
    station text NOT NULL,
    id bigint NOT NULL,
    tick bigint NOT NULL,
    reading integer NOT NULL,
    PRIMARY KEY (generation, station)
);
CREATE VIEW rm.latest AS
SELECT station, id, tick, reading FROM rm.snapshot JOIN rm.head USING (generation);

CREATE FUNCTION rm.refresh(batch_size integer) RETURNS integer LANGUAGE plpgsql AS $$
DECLARE
    g bigint;
    keys text[];
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'READ COMMITTED required' USING ERRCODE = '25000';
    END IF;
    IF batch_size IS NULL OR batch_size < 1 THEN
        RAISE EXCEPTION 'positive batch size required' USING ERRCODE = '22023';
    END IF;
    SELECT generation INTO STRICT g FROM rm.head FOR SHARE;
    WITH claimed AS (
        SELECT station FROM rm.dirty ORDER BY ticket LIMIT batch_size
        FOR UPDATE SKIP LOCKED
    ), taken AS (
        DELETE FROM rm.dirty d USING claimed c
        WHERE d.station = c.station RETURNING d.station
    ) SELECT array_agg(station) INTO keys FROM taken;
    IF keys IS NULL THEN RETURN 0; END IF;

    DELETE FROM rm.snapshot WHERE generation = g AND station = ANY(keys);
    INSERT INTO rm.snapshot
    SELECT g, w.* FROM rm.winners w WHERE station = ANY(keys);
    RETURN cardinality(keys);
END $$;

CREATE FUNCTION rm.rebuild() RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
    next_generation bigint;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'READ COMMITTED required' USING ERRCODE = '25000';
    END IF;
    -- Fence writers before workers. Plain SELECTs on the public view never
    -- need either lock; MVCC retains their old rows through the swap.
    LOCK TABLE rm.sample IN SHARE MODE;
    SELECT generation + 1 INTO STRICT next_generation FROM rm.head FOR UPDATE;
    INSERT INTO rm.snapshot SELECT next_generation, w.* FROM rm.winners w;
    UPDATE rm.head SET generation = next_generation;
    DELETE FROM rm.snapshot WHERE generation <> next_generation;
    DELETE FROM rm.dirty;
    RETURN next_generation;
END $$;
