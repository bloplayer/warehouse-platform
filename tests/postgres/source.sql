CREATE SCHEMA IF NOT EXISTS conservation;
CREATE TABLE conservation.reservation (
    ref BIGINT PRIMARY KEY,
    event_day DATE NOT NULL,
    site_name TEXT NOT NULL,
    visitors INTEGER NOT NULL,
    changed_on TIMESTAMP NOT NULL
);
INSERT INTO conservation.reservation VALUES
 (701,'2025-05-31','北坡',11,'2025-06-22 03:00:00'),
 (702,'2025-06-01','北坡',24,'2025-06-22 03:00:00'),
 (703,'2025-06-05','谷地',7,'2025-06-22 03:00:00'),
 (704,'2025-06-30','北坡',6,'2025-06-22 03:00:01'),
 (705,'2025-07-01','谷地',99,'2025-06-22 03:00:01');
CREATE ROLE fixture_reader LOGIN PASSWORD 'only-isolated-test-password';
GRANT USAGE ON SCHEMA conservation TO fixture_reader;
GRANT SELECT ON conservation.reservation TO fixture_reader;
