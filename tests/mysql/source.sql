CREATE DATABASE IF NOT EXISTS fixture_observations;
USE fixture_observations;
SET SESSION time_zone = '+00:00';
CREATE TABLE sample_record (
    sample_id BIGINT PRIMARY KEY,
    measured_at TIMESTAMP NOT NULL,
    lab_code VARCHAR(16) NOT NULL,
    amount DECIMAL(12,2) NOT NULL,
    updated_at TIMESTAMP NOT NULL
);
INSERT INTO sample_record VALUES
 (1,'2025-05-31 23:59:59','L1',3.50,'2025-06-22 01:00:00'),
 (2,'2025-06-01 00:00:00','L1',12.50,'2025-06-22 01:00:00'),
 (3,'2025-06-10 08:00:00','L2',8.25,'2025-06-22 01:00:00'),
 (4,'2025-06-30 23:59:59','L1',15.00,'2025-06-22 01:00:00'),
 (5,'2025-07-01 00:00:00','L2',100.00,'2025-06-22 01:00:01'),
 (6,'2025-06-19 08:00:00','L2',0.00,'2025-06-22 01:00:01');
CREATE USER IF NOT EXISTS 'fixture_reader'@'%' IDENTIFIED BY 'only-isolated-test-password';
GRANT SELECT ON fixture_observations.sample_record TO 'fixture_reader'@'%';
