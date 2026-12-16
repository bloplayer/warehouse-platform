CREATE TABLE account (
  id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
  username VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE,
  password_hash VARCHAR(100) NOT NULL,
  role VARCHAR(10) NOT NULL CHECK (role IN ('ADMIN','USER')),
  enabled BOOLEAN NOT NULL DEFAULT TRUE
);
CREATE TABLE bootstrap_guard (id INT PRIMARY KEY, initialized BOOLEAN NOT NULL);
INSERT INTO bootstrap_guard VALUES (1, FALSE);

CREATE TABLE registry (
  id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
  kind VARCHAR(24) NOT NULL,
  name VARCHAR(200) NOT NULL,
  payload JSON NOT NULL,
  secret TEXT,
  revision INT NOT NULL DEFAULT 1,
  published_revision INT,
  updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
  INDEX (kind, id),
  UNIQUE (kind, name)
);
CREATE TABLE registry_version (
  id BIGINT NOT NULL,
  revision INT NOT NULL,
  payload JSON NOT NULL,
  created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY(id,revision),
  FOREIGN KEY(id) REFERENCES registry(id)
);
CREATE TABLE dataset_grant (
  account_id BIGINT NOT NULL,
  dataset_id BIGINT NOT NULL,
  PRIMARY KEY(account_id,dataset_id),
  FOREIGN KEY(account_id) REFERENCES account(id),
  FOREIGN KEY(dataset_id) REFERENCES registry(id)
);
CREATE TABLE warehouse_run (
  id CHAR(36) PRIMARY KEY,
  job_id BIGINT NOT NULL,
  status VARCHAR(24) NOT NULL,
  scheduler_id VARCHAR(100),
  attempt INT NOT NULL,
  spec JSON NOT NULL,
  evidence JSON,
  retry_of CHAR(36),
  active_job BIGINT GENERATED ALWAYS AS (CASE WHEN status IN ('QUEUED','RUNNING') THEN job_id ELSE NULL END) STORED,
  created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  finished_at TIMESTAMP(6) NULL,
  UNIQUE KEY one_active_job (active_job),
  INDEX (job_id,created_at),
  FOREIGN KEY(job_id) REFERENCES registry(id)
);
CREATE TABLE warehouse_watermark (
  job_id BIGINT PRIMARY KEY,
  payload JSON NOT NULL,
  FOREIGN KEY(job_id) REFERENCES registry(id)
);
CREATE TABLE chat_session (
  id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
  account_id BIGINT NOT NULL,
  title VARCHAR(150) NOT NULL,
  created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  INDEX (account_id,id),
  FOREIGN KEY(account_id) REFERENCES account(id)
);
CREATE TABLE chat_turn (
  id CHAR(36) PRIMARY KEY,
  request_id CHAR(36) NOT NULL UNIQUE,
  session_id BIGINT NOT NULL,
  submission_key VARCHAR(100),
  question VARCHAR(2000) NOT NULL,
  status VARCHAR(24) NOT NULL,
  deadline TIMESTAMP(6) NOT NULL,
  evidence JSON,
  created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  finished_at TIMESTAMP(6) NULL,
  UNIQUE (session_id,submission_key),
  INDEX (session_id,created_at),
  FOREIGN KEY(session_id) REFERENCES chat_session(id)
);
CREATE TABLE platform_audit (
  id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
  request_id CHAR(36) NOT NULL,
  account_id BIGINT,
  action VARCHAR(40) NOT NULL,
  status VARCHAR(24) NOT NULL,
  detail JSON NOT NULL,
  created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  INDEX (request_id,id)
);
