CREATE TABLE players (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL, tier VARCHAR(16) NOT NULL, bio TEXT);
CREATE TABLE contacts (id INT PRIMARY KEY, player_id INT NOT NULL, kind VARCHAR(16) NOT NULL,
  value VARCHAR(128) NOT NULL, deleted_at TIMESTAMP);
CREATE INDEX ON contacts (player_id);
-- Third level: contacts[].verifications[]. No foreign key, so a contact key change can orphan its rows.
CREATE TABLE verifications (id INT PRIMARY KEY, contact_id INT NOT NULL, method VARCHAR(16) NOT NULL);
CREATE INDEX ON verifications (contact_id);
ALTER TABLE players  REPLICA IDENTITY FULL;
ALTER TABLE contacts REPLICA IDENTITY FULL;
ALTER TABLE verifications REPLICA IDENTITY FULL;
-- Debezium ad hoc snapshot signals, and a table outside every pipeline used to generate WAL volume.
CREATE TABLE dbz_signal (id VARCHAR(64) PRIMARY KEY, type VARCHAR(32) NOT NULL, data VARCHAR(2048));
CREATE TABLE filler (id BIGSERIAL PRIMARY KEY, pad TEXT);
