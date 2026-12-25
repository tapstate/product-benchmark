-- player_360 in Flink SQL. Debezium change events from Kafka; result upserted into MongoDB.
SET 'pipeline.name' = 'player_360';
SET 'table.exec.mini-batch.enabled' = 'true';
SET 'table.exec.mini-batch.allow-latency' = '100ms';
SET 'table.exec.mini-batch.size' = '5000';
SET 'table.exec.state.ttl' = '0';
SET 'table.exec.sink.upsert-materialize' = 'FORCE';

CREATE TABLE players (id INT, name STRING, tier STRING, bio STRING, PRIMARY KEY (id) NOT ENFORCED) WITH (
  'connector' = 'kafka', 'topic' = 'crm.public.players', 'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink', 'scan.startup.mode' = 'earliest-offset', 'format' = 'debezium-json');
CREATE TABLE contacts (id INT, player_id INT, kind STRING, `value` STRING, deleted_at BIGINT, PRIMARY KEY (id) NOT ENFORCED) WITH (
  'connector' = 'kafka', 'topic' = 'crm.public.contacts', 'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink', 'scan.startup.mode' = 'earliest-offset', 'format' = 'debezium-json');
CREATE TABLE verifications (id INT, contact_id INT, `method` STRING, PRIMARY KEY (id) NOT ENFORCED) WITH (
  'connector' = 'kafka', 'topic' = 'crm.public.verifications', 'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink', 'scan.startup.mode' = 'earliest-offset', 'format' = 'debezium-json');
CREATE TABLE bets (id INT, player_id INT, game STRING, amount INT, placed_at BIGINT, PRIMARY KEY (id) NOT ENFORCED) WITH (
  'connector' = 'kafka', 'topic' = 'wagers.wagers.bets', 'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink', 'scan.startup.mode' = 'earliest-offset', 'format' = 'debezium-json');

CREATE TABLE player_360 (
  id INT, name STRING, tier STRING, bio STRING,
  contacts ARRAY<ROW<id INT, player_id INT, kind STRING, `value` STRING, verifications ARRAY<ROW<id INT, `method` STRING>>>>,
  bets BIGINT, total_wagered INT, last_game STRING,
  PRIMARY KEY (id) NOT ENFORCED
) WITH ('connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017/?directConnection=true',
  'database' = 'views', 'collection' = 'flink_player_360',
  'sink.buffer-flush.max-rows' = '1000', 'sink.buffer-flush.interval' = '200ms',
  'sink.delivery-guarantee' = 'at-least-once');

-- Soft-deleted contacts drop out of the filter; ARRAY_AGG retracts them from the array.
CREATE VIEW verif_arr AS
  SELECT contact_id, ARRAY_AGG(CAST(ROW(id, `method`) AS ROW<id INT, `method` STRING>)) AS verifications FROM verifications GROUP BY contact_id;
CREATE VIEW contact_arr AS
  SELECT c.player_id,
         ARRAY_AGG(CAST(ROW(c.id, c.player_id, c.kind, c.`value`, v.verifications) AS ROW<id INT, player_id INT, kind STRING, `value` STRING, verifications ARRAY<ROW<id INT, `method` STRING>>>)) AS contacts
  FROM contacts c LEFT JOIN verif_arr v ON v.contact_id = c.id WHERE c.deleted_at IS NULL GROUP BY c.player_id;
CREATE VIEW bet_stats AS
  SELECT player_id, COUNT(*) AS bets, SUM(amount) AS total_wagered FROM bets GROUP BY player_id;
-- "latest by placed_at" needs a retractable Top-1, so deleting the latest bet falls back correctly.
CREATE VIEW last_bet AS
  SELECT player_id, game FROM (
    SELECT player_id, game, ROW_NUMBER() OVER (PARTITION BY player_id ORDER BY placed_at DESC) AS rn FROM bets)
  WHERE rn = 1;

INSERT INTO player_360
SELECT p.id, p.name, p.tier, p.bio, c.contacts, COALESCE(s.bets, 0), COALESCE(s.total_wagered, 0), l.game
FROM players p
LEFT JOIN contact_arr c ON c.player_id = p.id
LEFT JOIN bet_stats s ON s.player_id = p.id
LEFT JOIN last_bet l ON l.player_id = p.id;
