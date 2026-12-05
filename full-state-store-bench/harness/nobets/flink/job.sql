-- player_360 in Flink SQL. Debezium change events from Kafka; result upserted into MongoDB.
SET 'pipeline.name' = 'player_360';
SET 'table.exec.mini-batch.enabled' = 'true';
SET 'table.exec.mini-batch.allow-latency' = '100ms';
SET 'table.exec.mini-batch.size' = '5000';
SET 'table.exec.state.ttl' = '0';

CREATE TABLE players (id INT, name STRING, tier STRING, PRIMARY KEY (id) NOT ENFORCED) WITH (
  'connector' = 'kafka', 'topic' = 'crm.public.players', 'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink', 'scan.startup.mode' = 'earliest-offset', 'format' = 'debezium-json');
CREATE TABLE contacts (id INT, player_id INT, kind STRING, `value` STRING, deleted_at BIGINT, PRIMARY KEY (id) NOT ENFORCED) WITH (
  'connector' = 'kafka', 'topic' = 'crm.public.contacts', 'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink', 'scan.startup.mode' = 'earliest-offset', 'format' = 'debezium-json');

CREATE TABLE player_360 (
  id INT, name STRING, tier STRING,
  contacts ARRAY<ROW<id INT, player_id INT, kind STRING, `value` STRING>>,
  PRIMARY KEY (id) NOT ENFORCED
) WITH ('connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017/?directConnection=true',
  'database' = 'views', 'collection' = 'flink_player_360',
  'sink.buffer-flush.max-rows' = '1000', 'sink.buffer-flush.interval' = '200ms',
  'sink.delivery-guarantee' = 'at-least-once');

-- Soft-deleted contacts drop out of the filter; ARRAY_AGG retracts them from the array.
CREATE VIEW contact_arr AS
  SELECT player_id,
         ARRAY_AGG(CAST(ROW(id, player_id, kind, `value`) AS ROW<id INT, player_id INT, kind STRING, `value` STRING>)) AS contacts
  FROM contacts WHERE deleted_at IS NULL GROUP BY player_id;

INSERT INTO player_360
SELECT p.id, p.name, p.tier, c.contacts
FROM players p
LEFT JOIN contact_arr c ON c.player_id = p.id;
