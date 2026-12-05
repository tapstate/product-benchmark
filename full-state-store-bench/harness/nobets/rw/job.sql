CREATE SOURCE pg_src WITH (connector = 'postgres-cdc', hostname = 'postgres', port = '5432', username = 'postgres',
  password = 'secret', database.name = 'crm', schema.name = 'public', slot.name = 'rw_crm');
CREATE TABLE players (id INT PRIMARY KEY, name VARCHAR, tier VARCHAR) FROM pg_src TABLE 'public.players';
CREATE TABLE contacts (id INT PRIMARY KEY, player_id INT, kind VARCHAR, "value" VARCHAR, deleted_at TIMESTAMP)
  FROM pg_src TABLE 'public.contacts';

CREATE MATERIALIZED VIEW player_360 AS
WITH c AS (
  SELECT player_id,
         array_agg(ROW(id, player_id, kind, "value")::STRUCT<id INT, player_id INT, kind VARCHAR, "value" VARCHAR> ORDER BY id) AS contacts
  FROM contacts WHERE deleted_at IS NULL GROUP BY player_id)
SELECT p.id, p.name, p.tier, c.contacts
FROM players p LEFT JOIN c ON c.player_id = p.id;

CREATE SINK player_360_sink FROM player_360 WITH (connector = 'mongodb', type = 'upsert',
  mongodb.url = 'mongodb://mongo:27017/?directConnection=true', collection.name = 'views.rw_player_360', primary_key = 'id');
