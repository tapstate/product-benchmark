CREATE TABLE bets (
  id         INT PRIMARY KEY,
  player_id  INT NOT NULL,
  game       VARCHAR(32) NOT NULL,
  amount     INT NOT NULL,
  placed_at  DATETIME NOT NULL,
  KEY (player_id)
);
