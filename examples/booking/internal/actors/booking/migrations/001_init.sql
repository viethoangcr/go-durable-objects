-- One row for each seat that is held or sold. A free seat has no row.
CREATE TABLE seats(
    seat TEXT PRIMARY KEY,
    customer TEXT NOT NULL,
    held_until_ms INTEGER -- NULL once sold
) WITHOUT ROWID;
