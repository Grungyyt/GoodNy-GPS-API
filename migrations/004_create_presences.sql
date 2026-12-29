CREATE TABLE IF NOT EXISTS presences (
  id TEXT PRIMARY KEY,
  mood TEXT NOT NULL,
  lat DOUBLE PRECISION NOT NULL,
  lng DOUBLE PRECISION NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  expires_at TIMESTAMPTZ NOT NULL DEFAULT now() + interval '5 minutes'
);

CREATE INDEX IF NOT EXISTS presences_expires_at_idx ON presences (expires_at);
CREATE INDEX IF NOT EXISTS presences_lat_lng_idx ON presences (lat, lng);
