-- Run records (ADR 0029): what a run is put together again from when the orchestrator loses its
-- storage, or starts on an older copy of it.

-- Numbers the run's record: it goes up whenever the record's contents change. Zero: none is issued.
alter table runs add column record_seq integer not null default 0;
-- Whether the run is being put together again: 1 while its streams' identities are being declared
-- again, 2 while its instances run their prepare rounds again, 0 otherwise.
alter table runs add column restoring integer not null default 0;
-- Whether it ever was, and since when it last was: silence before then counts against nobody.
alter table runs add column restored integer not null default 0;
alter table runs add column restoring_since integer;

-- The latest of the run's records the instance holds.
alter table run_dispatchers add column record_seq integer not null default 0;

-- The stream the suite's identities came from: the record holds the stream instead of them.
alter table footprint_entries add column stream text;

-- What a stream's identities at a place are generated from. batch is how many each of the suite's
-- reports held, so that the same reports are made again.
create table run_sources (
  run_id     text not null,
  stream     text not null,
  store      text not null,
  locator    text not null,
  definition text not null,
  files      text not null,
  identities integer not null,
  batch      integer not null,
  primary key (run_id, stream, store, locator)
);

-- The fixture factory's specs, as JSON, by their SHA-256: a run's streams share them.
create table run_source_files (
  run_id text not null,
  hash   text not null,
  files  blob not null,
  primary key (run_id, hash)
);

-- Identities the suite declared that no record holds: only the suite can declare them again. A run
-- that closes without them closes unfinished.
create table run_lost (
  run_id     text not null,
  store      text not null,
  locator    text not null,
  identities integer not null,
  primary key (run_id, store, locator)
);
