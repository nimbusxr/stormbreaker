-- What a closed run left behind (ADR 0030). A run that everything was cleaned up after has no use for
-- its identities, and drops them as it closes.

-- Whether the run closed with something nobody cleaned up: an instance that never completed, or
-- identities lost with the storage. It keeps its identities for the footprint retention, or until an
-- instance that comes back has cleaned up. From here on footprint_pruned is 0 while the run has its
-- identities, 2 once they are refused to readers and on their way out, and 1 when they are gone.
alter table runs add column left_behind integer not null default 0;
create index runs_left_behind on runs (id) where left_behind = 1;
create index runs_dropping on runs (id) where footprint_pruned = 2;

-- When the run stopped waiting for the instance: it was unreachable, or the cleanup deadline passed.
alter table run_dispatchers add column gone_at integer;
-- Since when the instance has been there without a break: it registered again after its lease had
-- lapsed, or as a process that had just started.
alter table dispatchers add column live_since integer not null default 0;

update runs set left_behind = 1 where state = 'closed' and footprint_pruned = 0 and (unfinished = 1
  or exists (select 1 from run_dispatchers d where d.run_id = runs.id and d.state != 'completed')
  or claims > 0 and not exists (select 1 from run_dispatchers d where d.run_id = runs.id));
update run_dispatchers set gone_at = (select coalesce(r.closed_at, r.opened_at) from runs r where r.id = run_id) where state = 'unreachable'
  or state != 'completed' and run_id in (select id from runs where left_behind = 1);
update runs set footprint_pruned = 2 where state = 'closed' and footprint_pruned = 0 and left_behind = 0;
