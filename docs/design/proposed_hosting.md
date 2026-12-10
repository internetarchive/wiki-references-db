# Proposed hosting: three VMs (provisional)

*Provisional, 2026-12-10. A sizing recommendation, not a decision: nothing here
has been provisioned or priced. It comes from the measurements of the enwiki
build and the first `--rematch-all` refresh (plan §§32, 34).*

## Why move off one VM

Today one VM (40 vCPU, 94 GB RAM, one 4 TB disk) runs sync, the pipeline, the
Postgres primary, the streaming replica and the API.

**The shared disk.** All of them share the disk, so a refresh that fills it
stops the public site too. On 2026-12-04 the replica's paused WAL and
materialize's temporary spill filled `/app`. The replica shut down, and the API
served no data for four hours (plan §34).

**Memory.** It fits only because the steps run one at a time:
- the two Postgres clusters take 20 GB of shared buffers each;
- the largest matching bucket needs up to 40 GB;
- dedup ran out of memory at a 32 GB limit.

## The three VMs

All in one zone, with at least 10 Gbps between them. Disks are SSD-backed.

| VM | vCPU | RAM | Disk | Runs |
|---|---|---|---|---|
| Pipeline | 32 | 64 GB (96 GB for comfort) | 3 TB | RevisionChest sync, `wcd refresh`, DuckDB, the Parquet tier |
| Primary | 16 | 64 GB (128 GB if load speed matters) | 2 TB (optionally WAL on its own small disk) | Postgres primary only |
| Replica + API | 8 | 32–64 GB | 3 TB | Streaming replica, `wcd-api`, the serving Parquet snapshot |

That is 56 vCPU and 160–288 GB of RAM, against 40 vCPU and 94 GB now.

**Pipeline.**
- **CPU and RAM:** the parallel steps run 9–24 jobs. 64 GB is enough with the existing DuckDB memory limits.
- **Disk:**
  - Parquet tier: 232 GB.
  - Base-build staging and metadata: 335 GB.
  - Sync bundles: 42 GB, growing about 1.2 GB a day.
  - About 185 GB of staging per refresh.
  - DuckDB spill.
  - The 220 GB denorm CSV export, which lands on the client side.

**Primary.**
- **RAM:** with nothing else on the machine, its memory goes to Postgres: 16–32 GB of `shared_buffers`, the rest page cache over the large indexes (`normalized_citation_parts` alone is 243 GB). The load step's upserts (750–840 rows/s, §32) gain most from more RAM here.
- **Disk:** the database is 1.03 TB and grows weekly. Materialize spills up to about 450 GB of temporary files.
- **Settings:**
  - Set `max_slot_wal_keep_size` to about 200 GB, so a dead replica cannot fill the disk.
  - Set a `temp_file_limit`, so one runaway spill fails one query rather than the server.

**Replica + API.**
- **API placement:** the API sits with the replica, so a full disk on either of the other VMs cannot take the site down. The API reads Parquet as well as Postgres, so the serving snapshot lives here.
- **Disk:**
  - About 1.1 TB of database.
  - The WAL kept while replay is paused for a refresh. A paused replica still receives and stores WAL, so it accumulates here, not on the primary. Allow about 500 GB.
  - About 500 GB for two Parquet snapshots side by side during a publish.

## Changes this needs

`scripts/serving/replica.sh` assumes one host:

- **publish** builds the new snapshot with hard links to the previous one. Across machines it becomes `rsync --link-dest` from the pipeline VM to the replica VM.
- **the guard** checks free space on the local disk. It must watch the replica VM's disk, where paused WAL now accumulates.
- **serve** restarts the API with a local `sudo systemctl`. It becomes a command run on the replica VM (ssh, or a small endpoint).
- `PRIMARY_URL` and `REPLICA_URL` are already settings.

About a day's work, plus a test publish on the ci fixture before switching over.

## Moving across

- Build the replica VM from a base backup of the primary (`pg_basebackup -X stream -C -S wcd_replica -R`), not from a fresh load.
- Copy the Parquet tier and the work directory with rsync.
- Point the API's `api.env` at the new replica, then retire the old VM's replica.

## Cheaper variant

Keep pipeline and primary on one VM, as now, with the primary on its own disk, and move only the replica and the API to a small second VM (8 vCPU, 32 GB, 3 TB). That gets the same isolation of the public site and keeps a real failover copy. The pipeline and primary still share CPU and RAM (96 GB would do), and there is a second machine to look after.

## Open

- **Prices:** not recorded.
- **Disk type:** whether the current 4 TB disk is SSD- or HDD-backed was not determined from inside the VM.
- **Scaling:** the numbers are for enwiki alone. More wikis scale the database and Parquet tier roughly with their revision counts.
