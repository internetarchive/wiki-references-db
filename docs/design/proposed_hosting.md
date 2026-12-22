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

`scripts/serving/replica.sh` assumes one host. Across machines it changes as below, under the access rules of `docs/deployment.md` (added 2026-12-22).

**The VMs are also trust boundaries.**
- **Pipeline VM:** holds the bundles, which are the archive, with full text including deleted and hidden revisions. Nothing public reaches it.
- **Primary VM:** runs Postgres only.
- **Replica + API VM:** the only public-facing machine. It holds derived data (the replica, which includes citation text from hidden revisions, and the serving snapshot) and never the bundles. Nothing on it is irreplaceable, so it is rebuilt rather than repaired after a compromise.

**Publishing is pushed from the pipeline VM, never pulled.** The public VM holds no credential into the pipeline VM.
- **publish:** `rsync --link-dest` from the pipeline VM into the replica VM's `/srv/wcd/serving`, over SSH.
- **serve** and **the guard:** the same SSH key, restricted on the replica VM to one forced command (`restrict,command=…` in `authorized_keys`). That command can only receive a snapshot, switch the API to a received snapshot and restart it, or report free space on the replica VM's disk, where paused WAL accumulates.

**The API never connects to the primary.** On one host, publish points the API at the primary while the replica catches up. Across machines that would put a primary credential and a network path to the primary on the public VM. Instead, the API keeps serving the previous snapshot from the paused replica. Replay resumes, and once the replica has reached the primary's position, the API switches to the new snapshot and the replica together. The switch comes later by the catch-up time (4 s on 2026-12-21).

**Cross-host connections** use `hostssl` from the one peer address, with `scram-sha-256` or client certificates (`cert clientcert=verify-full`, no stored password):

| Connection | From → to | Role |
|---|---|---|
| builds and refreshes | pipeline → primary | `wcd_pipeline` |
| replay pause and resume | pipeline → replica | `wcd_pipeline` (`PRIMARY_URL`, `REPLICA_URL` are already settings) |
| streaming replication | replica → primary | `wcd_replicator` |
| the API's queries | API → its local replica | `wcd_api`, peer authentication |

**Firewall per VM:**

| VM | Inbound | Outbound |
|---|---|---|
| Pipeline | SSH from admins | wiki HTTPS (sync, dumps); primary and replica 5432; replica VM SSH (publish) |
| Primary | 5432 from the pipeline and replica VMs; SSH from admins | updates only |
| Replica + API | 8000 from the proxy; SSH from admins, and from the pipeline VM for the forced command only; 5432 from the pipeline VM | primary 5432 (replication); wiki HTTPS (the API's title and freshness lookups) |

**Agents and backups.**
- An agent works on the pipeline VM. On the replica VM it needs at most read-only diagnostics.
- Backups are taken from the pipeline VM (the bundles); the other two VMs are rebuilt rather than restored.

About a day's work for `replica.sh`, plus the forced-command script, then a test publish on the ci fixture before switching over.

## Moving across

- Build the replica VM from a base backup of the primary (`pg_basebackup -X stream -C -S wcd_replica -R`), not from a fresh load.
- Copy the Parquet tier and the work directory with rsync.
- Point the API's `api.env` at the new replica, then retire the old VM's replica.

## Cheaper variant

Keep pipeline and primary on one VM, as now, with the primary on its own disk, and move only the replica and the API to a small second VM (8 vCPU, 32 GB, 3 TB). That gets the same isolation of the public site and keeps a real failover copy. The pipeline and primary still share CPU and RAM (96 GB would do), and there is a second machine to look after.

For security it gives up little. The boundary that matters is between the public API and the archive, and this variant has it. A separate primary adds isolation of disk and memory, not of trust: the pipeline owns the database either way.

## Open

- **Prices:** not recorded.
- **Disk type:** whether the current 4 TB disk is SSD- or HDD-backed was not determined from inside the VM.
- **Scaling:** the numbers are for enwiki alone. More wikis scale the database and Parquet tier roughly with their revision counts.
