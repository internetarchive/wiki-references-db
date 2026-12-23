# Production deployment

How to set up a WCD deployment that serves the public with each process holding only the
access it needs. It is written for an operator, or an agent working with one, building a
new host or bringing an existing one up to this standard. The build and refresh commands
themselves are in `docs/runbook.md`. Sizing and the split across machines are in
`docs/design/proposed_hosting.md`.

The templates it refers to are in `deploy/production/`, and the Postgres roles are the
migrations in `deploy/migrations/`. They have been checked with `visudo`,
`systemd-analyze verify` and `security`, and `nft -c`; the migrations were run twice on a
scratch cluster. Since 2026-12-22 the serving host runs on them: the three units, sudoers,
`pg_hba`, the firewall and the migrations, with that host's data paths (plan §§46–47). The
nginx file has not been installed: the proxy runs on another host. §11 gives the order for bringing an
existing host up to it.

---

## 1. Principles

1. **Retain and restrict.** The bundles keep every revision collected, including those the
   wiki later deletes or hides. The API is the only way the public reaches the data, and it
   applies the wiki's deletions when it serves (§3).
2. **One identity per job.** Sync, the pipeline and the API run as different OS users with
   different Postgres roles. Each can read and write only what its job needs (§5, §6).
3. **Root is for people.** No service holds general sudo. Changing users, Postgres roles,
   `pg_hba.conf`, units or the firewall is done by a named human operator.
4. **No secrets in the checkout.** Settings live in `/etc/wcd/*.env`, one file per service,
   readable by root and, for the pipeline's, by the pipeline alone. The code directory holds no `.env`.
5. **The API is untrusted input's first stop.** It runs read-only in a systemd sandbox
   behind a reverse proxy that limits rate and methods.
6. **Agents operate the pipeline, not the host.** An agent acts as the pipeline user and can
   restart the API; anything needing root, or outside the pipeline's own outputs, goes to a
   human (§9).

## 2. What is protected, and from whom

| Asset | Why it matters | Who could misuse it | Control |
|---|---|---|---|
| Bundles (`/srv/wcd/sync`) | The only copy of revisions the wiki has since deleted or hidden; can't be fetched again | Anyone with file access; a compromised API | Only `wcd-sync` writes, only the pipeline reads; the API can't see them; offsite copy (§10) |
| Database and Parquet tier | Derived from the bundles; holds citation text from hidden revisions | A compromised API; a mistaken command | API reads through a read-only role and a serving snapshot; the pipeline alone writes |
| Write access to the database | Could alter what the public is served | The API process, if compromised | `wcd_api` is SELECT-only, read-only transactions, timeouts |
| Settings and credentials | DB passwords when connections cross hosts, contact addresses | Any local user | `/etc/wcd`, modes 600/640 (§6) |
| The service itself | One request or one edit could exhaust it | Public clients; wiki editors (wikitext is untrusted) | Proxy rate limits; API statement timeout and caps (plan §43); extraction time limit per revision (plan §44) |
| The host | Root compromise exposes everything | Services, agents | Services have no root; sandboxed units; firewall |

## 3. Retention and access policy

- **Nothing is expunged automatically.** A page deleted on the wiki, or a revision whose
  text is hidden, stays in the bundles, the Parquet tier and the database. `wcd tombstones`
  derives what is deleted from the wiki's log events, and the API leaves those out of every
  answer (plan §41). Undeletion lifts the tombstone, and the data is served again without a
  rebuild. Keeping deleted revisions also makes the archive resilient to censorship.
- **Contributors likewise.** The bundles keep each revision's contributor user id, as part of
  the immutable revision data RevisionChest records; usernames are not collected. When the
  wiki hides a revision's contributor, `wcd tombstones` records it in
  `contributor_tombstones`. Nothing may serve or share a user id for those revisions: any
  future use of user ids (in WCD or another consumer of the bundles) filters on that table.
- **Access is the boundary.** Because the hidden text is retained, the files must stay
  where only the pipeline can read them. The public sees only what the API serves.
- **Suppressions** (oversight) are in a log that anonymous clients can't read, so they
  never reach `log_events`. The public revisions API does show a revision as hidden.
  *Planned:* a periodic pass that asks the wiki about the revision ids held and adds
  tombstones for any now hidden.
- **Compaction is for distribution.** Copies of the data given to others (a dump, a mirror,
  a researcher's extract) should be produced by a compaction step that leaves out
  tombstoned revisions. The step writes a new copy and never touches the archive.
  *Planned:* not yet built.

## 4. Topology

Two layouts, both covered by this guide:

- **One host** runs sync, the pipeline, the Postgres primary and replica, and the API. The
  firewall admits the reverse proxy to the API port and nothing else.
- **Split hosts** (`docs/design/proposed_hosting.md`): pipeline, primary, and replica + API.
  The machines are also trust boundaries: the pipeline VM holds the archive, the replica + API
  VM is the only one the public reaches, and it never holds the bundles. If budget allows
  only two machines, keep the API and replica apart from the archive; that is the boundary
  that matters.

The reverse proxy runs on its own host in either layout.

### Rules for split hosts

- **Publishing is pushed from the pipeline VM, never pulled.** The public VM holds no
  credential into the pipeline VM.
  - The snapshot goes by `rsync --link-dest` over SSH.
  - The same key is restricted on the replica VM to one forced command (`restrict,command=…`
    in `authorized_keys` of `wcd-pipeline` there). It can only receive a snapshot, switch the
    API to it and restart it, or report free disk space for the guard.
- **The API never connects to the primary.** It serves the previous snapshot from the paused
  replica until the replica has caught up after a refresh, then switches to the new snapshot
  and the replica together. On one host, publish uses the primary for that window instead.
- **Cross-host Postgres connections** use `hostssl` from the one peer address, with
  `scram-sha-256` or client certificates (`cert clientcert=verify-full`):
  - pipeline → primary as `wcd_pipeline`;
  - pipeline → replica as `wcd_pipeline` (replay pause and resume);
  - replica → primary as `wcd_replicator`.

  The API reaches its local replica by peer authentication, with no secret.
- **Firewall per VM.** Inbound only:
  - **Pipeline:** SSH from admins.
  - **Primary:** 5432 from the pipeline and replica VMs.
  - **Replica + API:** 8000 from the proxy; SSH from admins and the pipeline VM (forced
    command); 5432 from the pipeline VM.

  The full table, with outbound, is in `proposed_hosting.md`.
- **Agents** work on the pipeline VM. On the replica + API VM they get read-only diagnostics
  at most.
- **Backups** are taken on the pipeline VM. The other two are rebuilt, not restored (§10).

`scripts/serving/replica.sh` implements the single-host form today. The split form (push
publish, the forced command, switching after catch-up) is to be built with the move.

## 5. Identities

### OS users and groups

| User | Groups | Runs | Shell |
|---|---|---|---|
| `wcd-sync` | `wcd-bundles` (primary) | `wcd-sync.service` (RevisionChest sync) | none |
| `wcd-pipeline` | `wcd-pipeline`, `wcd-bundles`, `wcd-serve` | `wcd-refresh.service`, builds, `scripts/serving/replica.sh` | none (operators use `sudo -u`) |
| `wcd-api` | `wcd-api`, `wcd-serve` | `wcd-api.service` | none |
| `wcd-agent` | — | an agent's session (§9) | bash |
| operators | `wcd-admin` | administration, with their own SSH keys and sudo passwords | bash |

- `wcd-bundles` can **read** the bundles. `wcd-serve` can **read** the serving snapshot.
- Only `wcd-pipeline` may `sudo`, and only to run `systemctl restart wcd-api`
  (`deploy/production/sudoers-wcd`). If the image's cloud-init gave an operator
  `NOPASSWD:ALL`, a later `PASSWD: ALL` line for that user in `/etc/sudoers.d/wcd` requires
  the password again without editing cloud-init's file.

### Postgres roles

| Role | Can | Logs in as (ident map `wcd`) |
|---|---|---|
| `wcd_pipeline` | owns `wcd` and every table; pauses and resumes replay; `pg_monitor` | OS `wcd-pipeline` |
| `wcd_api` | `SELECT` only, read-only transactions, 60 s role timeouts, no temp tables | OS `wcd-api` |
| `wcd_test` | owns `wcd_test` only; can't connect to `wcd` | OS `wcd-pipeline`, `wcd-agent` |
| `wcd_replicator` | `REPLICATION` only | OS `postgres` (the replica cluster) |
| `postgres` | superuser | OS `postgres`, for operators |

`PUBLIC` has no `CONNECT` or `TEMPORARY` on either database. The distribution's catch-all
`local all all peer` is removed, so a role not listed can't connect (`deploy/production/pg_hba-wcd.conf`).

## 6. Filesystem layout

| Path | Owner:group | Mode | Written by | Read by |
|---|---|---|---|---|
| `/srv/wcd/app` (git checkout) | `root:root` | 755, files 644 | operators (deploy) | everyone below |
| `/srv/wcd/venv` | `root:root` | 755 | operators (deploy) | everyone below |
| `/usr/local/bin/RevisionChest` | `root:root` | 755 | operators | `wcd-sync` |
| `/srv/wcd/sync/<domain>/` (bundles, `meta/`) | `wcd-sync:wcd-bundles` | 2750, files 640 | `wcd-sync` | `wcd-pipeline` |
| `/srv/wcd/work` (refresh work dir, staging, DuckDB spill) | `wcd-pipeline:wcd-pipeline` | 750 | `wcd-pipeline` | — |
| `/srv/wcd/parquet` (the Parquet tier) | `wcd-pipeline:wcd-pipeline` | 750 | `wcd-pipeline` | — |
| `/srv/wcd/serving` (snapshots, `api.env`) | `wcd-pipeline:wcd-serve` | 2750, files 640 | `wcd-pipeline` (publish) | `wcd-api` |
| `/etc/wcd/pipeline.env` | `root:wcd-pipeline` | 640 | operators | `wcd-pipeline` (sourced by hand for manual runs, §9) |
| `/etc/wcd/api.env`, `/etc/wcd/sync.env` | `root:root` | 600 | operators | systemd, which reads `EnvironmentFile=` as root before dropping privileges |
| Postgres data and WAL | `postgres:postgres` | 700 | Postgres | — |

- **Disks.** Put the Postgres data directory on its own filesystem if the host has one, so
  a refresh that fills the work disk can't stop the database (plan §34).
- **Sandboxes.** The units add `InaccessiblePaths=` over the modes above. For example,
  `wcd-api` can't see `/srv/wcd/sync`, `/srv/wcd/work` or `/srv/wcd/parquet` even if a
  file mode is wrong.

## 7. Setting up a host

Run as an operator (`wcd-admin`). Each step can be checked before the next (§8).

### 7.1 Base system

- Debian 13 (or current stable), with security updates applied automatically
  (`unattended-upgrades`) and time synced.
- SSH by key only (`PasswordAuthentication no`, `PermitRootLogin no`), for operators and
  `wcd-agent`.
- Packages: `postgresql-17`, `nftables`, `git`, `rsync`, `zstd`, and `uv` installed system-wide
  (`/usr/local/bin/uv`). Rust ≥ 1.85 only where RevisionChest is built.

### 7.2 Users, groups, directories

```
sudo groupadd --system wcd-bundles && sudo groupadd --system wcd-serve && sudo groupadd wcd-admin
sudo useradd --system --gid wcd-bundles --home-dir /nonexistent --shell /usr/sbin/nologin wcd-sync
sudo useradd --system --user-group --groups wcd-bundles,wcd-serve --home-dir /nonexistent --shell /usr/sbin/nologin wcd-pipeline
sudo useradd --system --user-group --groups wcd-serve --home-dir /nonexistent --shell /usr/sbin/nologin wcd-api
sudo useradd --create-home --shell /bin/bash wcd-agent          # only if an agent will operate it

sudo install -d -o root -g root -m 755 /srv/wcd /srv/wcd/app /etc/wcd
sudo install -d -o wcd-sync -g wcd-bundles -m 2750 /srv/wcd/sync
sudo install -d -o wcd-pipeline -g wcd-pipeline -m 750 /srv/wcd/work /srv/wcd/parquet
sudo install -d -o wcd-pipeline -g wcd-serve -m 2750 /srv/wcd/serving
```

Add each operator to `wcd-admin`, then install the sudoers rules:

```
sudo visudo -cf deploy/production/sudoers-wcd && sudo install -m 440 deploy/production/sudoers-wcd /etc/sudoers.d/wcd
```

### 7.3 Code

- **Checkout.** Deploy a merge commit of `main`, never a working branch, into the root-owned
  checkout, together with its submodules:

  ```
  sudo git clone --recurse-submodules https://github.com/internetarchive/wiki-references-db /srv/wcd/app
  sudo git -C /srv/wcd/app checkout <merge commit> && sudo git -C /srv/wcd/app submodule update --init --recursive
  ```

- **Venv.** Build it outside the checkout, as root, so the services can run it but not
  change it:

  ```
  sudo env UV_PROJECT_ENVIRONMENT=/srv/wcd/venv uv sync --frozen --all-packages --project /srv/wcd/app
  ```

- **RevisionChest:**

  ```
  (cd rust/revisionchest && cargo build --release)
  sudo install -m 755 target/release/RevisionChest /usr/local/bin/
  ```

- **No `.env`.** There must be no `.env` in `/srv/wcd/app`. The pipeline and the API load a
  `.env` from the code's directory or its parents (python-dotenv), so a stray one there would
  give every service its contents. A `.env` the process can't read (another user's, as when
  a service user runs a command from a development checkout) is skipped with a warning.

### 7.4 Postgres

1. **Settings** (`conf.d/wcd.conf`). Besides the build settings in the runbook:

   ```
   listen_addresses = 'localhost'        # or the private address, for split hosts
   password_encryption = scram-sha-256
   ssl = on                              # required for any hostssl line
   max_slot_wal_keep_size = '200GB'      # a dead replica can't fill the disk
   temp_file_limit = '500GB'             # one runaway spill fails one query, not the server
   log_connections = on
   log_disconnections = on
   ```

2. **Roles, databases and grants** come from the deployment migrations in
   `deploy/migrations/`. They are idempotent, so the runner applies all of them in order,
   on a new host and again on every deploy:

   ```
   deploy/migrations/apply.sh
   ```

   - **A host built before the service roles** (every object owned by one login role) is
     handed over with `-v legacy_owner=<role>`.
   - **Operators:** `-v operator=<role>` makes an operator's login role a member of
     `wcd_pipeline` and `wcd_test`.
   - **New migrations:** a change to roles or grants is a new numbered file, never an edit
     made by hand on one host.

3. **Authentication.** Operators connect by name (one `local all <operator> peer` line each).
   Replace `pg_hba.conf` with the lines in
   `deploy/production/pg_hba-wcd.conf`, and add its ident map to `pg_ident.conf`, for every
   cluster. Then:

   ```
   SELECT pg_reload_conf();
   SELECT * FROM pg_hba_file_rules WHERE error IS NOT NULL;   -- must return nothing
   ```

4. **The replica**, from a base backup taken as `wcd_replicator` with a slot:

   ```
   pg_basebackup -U wcd_replicator -X stream -C -S wcd_replica -R -D <replica data dir>
   ```

   `primary_conninfo` then names `wcd_replicator`, never `postgres`.

### 7.5 Settings files

| File | Template | Holds |
|---|---|---|
| `/etc/wcd/pipeline.env` | `example.env` | `DATABASE_URL=postgresql:///wcd`, `PARQUET_DIR=/srv/wcd/parquet`, `DUCKDB_TEMP_DIRECTORY=/srv/wcd/work/duckdb`, `REFRESH_*` (with `REFRESH_SYNC_DIR` under `/srv/wcd/sync`, `REFRESH_WORK_DIR=/srv/wcd/work/refresh`), `SERVING_DIR=/srv/wcd/serving`, `API_SERVICE=wcd-api`, `WCD_RUN_ID` |
| `/etc/wcd/api.env` | `deploy/production/api.env.example` | `API_HOST` and the `API_*` settings |
| `/etc/wcd/sync.env` | `deploy/production/sync.env.example` | `SYNC_DOMAIN`, `SYNC_SINCE`, the User-Agent |

- Install each file with the owner and mode from §6.
- Contact addresses should be a role address, not a person's.
- No database URL carries a password unless the connection crosses hosts.

### 7.6 Services

```
sudo install -m 644 deploy/production/wcd-sync.service deploy/production/wcd-api.service \
    deploy/production/wcd-refresh.service deploy/production/wcd-refresh.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now wcd-sync
# the first build (runbook) as wcd-pipeline, then a first publish:
sudo -u wcd-pipeline bash -c 'set -a; . /etc/wcd/pipeline.env; set +a; cd /srv/wcd/app; scripts/serving/replica.sh publish'
sudo systemctl enable --now wcd-api wcd-refresh.timer
```

### 7.7 Network

- **Host firewall.** Adjust the addresses in `deploy/production/nftables-wcd.conf`, then:

  ```
  sudo nft -c -f deploy/production/nftables-wcd.conf
  sudo install -m 644 deploy/production/nftables-wcd.conf /etc/nftables.conf
  sudo systemctl enable --now nftables
  ```

  Keep one SSH session open, and log in again in a second before closing it.
- **Bind address.** `wcd-api` binds to the private address (`API_HOST`), never `0.0.0.0` on
  a host with a public interface.
- **Reverse proxy.** `deploy/production/nginx-wcd.conf` (nginx) and
  `deploy/production/Caddyfile-wcd` (Caddy) give TLS, read-only methods, a 40 s upstream
  timeout over the API's 30 s, and per-client rate limits, stricter on citation and template
  routes. Caddy needs the third-party `caddy-ratelimit` module (the Caddyfile says how to add
  it) and has no per-client connection limit like nginx's `limit_conn`.

## 8. Checking it

Run these after setup, and after any change to users, units or Postgres. Each line states
what it should show.

```
# the API can't see the archive, the pipeline's data or other services' settings  → "No such file" / "Permission denied"
sudo -u wcd-api ls /srv/wcd/sync /srv/wcd/parquet /srv/wcd/work
sudo -u wcd-api cat /etc/wcd/pipeline.env /etc/wcd/sync.env
# … but can read the serving snapshot  → a listing
sudo -u wcd-api ls /srv/wcd/serving/parquet
# the bundles' readers  → wcd-sync and the wcd-bundles group only
stat -c '%U:%G %a' /srv/wcd/sync /srv/wcd/sync/*/* | sort | uniq -c
# the API's role reads and can't write  → a count, then "permission denied"
sudo -u wcd-api psql "postgresql:///wcd?user=wcd_api" -c 'SELECT count(*) FROM page_tombstones'
sudo -u wcd-api psql "postgresql:///wcd?user=wcd_api" -c 'CREATE TABLE x (i int)'
# the test role can't reach the real database  → "no pg_hba.conf entry" / "permission denied"
sudo -u wcd-pipeline psql "postgresql:///wcd?user=wcd_test" -c 'SELECT 1'
# the API's backends  → wcd_api only
sudo -u postgres psql -d wcd -c "SELECT usename, count(*) FROM pg_stat_activity WHERE datname = 'wcd' GROUP BY 1"
# sudo  → wcd-pipeline: only the restart; wcd-api, wcd-sync: none
sudo -l -U wcd-pipeline; sudo -l -U wcd-api; sudo -l -U wcd-sync
# sandboxes  → wcd-api and wcd-sync "OK", wcd-refresh "MEDIUM" (it keeps the one sudo)
systemd-analyze security wcd-api wcd-sync wcd-refresh
# listening sockets  → Postgres on localhost (or the private address), wcd-api on API_HOST:8000, sshd
sudo ss -ltnp
# from a host that is not the proxy  → refused or timed out
curl -m 5 http://<API_HOST>:8000/healthz
# through the proxy  → 200; past the rate limit → 429
curl -s -o /dev/null -w '%{http_code}\n' https://<site>/healthz
# the API's limits (plan §43)  → 422
curl -s -o /dev/null -w '%{http_code}\n' 'https://<site>/api/v2/pages/en.wikipedia.org/736/citations?offset=100001'
```

## 9. Agents

An agent (Claude Code or similar) can build, refresh, debug and publish on a host set up
this way without being able to damage the host or the archive.

- **Account.** `wcd-agent`, its own SSH key, no password, not in `wcd-admin`. It works in its
  own checkout (`~wcd-agent/wcd`) and venv for development and tests.
- **Tests.** `WCD_TEST_DATABASE_URL=postgresql:///wcd_test?user=wcd_test`. The role can't
  connect to `wcd`, so a mistaken URL fails instead of dropping the real schema. Point
  `STAGING_DIR` and `DUCKDB_TEMP_DIRECTORY` at a directory of the agent's own: a `.env` in the
  development checkout may name the pipeline's, which the agent can't write.
- **Operating the pipeline.** `sudo -u wcd-pipeline …`, with the pipeline's settings:

  ```
  sudo -u wcd-pipeline bash -c 'set -a; . /etc/wcd/pipeline.env; set +a; cd /srv/wcd/app; /srv/wcd/venv/bin/wcd <command>'
  ```

  It can do anything the pipeline can do to the pipeline's data, read logs, and restart the
  API. It can't write the bundles, read the API's or sync's settings, or act as root.
- **What it hands to a human:**
  - any `sudo` beyond those rules: users, Postgres roles or `pg_hba.conf`, units, the
    firewall, packages;
  - deleting anything that a step can't recreate by re-running;
  - stopping or disabling sync or the refresh timer;
  - deploying code to `/srv/wcd/app`, which is root-owned: the agent opens a PR, a human
    merges it, and an operator deploys it (§10).
- **Credentials.** A GitHub token that can push branches and open PRs on the WCD repositories
  and do nothing else (no merge, no admin). No service user holds one.
- **Outside services.** No personal details of the operators in requests (the User-Agent
  uses the role address from `sync.env`).

## 10. Operations

- **Deploying a change:**
  1. Run the change's tests on the merge commit (in the agent's or an operator's checkout,
     with the Postgres tier against `wcd_test`).
  2. `sudo git -C /srv/wcd/app fetch && sudo git -C /srv/wcd/app checkout <merge commit>`,
     then `submodule update`.
  3. `sudo env UV_PROJECT_ENVIRONMENT=/srv/wcd/venv uv sync --frozen --all-packages --project /srv/wcd/app`.
  4. Restart `wcd-api` if the API changed.

  Wait for a running refresh to finish if the pipeline changed; the refresh holds a lock in
  its work directory. Some changes need a schema step first (for example, plan §41's
  tombstone tables need `wcd init-db` before the API restarts). Their PRs say so.
- **Backups.**
  - The bundles and their `meta/` are the archive, and the only copy of revisions the wiki
    has since removed. Copy them daily to storage that the host can append to but not
    delete from, with encryption keys held by the operators. The host's own credentials
    must not be able to remove backups.
  - The database and Parquet tier can be rebuilt from the bundles (about two days for
    enwiki). A weekly `pg_basebackup` saves that time.
  - Also back up `/etc/wcd` and the Postgres configuration.
- **Undeletion** needs nothing: the next `wcd tombstones` (each refresh runs it) sees the
  restore event and lifts the tombstone.
- **Rotating credentials.** Peer-authenticated roles have none. A `scram-sha-256` password
  (split hosts) is changed with `ALTER ROLE … PASSWORD` and the matching `/etc/wcd` file,
  then a restart of the service that uses it.
- **If the API host is compromised.** Its role can't write, and it can't see the archive.
  Rotate any cross-host password, rebuild the API host, and check `pg_stat_activity` and
  the Postgres connection logs for other roles.
- **Logs.** journald for the services; Postgres logs connections. Keep them for at least
  90 days.

## 11. Bringing an existing host up to this layout

A host set up before this guide usually runs everything as one user. Migrate in this order,
least disruptive first; each step can be checked with §8 and undone on its own:

1. Tighten the mode of any settings file in the checkout (`chmod 600`), then move settings
   to `/etc/wcd`.
2. Run sync as `wcd-sync.service` if it runs any other way: a service restarts after a
   reboot or crash.
3. Give the replica `wcd_replicator` if it streams as a superuser.
4. Install the firewall.
5. Run `wcd-api` as `wcd-api`, sandboxed, with the serving snapshot readable by `wcd-serve`
   (`deploy/production/wcd-api.service`).
6. Create `wcd-pipeline` and `wcd-sync`, then hand over the data:
   `REASSIGN OWNED BY <old owner> TO wcd_pipeline` and `chown` the data trees per §6.
7. Replace `pg_hba.conf` with the named-role lines and the ident map.
8. Last, remove any blanket sudo the old user had.
