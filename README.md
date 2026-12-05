# EVIL: Electric Vehicle Intelligence Layer

**The home repo for CEV's data tools.** EVIL keeps every telemetry recording the car makes, turns it into laps,
turns, straights and energy numbers, and serves all of it, along with the team's docs, to people and AI agents
through one set of read-only tools.

This README covers the whole system first, then EVIL itself.

- [The system at a glance](#the-system-at-a-glance)
- [Repos](#repos)
- [Where it runs](#where-it-runs)
- [Inside EVIL](#inside-evil)
- [Running it](#running-it)

---

## The system at a glance

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/system-dark.svg">
  <img alt="How EVIL fits together: the car and team docs feed EVIL, which serves Tern, people's AI tools and evil-ui" src="docs/diagrams/system-light.svg">
</picture>
</p>

**Words you'll see:**

| Word | Means |
|---|---|
| **Run** | One recording session of the car, from start to stop |
| **Segment** | A piece of the track: the IMS track is cut into 13 turns and 4 straights |
| **NUC** | The team's small always-on server (`cev-nuc`), where EVIL lives |
| **thor** | A shared Jetson with a GPU, where Tern's AI model runs |
| **MCP** | The standard way AI tools call outside tools; EVIL's tools are MCP tools |
| **Tailnet** | The team's private network (Tailscale); everything here is only reachable on it |

| If you want to... | Go to |
|---|---|
| Browse runs, upload a recording, ask Tern in a browser | **evil-ui**: `https://cev-evil.tail4ccb95.ts.net` |
| Ask from Discord | @ the **evil** bot, or `/evil` |
| Use the data from Claude Code, Codex or Cursor | **[evil-mcp](https://github.com/cornellev/evil-mcp)**: one install command |
| See every tool call and Tern answer | **Phoenix**: `https://cev-traces.tail4ccb95.ts.net` |
| See all the tools in one place | **Data Hub**: `http://cev-data/` |

Everything is on the CEV tailnet (Tailscale).

## Repos

| Repo | What it is | Runs on |
|---|---|---|
| **[evil](https://github.com/cornellev/evil)** (this one) | Recording catalog, parsers, classifiers (segments, laps, efficiency), the live compiler, the MCP servers, team-knowledge search, tracing | NUC |
| **[evil-ui](https://github.com/cornellev/evil-ui)** | Web app: runs / laps / turns tables, recordings and uploads, live status, a Tern chat panel | NUC |
| **[tern-llm](https://github.com/cornellev/tern-llm)** | **Tern**, the agent that answers questions by calling EVIL's tools, plus the **evil Discord bot** (`bot/`) | thor (agent), NUC (bot) |
| **[evil-mcp](https://github.com/cornellev/evil-mcp)** | One-command installer that connects your own AI client to EVIL and the team docs | your laptop |
| **[mock-daq](https://github.com/cornellev/mock-daq)** | A fake car: publishes synthetic or replayed telemetry over ROS 2, the car's bag API, and the end-to-end live test stack | anywhere with Docker |
| [RaceEngineerDashboard](https://github.com/cornellev/RaceEngineerDashboard) | RED, the live dashboard; asks Tern through its priority lane | pit laptop |
| [Cross-TeamAnalysisToolbox](https://github.com/cornellev/Cross-TeamAnalysisToolbox) | CAT, the bag/CSV viewer; replays recordings straight from EVIL | NUC |

## Where it runs

| Host | Runs | Reached at |
|---|---|---|
| **cev-nuc** | EVIL (all services below), evil-ui, Phoenix, the Discord bot, CAT, the Data Hub page | Tailscale Services, below |
| **thor** | Tern + a shared Ollama (gemma4 for answers, embeddinggemma for search) | `thor.tail4ccb95.ts.net:8000` |

| Service name (`<name>.tail4ccb95.ts.net`) | What |
|---|---|
| `cev-data` | Data Hub landing page |
| `cev-evil` | evil-ui |
| `cev-mcp` | EVIL's curated MCP tools |
| `cev-mcp-raw` | EVIL's raw-SQL MCP tools |
| `cev-knowledge` | team-knowledge MCP tools |
| `cev-traces` | Phoenix |
| `cev-search` | SearXNG, Tern's web search |
| `cev-cat` | CAT |

---

## Inside EVIL

### Data flow

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/dataflow-dark.svg">
  <img alt="How a recording becomes laps, turns and energy numbers" src="docs/diagrams/dataflow-light.svg">
</picture>
</p>

- **Raw is never thrown away.** Every upload is kept as-is in the catalog, deduplicated, with a manifest. A parser
  or classifier fix can be re-applied to all of history (`reparse`, `reclassify`).
- **Strict schemas.** Recordings are matched against `evil.telemetry.v1`, the transitional duty-cycle shape and
  `v2` (`src/evil/schemas/`). Live and uploaded data go through the same pipeline (`ingestion/pipeline.py`).
  Anything that matches none is stored and marked `skipped`, never guessed.
- **Live data has its own file.** The live compiler writes `evil_uc26_live.db`, so a big upload parse never blocks
  live writes. When the full recording of the same session is uploaded later, it is linked to the live run and
  preferred by default.
- **Classifiers are incremental.** Each one keeps its own cursor and lookback margin and declares what it depends
  on (`laps` depends on `segments`), so a new classifier is one file plus one line in `registered_classifiers.py`.

### Track segments and efficiency

The IMS track is 17 segments in lap order: 13 turns and 4 straights
(`src/evil/data/ims_2026_segments.json`).

| # | Segment | Length | | # | Segment | Length |
|---|---|---|---|---|---|---|
| 1 | Turn 1-2 | 150 m | | 10 | Turn 10 | 150 m |
| 2 | Turn 3 | 108 m | | 11 | **Straight 10-11** | 144 m |
| 3 | Turn 4 | 192 m | | 12 | Turn 11 | 131 m |
| 4 | Turn 5 | 92 m | | 13 | **Straight 11-12** | 229 m |
| 5 | Turn 6 | 58 m | | 14 | Turn 12 | 103 m |
| 6 | **Straight 6-7** (stop) | 664 m | | 15 | Turn 13 | 160 m |
| 7 | Turn 7 | 140 m | | 16 | Turn 14 | 278 m |
| 8 | Turn 8 | 95 m | | 17 | **Straight 14-1** (stop) | 987 m |
| 9 | Turn 9 | 105 m | | | | |

(stop) = holds one of the two compulsory competition stops per lap.

- Official T1 and T2 are one segment because cars take the outer path.
- Each segment starts at a **gate**, a ~80 m line across the road (GPS error at the gates is ~6.5 m). Segments tile
  the lap; crossing times are interpolated between fixes, and energy is cut at the same instants. Dropouts
  (>5 s or >120 m between fixes) drop the open segment instead of inventing one.
- **Efficiency** is miles per kWh, the same math as RED: power = max(0, V × I), energy = trapezoid over the DAQ
  clock, distance = sum of fix-to-fix ECEF distances. Stored per turn, straight, lap and run.
- Because of the stops, Straight 6-7 and Straight 14-1 aren't comparable to the other straights.
- Locations are auto-labelled by GPS (IMS = competition, B Lot = testing).

### Services

| Service | Port | What |
|---|---|---|
| `mcp-server` | 8765 | Curated read-only tools over MCP (Streamable HTTP) |
| `upload` | 8766 | Write side: `/recordings` (upload, edit, reparse), `/locations`, `/system/status` |
| `mcp-raw` | 8767 | Free-form read-only SQL over stored recordings and the catalog, in a sandboxed child process |
| `worker` | | Job queue: `fast` lane (scans), `deep` lane (parses, the only DB writer), `cache` lane (CAT) |
| `knowledge` | 8768 | Team-knowledge MCP tools, served from the index only |
| `knowledge-indexer` | | Builds the knowledge index: hourly incremental, nightly full |
| `search` | 8769 | SearXNG, the self-hosted web search Tern uses |
| `tailnet-whois` | 8770 | Turns a caller's IP into their Tailscale login for traces (profile `tailnet`) |
| `live-compiler` | | Joins the car's DDS discovery server and writes live runs (profile `live`) |

Writes never go through MCP. Uploads, the worker and the live compiler are separate processes.

### MCP tools

| Server | Tools |
|---|---|
| **evil** (curated) | `list_runs` · `list_laps` · `list_turns` · `list_straights` · `list_track_segments` · `get_turn` · `get_straight` · `compare_laps` · `compare_turn_instances` · `get_live_status` · `get_live_window` · `list_recordings` · `describe_recording` · `find_nas_files` · `read_only_sql` |
| **evil-raw** | `query_recording_sql` · `recording_schema` · `catalog_sql` |
| **cev-knowledge** | `search_team_knowledge` · `get_document` · `knowledge_sql` · `repo_activity` · `repo_changes` · `search_code` |

- Every call opens its own read-only connection (SQLite WAL), so any number of clients read at once.
- `read_only_sql` allows one `SELECT`/`WITH` on a `mode=ro` connection with a row cap and a step budget; a fuzz test
  throws adversarial SQL at it.
- Everything that comes back from a recording or a doc is untrusted data, and the server instructions say so.

### Team knowledge (`src/evil/knowledge/`)

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/knowledge-dark.svg">
  <img alt="How team docs from Confluence, Drive and GitHub become searchable" src="docs/diagrams/knowledge-light.svg">
</picture>
</p>

- **Sources:** the Confluence `cev` space (pages and attachments), the team's shared Google Drive (through a
  read-only service account), and the `cornellev` GitHub repos (READMEs, docs and text files, through a read-only
  GitHub App, plus live activity, PRs and code search).
- **Filters run before anything is stored:** restricted pages and their children, pages labelled `no-tern`,
  credential lines, tables and key-shaped strings. Pages and files whose titles say they hold credentials are
  stored as a title + link only, and their body is never read.
- **Search** mixes keywords (FTS5) and meaning (embeddings from Tern's `/embed` on thor). When thor is down it falls
  back to keyword-only.
- Only the indexer holds the Confluence token; the server answers from the index alone.
- Credentials, none in git: `knowledge.env` (`KNOWLEDGE_CONFLUENCE_TOKEN`), `secrets/drive-key.json` (Drive service
  account), `secrets/github-app.pem` + `KNOWLEDGE_GITHUB_APP_ID` (GitHub App). Drive and GitHub are simply off
  without their key.

### Tracing

Every MCP tool call from every client becomes a span in Arize Phoenix:
- what's recorded: arguments, result (first 4 KB), timing, errors
- **who called**: their Tailscale login and device, looked up by `tailnet-whois`, or Tailscale Serve's identity
  headers for callers through a `cev-*` service

Tern's questions carry their trace context, so EVIL's spans nest under the question that caused them. Tracing is off
unless `OTEL_EXPORTER_OTLP_ENDPOINT` is set, and a tool call never waits on it. Phoenix has its own compose project
in `observability/` (90-day retention).

### Layout

```
schema/                     SQL DDL (main DB + catalog), applied in order, idempotent
src/evil/
  catalog.py                recordings: staging, dedup, manifests, jobs, backups
  scan.py · parser.py       cheap scan, then strict parse into raw tables
  schemas/                  telemetry v1, v1 duty-cycle, v2 (strict)
  ingestion/                sources (ROS 2, rosbag, CSV, replay) + the shared pipeline
  classifiers/              runner (cursors), segments, laps, metrics
  tools/                    the curated MCP tools
  mcp_server.py             curated server (:8765)
  mcp_raw_server.py         raw-SQL server (:8767) + rawquery sandbox
  upload_server.py          write API (:8766)
  worker.py · parse_job.py  job lanes + isolated parse subprocess
  bag_service.py            follows the car's record button for live runs
  knowledge/                team-knowledge indexer, search and server (:8768)
  telemetry.py · tailnet.py tracing + caller identity
  scripts/                  seed track, reclassify, ingest a file, run the live compiler
observability/              Phoenix compose
tests/                      pytest (one file per module) · tests/e2e/ real-server smokes
```

---

## Running it

```bash
# .env: SEARXNG_SECRET (openssl rand -hex 32) is required; docker-compose.yml lists every other variable
docker compose up -d --build    # mcp-server, upload, mcp-raw, worker, knowledge, knowledge-indexer, search

# once per database: load the IMS track
docker compose run --rm mcp-server python -m evil.scripts.seed_reference_data track

# live, pointed at the car (DISCOVERY_SERVER_IP, BAG_SERVICE_URL in .env)
docker compose --profile live up -d live-compiler
```

Upload a recording from evil-ui, or directly:

```bash
curl -F files=@recording.db3 -F category=testing http://<host>:8766/recordings   # several -F for a bag folder
```

After changing the track or the efficiency math, rebuild the derived tables:

```bash
docker compose run --rm mcp-server python -m evil.scripts.reclassify --db /data/parsed/uc26/evil_uc26.db
```

### Tests

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
.venv/bin/python -m pytest                        # unit + integration, no network
./tests/e2e/smoke_mcp_server.sh                   # real server, real MCP client
./tests/e2e/smoke_mcp_server_concurrency.sh       # 15 concurrent MCP sessions
./tests/e2e/smoke_knowledge_server.sh             # knowledge server over HTTP
```

The full live path (fake car → DDS → live compiler → MCP → Tern → RED) is tested end to end in
[mock-daq](https://github.com/cornellev/mock-daq)'s `e2e/` stack.

---

<sub>Diagrams: the `.mmd` sources in `docs/diagrams/` are rendered with [beautiful-mermaid](https://github.com/lukilabs/beautiful-mermaid). After editing one: `cd docs/diagrams && npm install && npm run render`.</sub>
