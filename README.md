# news-tldr.com

Source code for the RSS aggregator and summarizer at https://news-tldr.com.

## Overview

news-tldr.com is a filesystem-backed RSS aggregator that parses web feeds, extracts article content, groups related coverage into durable topics/events, and uses AI/LLMs to generate concise neutral TL;DR summaries. Published news content is fully static and served at [news-tldr.com](https://news-tldr.com/); an isolated origin endpoint optionally synchronizes anonymous read history.

## Key Features

- **RSS/Atom Feed Parsing**: Periodic updates of subscribed sources.
- **Text-Only Collection**: Article feeds and page text are retained without downloading publisher image assets.
- **Filesystem Pipeline**: JSON artifacts and a SQLite state database connect collection, aggregation, editorial, and presentation stages without a server runtime.
- **AI-Powered Summaries**: Automatic generation of brief, sourced summaries across multiple articles covering the same event.
- **Static Presentation**: A dependency-free Python renderer builds the reader interface from editorial JSON and publishes it without a server runtime.
- **Optional Anonymous Sync**: Readers can share a private capability link to synchronize three days of read-story state without an account.

## Project Resources

For developers and agents working on the project, refer to these documents:

- **[docs/design.md](docs/design.md)**: Canonical system architecture, data contracts, trust boundaries, and deployment design.
- **[docs/pipeline.md](docs/pipeline.md)**: Current pipeline execution model, stage ownership, concurrency, and failure behavior.
- **[docs/plan.md](docs/plan.md)**: Completed milestones and remaining backlog.
- **[docs/style.md](docs/style.md)**: Python and generated-frontend coding conventions.
- **[AGENTS.md](AGENTS.md)**: Agent working agreements and chronological handoff history.

## Getting Started

Add RSS or Atom sources to `config/feeds.json`. Copy the example entry, set a stable `source_id`, provide the `feed_url`, and set `enabled` to `true` when the source should be collected.

## Development Setup

The project uses a Python virtual environment located in `.venv` for local python3 dependencies.

### Virtual Environment

To activate the virtual environment and install dependencies:
```bash
source .venv/bin/activate
pip install -r requirements.txt
```

This installs the feed parser, HTTP client, article extraction, and scraper dependencies used by the collection pipeline.

Any scripts or pipeline executions should run using the Python interpreter inside `.venv` (e.g., `./.venv/bin/python`).

After an OS upgrade changes the Python minor version, rebuild the virtual
environment and reinstall `requirements.txt`; old version-specific site-packages
cannot be reused. Production `.venv` currently links to an environment under
ignored `data/state/`, created with the explicit `python3.14` interpreter so a
change to the system `python3` alias cannot silently switch it. Keep the prior
environment as a rollback backup until the rebuilt environment passes tests,
`pip check`, and `pipeline.cli run --dry-run --verbose`.

The scheduled wrapper treats exit code 3 from its schedule/lock checks as an
intentional skip. Import failures and other check errors exit nonzero and emit
an error to stderr for cron; lock-check diagnostics also remain in the pipeline log.

### Hosted LLM Setup

Article digestion, story aggregation, editorial generation, and homepage curation
use the hosted routing below through the project's `httpx`-based clients.
Gemini remains the fallback for every selected Claude role.
Create a local `.env` file with an AI Studio API key and the two model tiers:

```bash
GEMINI_API_KEY=your-ai-studio-api-key
GEMINI_BULK_MODEL=gemini-3.5-flash-lite
GEMINI_REVIEW_MODEL=gemini-3.8-flash
GEMINI_REVIEW_FALLBACK_MODELS=
GEMINI_REVIEW_LAST_RESORT_MODELS=
GEMINI_REVIEW_FLEX_MODELS=gemini-3.8-flash
GEMINI_REVIEW_LITE_FALLBACK_MODEL=gemini-3.5-flash-lite
```

The following Gemini tiers describe the fallback configuration; selected roles
use Haiku first as described below. `GEMINI_MODEL` remains a supported fallback for the bulk tier. The `.env` file
is ignored by git and must not be committed. Bulk digestion, grouping, scoring,
candidate discovery, editorial evidence extraction, the regeneration gate, and
homepage category sections use 3.5 Flash-Lite with minimal thinking. Borderline
article-filter decisions, drafting, verification, Top News curation, and final
event-merge fallback decisions use 3.8 Flash with low thinking, including
editorial verification. No older full-Flash model is in the default chain.
Deduplication may fall
back once more to 3.5 Flash-Lite, but a Lite result can only reject or defer a
pair and can never authorize a merge. Gemini calls use structured output and validated responses. Safety-sensitive editorial inputs that produce empty
responses across all full-Flash tiers get one compact digest/key-fact retry on
the same full-Flash chain; drafting and verification never use Lite.

Review calls try half-price **3.8 Flash Flex** before **3.8 Flash standard**.
Bulk calls retry their Flash-Lite model on Flex. Retryable
capacity/transport failures cool each model and tier for 45 seconds. Workers
sharing a client share a ten-minute outage window (`llm.flex_retry_seconds`);
standard pricing is allowed only after that window expires. A successful Flex
response resets the outage for subsequent calls; in-flight calls retain their
deadline. Queued calls reuse an expired window while the
outage persists, instead of each waiting another ten minutes. Each Flex request
is limited to the smaller of 60 seconds, its remaining window, and
`llm.flex_budget_seconds[purpose]`. After expiry, a queued call may make one
recovery probe of up to 60 seconds on a model whose cooldown has elapsed.
Empty responses are not repeatedly retried during the Flex wait; wholly empty
results retain the editorial compact-input repair path.
Non-retryable errors propagate. Verbose output reports cooldowns, waits and
standard fallback. `GEMINI_REVIEW_FLEX_MODELS` overrides the ordered Flex list;
the legacy `GEMINI_REVIEW_FLEX_MODEL` moves one model to its front.
`GEMINI_FLEX_DISABLED=1` or a zero purpose budget disables Flex; setting the
retry window to zero restores immediate standard fallback. Standard-tier
failures retain their five-minute cooldown.

`llm.prices` holds per-million-token rates so `llm-usage` reports
dollars; usage rows record thinking tokens, cached tokens and the service tier
returned by the API.

### Claude routing and fallback

Production enables `llm.claude.enabled` in `config/pipeline.json`. Add
`CLAUDE_API_KEY` to the ignored `.env`; the adapter uses the existing `httpx`
dependency and the direct Anthropic Messages API.

| Haiku 5.5 thinking | Roles |
| --- | --- |
| Medium | Article filtering, event membership, newsworthiness, Top News, category sections |
| High | Article digestion, ordinary editorial drafts, material-update gate |

Existing free attempts run first. Political framing, evidence extraction, active-event
filtering, grouping, coherence, prescreening and final verification retain their
previous routes; Jev remains the duplicate reviewer. The optional local Top News
route remains disabled, and still precedes hosted ranking if enabled later.

Claude gets one request with a 120-second timeout and a 16,384-token output budget.
Missing keys, API errors (including exhausted credits), timeouts, incomplete JSON
and schema violations fall through to the original purpose-specific Gemini chain,
including its Flex retries. Existing digest/scoring domain validators also fall
through on rejected Claude responses. Editorial verification and repair limits remain
unchanged; a rejected story is never automatically approved through fallback.

Workers share a Claude cooldown within each pipeline process: 60 seconds for
transient/response failures, one hour for request/authentication/billing failures,
or longer when `Retry-After` requires it. Later requests may probe again after the
cooldown; a new scheduled process also probes, allowing recovery after a credit top-up.
Returned discarded responses retain usage and estimated charges. Transport failures
without returned usage can have unknown charges. Prices under `llm.claude.prices`
include the higher rate above 100,000 input tokens; thinking is billed only once.

Set `CLAUDE_DISABLED=1` or `llm.claude.enabled=false` to restore the previous routing.
Explicit backend/model selections for evaluations stay pinned. Configuration changes
apply to newly created clients; running jobs keep their loaded configuration.
The pre-rollout configuration is saved in ignored
`data/state/upgrade-backups/claude-routing-20261010/pipeline.json`.

### OpenRouter Backend and Model Experiments

OpenRouter is an opt-in alternative for every LLM pipeline stage and the private
editorial evaluation harness. It uses the existing HTTP client dependency. Add
`OPENROUTER_API_KEY` to the ignored `.env`; a key alone does not change routing.
Choose `LLM_BACKEND=openrouter` for both tiers, or set `LLM_BULK_BACKEND` and
`LLM_REVIEW_BACKEND` independently. Select explicit model IDs with
`OPENROUTER_MODEL`, or the tier-specific `OPENROUTER_BULK_MODEL` and
`OPENROUTER_REVIEW_MODEL`. The default backend remains direct Gemini, including
its Flex and model-fallback policies. The explicit `openrouter` backend stays on
the selected model without automatic fallback to another model or Gemini.

Production enables `LLM_BACKEND=free-first` in the ignored `.env`:

| Work normally assigned to | Preferred routing |
| --- | --- |
| Flash | Haiku for selected roles below → existing Gemini Flash chain |
| Flash-Lite | Nemotron 3 Super while confirmed $0 and free quota remains → Haiku for selected roles → existing Gemini Flash-Lite chain |

Union Alpha was removed from the rotation on September 18, 2026 after its free
preview ended. Verification and coherence reviews retain Gemini; duplicate review
retains Jev with Gemini fallback. Ordinary drafting uses Haiku, with Gemini verification.
Draft and verification remain separate calls.
Source-evidence checks, content validation, repair limits and rejected-story
handling remain active. Semantic rejection still uses the existing stage repair
policy; it is not automatically overturned by asking a paid model to approve it.

Invalid Nemotron shapes fall through immediately to the paid route (selected Haiku
roles, otherwise Flash-Lite). Local domain validation also triggers that fallback
for digestion, grouping, scoring and evidence extraction. Subsequent repairs for
that task stay on the paid route, retain its
normal retry allowance, and account for rejected responses. Other workers may
continue using Nemotron. This adds no full-Flash validation call; existing
filter, membership and editorial verification guards remain in place.

The router checks the live model catalog and account free-request counter, caching
metadata for 60 seconds. Unknown prices or quota skip Nemotron. Every candidate
request also enforces zero input, output and per-request prices through provider
price ceilings. Paid OpenRouter variants are never selected.

`llm.free_routing` in `config/pipeline.json` controls the defaults: **two attempts
per candidate**, 90-second request timeout, 120-second shared failure cooldown,
40 in-flight calls per model (matching the largest stage worker pool), and
20 attempts per minute per model, spaced about three seconds apart. Nemotron's
`free_requests_per_minute` can lower its 20-RPM ceiling.
Workers queue in arrival order for each model, including retries and saturated
local slots. All stages share this pacing within the process. Waiting workers
consume neither daily quota nor active-request slots.

429 responses set a shared `rate_limit_retry_seconds` cooldown (60 seconds by
default, extended by longer `Retry-After` hints), then retry within the two-attempt
limit. `max_wait_seconds` sets a shared admission deadline 180 seconds from the
start of each routed request, covering queue admission and all retries. No further
waiting is allowed after it expires; an immediately available candidate can still
run, and an admitted request retains its 90-second timeout. A cooldown extending
beyond the deadline skips immediately. Other exhausted transport failures
keep the existing 120-second cooldown and fallback behavior.

Workers share quota reservations and cooldowns across stages within the process.
Failed attempts consume local quota reservations conservatively until the next UTC day; external
account usage is reconciled by the periodic key check. Separate processes do not
share the minute pacing; avoid simultaneous external evaluations using this key.
API limits remain authoritative, including upstream capacity and token limits.
Returned rejected responses are included in usage accounting when a fallback
succeeds. Verbose output explains routing, waits, skips and failures.

Set `LLM_BACKEND=gemini` to disable this policy. Tier-specific backend settings
override the global choice; explicit evaluation backend flags override both.
The Gemini fallback keeps its existing Flex retry and model chain behavior.
Monthly savings depend on availability, quota and completed workload; this is
not a $100 spending cap.

List currently available free models advertising structured output (catalog
lookup only; no API key or inference charge):

```bash
./.venv/bin/python scripts/openrouter-models.py --free --structured
```

Compare draft models on the same five synthetic news fixtures while keeping
direct Gemini for evidence extraction and independent verification:

```bash
./.venv/bin/python scripts/evaluate-editorial.py --verbose \
  --backend openrouter \
  --model nvidia/nemotron-3-super-120b-a12b:free \
  --model nex-agi/nex-n2.5-mini:free \
  --evidence-backend gemini --verification-backend gemini \
  --output data/evaluations/openrouter-editorial.json
```

Use `--limit 1` for a smoke evaluation or `--dry-run` to preview without calls.
`--evidence-model` and `--verification-model` pin those roles; their corresponding
backend flags allow other combinations. Model selections passed to this script
do not change production routing. A free draft model does **not** make the Gemini
extraction and verification calls free. Reports record actual returned models,
hosting providers, per-response timing, tokens, and costs, including returned
responses that subsequently fail validation. Reports are checkpointed after each
case under ignored `data/evaluations/`; they do not publish stories or update
production article state. The five fixtures are a smoke test, not a quality benchmark.

The default `OPENROUTER_RESPONSE_FORMAT=json_schema` converts the pipeline's
schemas to strict JSON Schema and requires compatible provider endpoints.
`json_object` is an explicit alternative for models supporting JSON mode only;
the schema is included in the instructions and existing stage validators still
apply. Unsupported parameters, malformed JSON, refusals, and truncated answers
fail the request. There is no automatic downgrade to unstructured text.
`OPENROUTER_REASONING_EFFORT` and `OPENROUTER_MAX_OUTPUT_TOKENS` control reasoning
and output budgets; unset reasoning leaves the model default. Gemini-specific
per-call thinking hints are not forwarded to OpenRouter. Free-model quotas
for `:free` variants are account-wide and capacity can be intermittent; use small
sequential trials. Zero-priced launch models without that suffix may have
different limits, including upstream provider limits.
Check the current [limits](https://openrouter.ai/docs/api/reference/limits) and
[endpoint support](https://openrouter.ai/docs/guides/features/structured-outputs).

For repeatable provider selection, `OPENROUTER_PROVIDER_PREFERENCES` accepts the
OpenRouter provider JSON object, for example
`{"only":["provider-slug"],"allow_fallbacks":false}`. The adapter always requires
support for supplied parameters. Model availability, provider quantization and
data policies vary; hosted quality and latency do not establish the performance
of a particular Spark quantization. Usage accounting records OpenRouter's actual
reported charge, including zero, and separates reasoning from visible output
without double counting. Missing cost metadata stays unknown unless a matching
price-table entry is configured.

### Jev duplicate-review shadow

`aggregation.jev_shadow.enabled` captures each live, uncached duplicate-review
pair before the normal reviewer runs. An independent cron worker consumes the
private queue every minute. Jev never approves/rejects production work and its
latency or failures do not delay the pipeline. Cached pairs do not buy a shadow
call. Capture is limited to the project database; temporary evaluation databases
are excluded.

The worker uses `OPENROUTER_API_KEY`, the native decisions endpoint, and pinned
TypeSafe hosting for `typesafe/jev-1.13`. It shares neither the pipeline lock nor
the Gemini/free-model worker pool. Defaults are four concurrent calls, 60 RPM,
30-second HTTP timeouts, at most three attempts and a $0.50 UTC-day reservation
budget. Provider limits and the account guardrail also apply. Unknown charges
retain reservations; interrupted requests are not blindly reissued. Rate limits
stop new admissions and persist the provider cooldown.

Requests over 118,000 UTF-8 bytes shorten headlines/summaries in **both** event
clusters by a common fraction, preserving their beginnings and every article.
A provider context rejection retries with a smaller budget. Structural inputs
that cannot fit with minimum prefixes are recorded as shadow errors. The normal
reviewer's input is unchanged. Reports identify truncated comparisons separately.

Read the latest 24-hour comparison without making API calls:

```bash
./.venv/bin/python -m pipeline.jev_shadow --report --hours 24
```

Manually drain up to 120 queued pairs (the cron worker uses the same command):

```bash
./.venv/bin/python -m pipeline.jev_shadow --verbose --limit 120
```

A separate file lock prevents overlapping workers. Inputs, reference decisions,
Jev requests/results, restart-safe accounting and `report.json` live under ignored
`data/evaluations/jev-live-shadow/`. Logs are in `worker.log`. Usage is recorded
under `routing_evaluation`, with unique `jev-shadow-live-` attempt IDs, so shadow
charges remain separate from production spend. Reports compare production merge
approval (including its confidence threshold); Lite fallbacks are explicitly
marked and must not be treated as independent quality labels. Disable the config
flag to stop new capture and future worker invocations; an active worker may finish.

### Optional Bonsai 2 GPU smoke test

The `llm` host has an isolated, manually invoked Bonsai 2 installation at
`/home/pmeenan/llm-tests/bonsai2-27b/`. It is not a pipeline backend and has no
startup service. It uses Prism's CUDA 12.8 runtime
[`prism-b10683-d8f26ee`](https://github.com/PrismML-Eng/llama.cpp/releases/tag/prism-b10683-d8f26ee)
and both the 5.95 GB `PTQ1_0` and 7.21 GB `PQ2_0` weights from
[`prism-ml/Ternary-Bonsai-2-27B-gguf`](https://huggingface.co/prism-ml/Ternary-Bonsai-2-27B-gguf),
pinned to model revision `6ed5e12bf84b7a63069882c91dd9e9218647d17b`.
The downloads were checked against their published SHA-256 digests. The runtime
uses the host's existing libraries in `/usr/local/lib/ollama/cuda_v12`.
No Python dependency or system CUDA toolkit was added. Trivy 0.74.0 scanned the
runtime before execution, but identified no supported package manifests; this
does not establish that the native binaries are vulnerability-free.

Repeat the small synthetic test with Ollama's models unloaded:

```bash
ssh llm 'python3 /home/pmeenan/llm-tests/bonsai2-27b/run-test.py --context 8192'
```

For a 16K-token retrieval test with a 32K context allocation:

```bash
ssh llm 'python3 /home/pmeenan/llm-tests/bonsai2-27b/run-test.py --context 32768 --long-only'
```

Add `--packing PQ2_0` to either command to test the larger packing with the same
settings. The default remains `PTQ1_0`; PQ2 results and logs have separate names
so they do not overwrite the PTQ results.

The runner starts one temporary, authenticated loopback server on port 18080,
records responses, timings and GPU memory in that directory, then stops the
server. Generation uses a 512-token thinking budget. The September 18 PTQ1 smoke test
offloaded all 65 layers and peaked at 6,600 MiB for an 8K context and 8,160 MiB for
32K. Short-input generation was about 61 tokens/second; the long request took
23.79 seconds. All requests completed and all seven structured responses parsed,
but one rumor headline lost attribution and one of two grouping fixtures missed
a related pair. These simplified synthetic prompts are not a production quality
evaluation. Private results are in `data/evaluations/bonsai2-20260918/`; no hosted
inference calls, routing changes, publication or automatic startup were involved.

The matching PQ2 test also offloaded all 65 layers, peaking at 7,744 MiB for 8K
and 9,304 MiB for 32K. Short-input generation averaged 73.43 tokens/second, and
the same long request took 13.78 seconds. All seven structured responses parsed,
but the rumor headline still lost attribution and one grouping answer omitted an
input headline. These single runs do not establish a quality advantage. See
`data/evaluations/bonsai2-20260918/report-pq2.md` for the comparison. Both models
remain installed for manual tests only.

The separate full-stage quality study is under
`data/evaluations/bonsai2-capability-matrix-20260918/`. It reuses the OpenRouter
capability benchmark's 265 frozen fixtures across 16 jobs and its 530 Gemini
references, testing both packings with native reasoning off and full/xhigh.
The larger test uses a 64K context and removes the smoke test's thinking cap.
`plan.md` documents the protocol and resume command; `status.json`, `findings.md`
and `matrix.csv` track progress. Screening, repeats, independent source audits
and bounded drafting workflows are automated; source adjudication and held-out
qualification remain explicit follow-up phases. The temporary runtime has no
startup service, and no production routing changes are implied by its results.

### Pipeline Commands

Initialize or migrate the SQLite state database:
```bash
./.venv/bin/python -m pipeline.cli init-db
```

Run stage 1 data collection:
```bash
./.venv/bin/python -m pipeline.cli collect
```

Run the complete logical pipeline (`maintenance`, `collect`, `digest`,
`aggregate`, `editorial`, then `presentation`). After maintenance, the runner
overlaps collection with bounded pre-existing backlog work before continuing
through the ordinary downstream pass. Presentation builds `dist/` and, with the
checked-in production configuration, publishes it to `/var/www/news-tldr.com/`.
The command holds the shared pipeline lock for the full duration so scheduled
invocations do not interleave with each other or with individual stage commands:
```bash
./.venv/bin/python -m pipeline.cli run --verbose
```

After maintenance, the combined command snapshots the existing article queue
and starts collection in parallel with backlog processing. Existing editorial
work is drained and published first; prior digest and aggregation work is then
processed only through the snapshot boundary, so newly fetched articles cannot
move the finish line. If backlog remains, collection is still checkpointed but
new downstream work is deferred and the command exits nonzero. SQLite writers
use a 30-second busy timeout to tolerate brief collection/editorial contention.

Force stages that support forced recomputation (`digest`, `aggregate`, and `editorial`) while
running the completed pipeline:
```bash
./.venv/bin/python -m pipeline.cli run --verbose --force
```

Build the site during a full run without updating production:

```bash
./.venv/bin/python -m pipeline.cli run --verbose --no-publish
```

Preflight a complete run without network calls, LLM calls, database changes,
artifact writes, or publishing:

```bash
./.venv/bin/python -m pipeline.cli run --dry-run --verbose
```

Run the maintenance/retention stage on its own. It advances old events through
the active/stale/archived lifecycle, expires old unassigned articles outside
the configured staging-retention horizon, restores mistakenly expired articles
that are still inside that horizon, reconciles active/stale event JSON with
SQLite assignments, and compacts old filtered or archived article JSON:
```bash
./.venv/bin/python -m pipeline.cli maintenance --verbose
```

Preview maintenance work without mutating SQLite state or JSON artifacts:
```bash
./.venv/bin/python -m pipeline.cli maintenance --verbose --dry-run
```

Print incremental collection progress to stderr while keeping final stats on stdout:
```bash
./.venv/bin/python -m pipeline.cli collect --verbose
```

Run the article digest stage. This generates factual per-article summaries,
key facts, and article-level impact scores before story aggregation. With no
explicit range, it covers the configured staging retention horizon:
```bash
./.venv/bin/python -m pipeline.cli digest --verbose
```

Regenerate existing current-version digests after prompt or validation changes:
```bash
./.venv/bin/python -m pipeline.cli digest --verbose --force
```

Run stage 2 story aggregation. Aggregation consumes completed article digests,
filters out non-news/promotional/video-carousel items and low category-impact
articles according to `config/pipeline.json`, then groups eligible articles
into events. Its default lookback matches the staging retention horizon:
```bash
./.venv/bin/python -m pipeline.cli aggregate --verbose
```

Force aggregation to re-plan from recently completed digests, clear prior
event assignments/filter decisions in the planned window coverage, and rerun
those windows even if they were already marked completed:
```bash
./.venv/bin/python -m pipeline.cli aggregate --verbose --force
```

Run stage 3 editorial generation. Editorial extracts a passage-backed evidence ledger, drafts a summary, and independently
checks it against the quoted evidence through the ordered full-Flash fallback chain.
A rejected draft gets one repair attempt; unresolved failures retain the previous story
and checkpoint. Successful generation writes
`data/published/stories/<event_id>.json`, and regenerates the active story index:
```bash
./.venv/bin/python -m pipeline.cli editorial --verbose
```

Use `--force` to regenerate unchanged stories, `--limit` for a controlled batch,
or repeat `--event-id <id>` to evaluate specific events:
```bash
./.venv/bin/python -m pipeline.cli editorial --verbose --limit 10
```

After its normal work, editorial also regenerates a bounded batch of
current-window stories that predate evidence verification, highest homepage
rank first. `editorial.backfill_per_run` in `config/pipeline.json` sets the
per-run batch (production 100), `backfill_time_budget_minutes` stops submitting
new work once the budget is spent, and `backfill_error_cooldown_hours` skips
stories that failed recently. `--backfill N` overrides the batch for one
invocation; `--backfill 0` disables it. Forced or event-specific runs never
backfill:
```bash
./.venv/bin/python -m pipeline.cli editorial --verbose --backfill 20
```

Drafts must use sentence-case headlines that do not copy a source headline,
keep each briefing bullet under 230 characters, and, when only one publisher
is reporting, attribute the reporting to that outlet by name in the dek and
first briefing bullet. Violations are rejected and repaired once. Change
summaries for meaningful revisions must read as one sentence of news rather
than a description of the edit.

An ordinary story uses Flash-Lite evidence extraction plus full-Flash drafting
and verification; validation repairs can add calls. Evidence extraction selects
up to 12 claims and numbered source passages. Code resolves the selected IDs
into exact source quotes (at most three passages of 320 characters per claim),
rejecting missing or duplicate IDs. Short referring sentences share a passage with their preceding context when
they fit; long sentences
use overlapping passages to retain context. Lite receives one repair attempt,
then one full-Flash extraction attempt if it fails twice.
Full Flash drafts from the digests plus that ledger rather than the full
article text, and full Flash verifies. Verified summaries then stay frozen:
new grouped articles extend the source list without evidence extraction, drafting,
verification, or an update-gate call. Claim evidence, summary text, timestamps and
reader revision stay unchanged. Additional links indicate grouped coverage, not
new claim-level verification. Explicit `editorial --force` and repairs of detected
incoherent groups can still replace a summary.
Brand-new single-article events wait `editorial.single_source_hold_minutes`
(production 60) before their first story so a second outlet or a merge can
arrive first; held events are not counted as pending by the run gate or the
health check.

The category admission policy is controlled by `editorial.gap_fill_enabled`,
`gap_fill_target` (production fallback 5), and `gap_fill_category_targets` overrides.
Production rolling 24-hour targets are World 16, US 12, Politics 6, Business 5,
Technology 5, Environment 4, Science 3, and Health/Automotive/Entertainment 2 each.
These control single-publisher gap admissions, not caps on multi-publisher news.
It applies to normal, forced, event-specific, and backfill generation. Deferred
single-publisher events remain available to clustering but do not block the run
or count as an editorial backlog. Failed admitted stories keep their reserved
slots; this policy does not change the existing retry behavior.

Apply the policy retrospectively to existing coverage without LLM calls, then
rebuild and publish the site:

```bash
./.venv/bin/python -m pipeline.cli editorial-eligibility --retroactive --dry-run --verbose
./.venv/bin/python -m pipeline.cli editorial-eligibility --retroactive --verbose
./.venv/bin/python -m pipeline.cli present --verbose
```

The one-time retrospective pass replays hourly selection using current publisher
memberships; it cannot reconstruct historical publisher arrival times. Subsequent
runs preserve admissions. Excluded stories leave the public index, archive,
story pages and JSON API on publication; their private artifacts and source
articles remain available for clustering. Ordinary publishing does not repeatedly
reselect old stories. Gap slots are reserved before any paid editorial calls.

Build and publish the static presentation without running upstream stages:

```bash
./.venv/bin/python -m pipeline.cli present --verbose
```

Use `--build-only` to preview `dist/` without publishing, or `--publish-dir`
with an absolute path to override the configured destination:

```bash
./.venv/bin/python -m pipeline.cli present --verbose --build-only
```

Presentation defaults live under `presentation` in `config/pipeline.json`.
`publish_enabled: true` makes every normal top-level `run` publish automatically;
`site_url`, `rolling_window_hours`, and `publish_dir` control canonical URLs,
homepage freshness, and the production root. Deployment copies only generated
static files, removes only ordinary stale files recorded in its managed manifest,
preserves prior and legacy CSS/JavaScript paths for cached pages, preserves
unknown server files, and replaces `index.html` last so readers do not see a new
homepage before its referenced pages and assets are present.

The rolling homepage window, freshness ranking, Top News selection and displayed
story age use the story's original publication (`created_at`). Newly grouped
reports and summary revisions never reset that date. Older stories retain their
detail pages and grouped source links while their events remain active/stale.

The production Nginx virtual host is checked in at
`deploy/nginx/news-tldr.com`. Generated HTML pages receive a 10-minute freshness
lifetime (`Cache-Control: max-age=600` plus the corresponding `Expires` header),
allowing the site's Cloudflare HTML cache rule to serve them from the edge before
revalidating with the origin. CSS and JavaScript filenames include a 16-character
SHA-256 content fingerprint, change only when their contents change, and receive a
one-year immutable cache policy.

The optional anonymous read-history service uses the existing origin's PHP-FPM
runtime plus a dedicated SQLite database outside the document root. Install the
API code, isolated PHP-FPM pool, daily cleanup job, and updated Nginx route with:

```bash
sudo ./scripts/install-sync-origin.sh
```

The installer requires PHP-FPM and `pdo_sqlite`, initializes
`/var/lib/news-tldr-sync/sync.sqlite` as `www-data`, validates PHP-FPM and Nginx,
binds the dedicated socket to the configured Nginx worker identity, and reloads
both services. After it succeeds, set
`presentation.reader_sync_enabled` to `true` in `config/pipeline.json` and run
`present --verbose`; keeping the flag false prevents a sync control from being
published before its API exists. To update only the static Nginx configuration, install
and validate it before reloading Nginx:

```bash
sudo install -o root -g root -m 0644 deploy/nginx/news-tldr.com /etc/nginx/sites-available/news-tldr.com
sudo nginx -t
sudo systemctl reload nginx
```

The homepage opens with a finite briefing of up to 12 developments. Its cohort is
chosen before read-history filtering, so reading a story does not pull another
one into the briefing. Additional topic sections and category remainders follow
it on the same page, on every screen size, so readers scroll as far as they
like without expanding anything. Smaller headlines and two complementary bullets
replace the repeated headline/dek/summary treatment on cards. New editorial
output generates those two bullets deliberately, including material uncertainty;
legacy stories use the first TL;DR bullet and their first uncertainty when present.

The paper palette and serif typography remain, and a dark palette follows the
system color scheme. A masthead toggle overrides it; the choice is stored in
local storage and applied by a tiny fingerprinted script before the stylesheet
loads so pages never flash the wrong theme. The sticky toolbar provides
category navigation, New/All read history, and Mark read.
Coverage selection happens before editorial generation: events with at least two
canonical publishers qualify automatically; quieter categories admit their
highest-ranked single-publisher events to fill a rolling 24-hour target of 12.
New events and published material revisions count toward coverage; routine
processing does not refresh the count. Admissions persist, so hourly passes do
not refill the same slots or hide accepted stories as coverage grows. The source
coverage toggle has been removed, and old source-filter links/preferences no
longer restrict the view. The toolbar counts all unread stories in the selected
category. Each card names its publishers (for example "Associated Press, Al Jazeera +2") and
links directly to the story's reporting, so single-outlet stories are visible at
a glance. A story's change summary appears on a card only for readers who saw
the earlier version. A public
[/methodology/](https://news-tldr.com/methodology/) page explains selection,
evidence checks, source counts, read behavior, and correction reporting.

Source policy entries have a canonical `publisher_id`. Multiple feeds from one
publisher count as one outlet. Known AP/Reuters wire provenance is identified
from explicit byline/origin text where available; unknown provenance is not
assumed independent. Outlet counts measure coverage, not corroboration.

A title at least 60% visible for **one second** still counts as read, intentionally
supporting headline skimming. Read markers persist for three days; cards stay in
place during a scan. Mark read applies to displayed cards. Meaningful new facts or corrections increment a story's revision and
can return in New with a short change summary. Rewording, extra citations and
regeneration alone do not increment it. The optional private-link sync protocol
also synchronizes these revision identities without changing its endpoints.
Revisions can return only while the root story remains in the publication window;
they do not republish an older story into the latest briefing.

Homepage story links open in an article overlay, with a full-height layout on
phones. Close, Escape, or browser Back returns to the same visible cards, filters,
scroll position, and focused link without reapplying read-history filtering.
Browser Forward reopens the article. The address bar uses the normal story URL
for sharing or refreshing; modified clicks and Open full page retain ordinary
navigation. Loading failures leave the overlay closable so readers keep their place.

Each revision has an immutable publication-order value. Revision 1 retains the
legacy story ID and original creation order; later revisions use a deterministic
opaque ID and their first revision-publication time. This keeps existing read
watermarks compatible without letting an old read suppress a newly published
revision. Disconnecting sync preserves local history.

Generated pages remain static, cacheable, noindex, and protected by same-origin
CSP. Fingerprinted CSS/JavaScript retain their one-year cache policy; pages retain
the existing 10-minute policy. Story timestamps refresh in the browser alongside
the site's build timestamp. Social previews and the newspaper favicon remain.

### Editorial Quality Evaluation

The synthetic fixtures in `tests/fixtures/editorial-evaluation.json` cover
unsupported numeric claims, rumor attribution, research limitations, competing
claims, vendor performance claims, and event-boundary regressions. Generate a
private report for human review using the configured full-Flash model chain:

```bash
./.venv/bin/python scripts/evaluate-editorial.py --verbose
```

Reports default to ignored `data/evaluations/editorial.json`. Use `--output PATH`
to override or `--dry-run` to list fixtures without network calls. Automatic
validation is not a human quality score; the report leaves human judgments blank.
See [docs/editorial-evaluation.md](docs/editorial-evaluation.md) for the rubric.

Low-impact filtering uses `aggregation.min_category_impact` (production 0.70) with optional
per-category overrides in `aggregation.min_category_impact_overrides`, resolved
from each feed's default category. Production floors are World 0.60, US 0.50,
Politics/Business/Environment 0.75, Technology/Entertainment 0.70,
Science/Automotive 0.65, and Health 0.80.
The digest stage applies the same threshold when deciding which borderline
articles get a full-Flash filter review.
Together with smaller gap-admission targets, these aim for roughly 50–70 new
stories daily, weighted toward World and US. They are not a daily quota. Changes
apply to future processing; existing grouped articles, admissions and published
stories are not retroactively removed.

Duplicate-event candidates are reviewed in signal order: slug/title matches,
then keyword-overlap and Flash-Lite prescreen candidates, then three-word title
cohesion, with weak two-word cohesion last. The strict merge review handles up to
`aggregation.deduplication_max_pairs_per_run` new pairs per run (production 120).
Prescreen chunks are hash-bucketed by event ID and cached by their exact content,
so an hourly run only re-screens chunks whose events, titles, keywords or
headlines changed. Coherence review and deduplication run only in the final
aggregation pass of a combined run, and homepage curation runs only in its
final editorial pass, reusing the previous curation whenever the current-window
story set is unchanged.

Aggregation now checks incoming attachments to existing events, reserves merges
for the full-Flash deduplication review, and reviews up to
`aggregation.coherence_reviews_per_run` existing clusters per invocation (default
10). Coherence decisions are cached against exact article membership and prompt
version. High-confidence complete partitions can split contaminated clusters,
retaining the original event ID for its original anchor. Published headlines
also participate in duplicate discovery so stale event slugs cannot hide obvious
reader-facing duplicates. Historical repair is incremental; a presentation-only
build does not regenerate old editorial artifacts.

### Anonymous Read-History Sync

The same-origin API exposes only three mutation endpoints:

- `POST /api/sync/v1/groups` creates a group and imports the browser's current reads.
- `POST /api/sync/v1/merge` atomically unions local and server read state.
- `DELETE /api/sync/v1/group` deletes the shared group for every browser.

The 256-bit bearer token is returned only at creation, stored in browser local
storage, transported in the `Authorization` header, and persisted on the origin
only as a SHA-256 hash. Responses are `no-store`; requests require an allowed
same-origin `Origin` and JSON content type. The server stores only story IDs,
millisecond read timestamps, immutable first-publication order values for
compactable story/revision IDs, a read-prefix watermark, and a monotonic group revision.
Matching revisions return a small response without the complete state.

Default containment limits are 2,000 read IDs per group, 2,000 active groups,
100 group creations per UTC day, a 256 KiB request/state size, a 256 MiB SQLite
page ceiling, three PHP-FPM workers, and layered client/peer Nginx request limits.
Reads expire after three days and unused groups after 180 days. Daily cleanup is
installed from `deploy/cron/news-tldr-sync`; successful cleanup is silent and
failures use cron's normal error-mail path. The sync database should be excluded
from backups so expired reader history is not retained elsewhere.

Run cleanup manually with machine-readable stdout and optional progress on stderr:

```bash
sudo -u www-data env SYNC_DB_PATH=/var/lib/news-tldr-sync/sync.sqlite \
  /usr/bin/php /opt/news-tldr-sync/cleanup.php --verbose
```

### Operations and Monitoring

Validate configuration symmetry, SQLite integrity, article/event/story schemas,
LLM prompt provenance, citation references, the active index, and generated
static output:

```bash
./.venv/bin/python -m pipeline.cli validate-data --verbose
```

Check that every pipeline stage completed successfully within the configured
freshness limit, inspect the latest collection failures, validate artifacts,
and verify the public homepage and JSON API over HTTPS:

```bash
./.venv/bin/python -m pipeline.cli health --verbose
```

The latest machine-readable health result is written to
`data/state/health.json`. A failed check exits nonzero. `--no-network` and
`--no-validate` provide narrower diagnostic modes.

Summarize recorded model calls and token usage by stage, model, and prompt:

```bash
./.venv/bin/python -m pipeline.cli llm-usage --hours 24
```

The production machine runs `scripts/run-scheduled.sh` from the user's crontab
with `--scheduled` at minute zero each hour. An America/New_York timezone check
admits only 2am and every two hours from 6am through 10pm Eastern (ten runs/day).
Daylight saving follows the timezone database; the nonexistent spring 2am slot
is skipped. Direct invocation without `--scheduled` still runs immediately.
The health age allowance is six hours for overnight gaps.
The wrapper runs the complete pipeline, publishes
successful output, runs the health check, rotates its log at 10 MiB, and exits
nonzero on pipeline or health failure. Detailed output is stored in
`data/state/scheduled-pipeline.log`; cron's normal mail/error path provides the
alert signal. The reproducible crontab entry is in
`deploy/cron/news-tldr.cron`.

Verify the installed schedule:

```bash
crontab -l | grep news-tldr
```

### Configuration Catalog

- **Feeds**: Add a unique sanitized `source_id` to `config/feeds.json` with
  `source_name`, `feed_url`, optional `site_url`, `enabled`, a valid
  `default_category`, category/content hints, and fetch overrides. Scraper
  sources must use a module inside `pipeline.scrapers`.
- **Source policy**: Add the same `source_id` to `config/source-policy.json`
  with `publisher_id`, `bias_label`, `reliability`, `paywall`, and an explanatory note. Feed
  and policy ID sets must remain exactly symmetric; `validate-data` enforces it.
- **Categories**: Add a sanitized `id`, display `name`, `description`, and
  unique `sort_order` to `config/categories.json`. Add a concise `short_name`
  for the homepage navigation, then update the aggregation
  category-group mapping and prompt guidance if the new category changes event
  grouping behavior.

Remove the local generated SQLite state, staged articles, event files, published files, and fetch logs:
```bash
./.venv/bin/python -m pipeline.cli clean-data --yes
```

Run verification:
```bash
./.venv/bin/pip-audit -r requirements.txt
./.venv/bin/python -m pytest
```

### External briefing packet

[`/api/brief.json`](https://news-tldr.com/api/brief.json) is a public, static
research download refreshed after every scheduled pipeline job, including jobs
that report partial processing failures. It contains a rolling **12-hour** UTC
window for twice-daily consumption in any timezone. It is not tied to Eastern
release times. It refreshes after each Eastern-time scheduled batch; completion delays remain possible.

Only published, active-index stories citing at least **two distinct canonical
publishers** qualify. Multiple category feeds from one publisher count once;
this measures outlet breadth, not independent reporting. Selection includes
reports published or first fetched in `(window_start, window_end]`, and stories
with meaningful revisions in that interval. Older unfiltered articles attached
to those stories are included as context with `in_window: false`. Unassigned
articles and single-publisher stories are excluded. Every article query enforces
`is_filtered = 0`.

The packet contains `stories` (complete public editorial output, ranking fields,
canonical publisher counts/IDs, and `article_ids`) and a deduplicated `articles`
array (full available `content_text`, digest/impact, source metadata, extraction
availability and processing status). Full extractions are intentionally public
at this endpoint; collection configuration, local paths, error text, and private
`_evidence` ledgers are not exported. `sources` carries source-policy metadata.
Check `generated_at`, `window_start`, `window_end`, `active_index_generated_at`,
and `latest_collection` before consuming a packet. An additional report may not
yet be represented in the editorial summary. A 12-hour packet is not a delivery
queue: consumers running more than 12 hours apart can miss developments, and
consumers running more often should deduplicate story IDs/revisions.

No LLM is called to create the packet. It is atomically replaced under the
pipeline lock; failed exports retain the previous file and fail the scheduler.
Presentation does not own this file in its deployment manifest, so hourly site
publishing preserves it. Output uses the existing ignored runtime paths; no new
dependency is required.

```bash
# Preview locally without changing the public packet:
./.venv/bin/python -m pipeline.cli brief --output data/evaluations/brief.json --verbose
# Refresh the public packet immediately:
./.venv/bin/python -m pipeline.cli brief --verbose
```

The checked-in Nginx exact location serves JSON with `expires 5m`
(`Cache-Control: max-age=300`) and returns 404 if missing. Install/reload the
Nginx configuration using the command earlier in this README. In Cloudflare,
create an exact-path Cache Rule for `/api/brief.json`: **Eligible for cache**,
**respect origin Cache-Control** for Edge TTL and Browser TTL. Do not apply this
rule to `/api/sync/`. JSON is not cached by Cloudflare by default. Verify response
headers include `max-age=300`, then check `CF-Cache-Status` on repeated requests.

### Avoiding repeated editorial work

Publisher eligibility is based on unfiltered articles grouped into an event;
selected evidence need not quote two publishers. Single-publisher gap admissions
remain unchanged. Every new draft still receives independent full-Flash verification.

Validation-rejected inputs receive one delayed retry after six hours. After a
second rejection, automatic retries wait for changed source inputs or prompt
versions. These deferred rejections are reported separately from runnable backlog;
`editorial --force --event-id <id>` permits an explicit retry. Transport errors
retain the normal Flex retry policy. No rejection advances a story checkpoint.

Private evidence is cached under `data/state/editorial-evidence-cache/`, keyed
by source content, article metadata, event title and extraction version. Reuse
revalidates exact quotes and does not bypass draft verification. Archived-event
cache files are removed during editorial processing. Ordinary grouping submits
only unassigned articles, with relevant existing-event headlines as context;
forced replay, membership review, coherence review and deduplication remain available.


### Comparing cost and rolling back incremental grouping

`aggregation.incremental_grouping` defaults to `true`. Set it to `false` in
`config/pipeline.json` to restore full-window grouping on the next scheduled run.
This keeps the evidence, rejection-retry and duplicate-cache improvements; it
does not force old stories to regenerate or alter publisher eligibility.

Compare equal, complete windows with the read-only report (timestamps require a timezone):

```bash
./.venv/bin/python scripts/compare-pipeline-costs.py --verbose \
  --baseline-start 2026-09-14T12:20:00Z \
  --candidate-start <first-run-timestamp-after-rollout>
```

Replace the candidate timestamp with the rollout's first scheduled-run timestamp.
The default window is 24 hours. The report excludes evaluation calls, includes
all production stages and shows processing volume alongside cost. An unfinished
window cannot pass or fail the comparison. The September 14–15 pre-incremental
reference cost is $7.34393; it completed only nine aggregation passes, so inspect
throughput too. If complete-window total cost does not beat the reference, the
report recommends disabling incremental grouping; it does not change config.

New duplicate decisions cache the exact review prompt instead of invalidating
on processing timestamps alone. Legacy entries retain their previous timestamp
rules until replaced by a fresh review. Prescreen cache keys use the exact same
payload as requests; stable hash-prefix partitions avoid population-wide reshuffles.
Shared anchor comparisons remain enabled for cross-partition discovery.


### Grouping confidence and coherence reuse

Aggregation v9 requests `grouping_confidence` (0–1) for each article's proposed
group placement, including a singleton or an existing-event attachment. This is
not factual confidence or impact. The score and original proposed article IDs /
existing-event ID are retained in private article JSON `llm_grouping`, with model,
prompt version and timestamp. Later guards may change placement; the saved score
continues to describe the original proposal. It does not yet control filtering,
Flash fallback or bypass of membership/coherence checks. Existing articles are not
regrouped just to obtain scores; the event-level 0.7 remains a legacy default.

Event rebuilding preserves coherence-review metadata. Cache signatures cover the
reviewed article IDs and exact bounded headline/summary inputs in stable order;
metadata-only changes reuse the review. Legacy entries can be promoted when
membership and digest timestamps establish unchanged inputs. Missing provenance
requires review under the existing per-run cap. Coherence stats include cache hits.
The September 16 weak-pair screening pilot failed a held-out merge check, so no
new automatic rejection screen was enabled.


### Jev production duplicate review (September 19, 2026)

`aggregation.jev_review.enabled=true` routes new uncached duplicate pairs to
TypeSafe Jev 1.13 through OpenRouter's native decisions endpoint. Both valid
merge and reject choices are authoritative; the native probability and
confidence are recorded rather than applying Flash's 0.8 confidence threshold
to a different model. Flash fallback retains its existing confidence threshold
and any last-resort Lite response remains unable to approve a merge.

Each pair gets one Jev attempt (20-second HTTP timeouts), with four concurrent
requests and 60 requests/minute. Transport, capacity, context, authentication,
and response-validation failures immediately fall back to the existing Flash
chain. A shared 60-second cooldown avoids repeated requests during an outage;
longer Retry-After values are honored and authentication/payment failures cool
for at least an hour. Missing OpenRouter credentials also fall back to Flash.
Oversized pairs use the trial's symmetric prefix trimming while retaining every
article; the original complete review payload goes to Flash on failure.

Normal duplicate-stage accounting records returned Jev costs and paid rejected
responses separately from fallback usage. Model, confidence, choice probability
and truncation metadata remain inspectable in the saved review rationale.
Existing exact-input decisions remain cached. Explicitly supplied evaluation
clients remain pinned. Other pipeline roles retain their current routing.

The previous independent Jev shadow is disabled to avoid duplicate charges.
Its saved comparison artifacts remain available; its installed worker exits
with disabled status. Set `jev_review.enabled=false` to restore Flash-only
duplicate review for new requests. This routing change was explicitly approved
after the live disagreement audit; it accepts the observed quality tradeoff.

### Local Top News ranking

`llm.local_top_news` in `config/pipeline.json` is disabled by default. When enabled,
it routes fresh Top News rankings to
LocalAI's `gemma4-26b-a4b-iq3s` at `http://127.0.0.1:11434/v1`. It makes one
90-second-bounded request and requires the exact requested number of unique IDs
from the supplied candidates. Unavailable, truncated or invalid local answers fall
back to the existing Flash route; deterministic ranking remains the last fallback.
Set `enabled` to `true` to opt in, or `false` to retain the hosted route. Category sections and all
other model roles retain their existing routing. Existing unchanged curation is
still reused. Local usage is recorded as `localai/...` with zero API charge (not
zero electricity cost). The local server needs the updated llama.cpp backend that
supports Gemma batched prompt evaluation; the old one-token workaround is not used.

The September 27 qualification kept the hosted default: local ranking was slower,
with occasional ID-copy errors and order-sensitive omissions, while recent Top News
API usage was only about $1/month before Gemini credits. Larger LAN-hosted models
can reuse the saved fixtures without repeating hosted reference calls.
The October 9 preference supersedes that cost threshold: equivalent local quality
is sufficient even for small savings. Jev remains the preferred hosted fallback
for duplicate review while larger local models are evaluated.

### Local inference service maintenance

The local Intel Arc Pro B50 has 16 GB VRAM. LocalAI uses Docker with the
`unless-stopped` restart policy. The user service `localai-start.service`, enabled
with user lingering, also runs `~/.local/bin/update-localai --ensure-running` at
boot. It resolves `/dev/dri/by-path/pci-0000:03:00.0-render` and recreates the
container with the existing image if the Arc's render-node number changed.
The weekly `localai-update.timer` checks for new releases; upgrades must pass
readiness and a Gemma inference check before discarding the rollback container.

On October 9, 2026, LocalAI was restored on `v4.10.0-gpu-intel` after the October 4
update timed out and a reentrant rollback handler deleted the restored container.
The updater now exits nonzero after one rollback and preserves the current
container if its backup is missing. Its fixed GPU mapping avoids accidentally
selecting the integrated GPU after reboot. The existing models and custom
llama.cpp backend are preserved. Local Top News remains disabled intentionally;
this outage did not cause the pipeline to fall back from local inference.

Inspect or start the service without requesting an upgrade:

```bash
systemctl --user status localai-start.service localai-update.timer
journalctl --user -u localai-update.service -n 60
~/.local/bin/update-localai --ensure-running
curl --fail http://127.0.0.1:11434/readyz
```

### Isolated Clef duplicate-review evaluation

`data/evaluations/clef-jev-20261009/` contains the standalone Clef trial and
LocalAI repair evidence. The trial uses llama.cpp `v0.6.0` (commit
`d81235049384534c167caea52b85a694f6103d14`), compiled with the existing
`localai/localai:v4.10.0-gpu-intel` oneAPI toolchain. Trivy 0.75.0 scanned the
source before compilation; its findings concern unused Python helper requirements,
which were not installed. The scan does not establish native-code safety.
No Python dependency was added to the pipeline environment.

Clef weights come from `ggml-org/Clef-Flash-GGUF`, pinned to revision
`4a192915ef971886004b5b13294f2b4c7a7fc39d`; downloads are checked against the
publisher's SHA-256 hashes. This is a decision model served at `/v1/systemone`,
not a summary-generation model. The temporary server binds host loopback port
18089 and has no automatic startup. Its replay harness accepts `--verbose`,
reads frozen successful Jev requests, and never calls hosted inference or
changes production articles, events, routing, or publication. See the retained
evaluation report for measured quality, latency and serving limitations.

The matched 71-case Q4/Q8 replay did not establish equivalent duplicate-review
quality: on the 31 historical difficult cases, Q4 made 18 false merges and Q8 made
19, compared with Jev's 11 under the retained assistant adjudications. This selected
sample is not an overall error-rate estimate. Production remains on Jev. The
larger 27B Clef has smaller community quantizations that remain untested here;
weight-file size alone does not establish a fit for the pipeline's long inputs.

### Isolated Claude API capability evaluation

The October 9, 2026 study in ignored `data/evaluations/claude-matrix-20261009/`
uses `CLAUDE_API_KEY` from `.env` with the direct Claude Messages API. It replays
all 265 frozen cases across 16 pipeline roles against `claude-haiku-5-5`
(medium effort) and `claude-sonnet-5-5` (high effort), with higher-effort followups
on ten roles. The runner uses the existing `httpx` dependency, enforces the
original stage validators, and records returned evaluation usage under
`routing_evaluation`. API keys are not saved in evaluation artifacts.

These commands require the retained private September matrix on this machine;
its source articles and outputs are not distributed with a fresh checkout:

```bash
./.venv/bin/python data/evaluations/claude-matrix-20261009/run.py --dry-run
./.venv/bin/python data/evaluations/claude-matrix-20261009/run.py \
  --profiles haiku sonnet --workers 4 --verbose
```

Existing results are reused only when their request hash matches. Progress goes
to stderr; the final summary is JSON on stdout. `report.html`, `analysis.json`,
`source-review.json`, `role-costs.csv`, and `accounting.json` retain the findings,
source-review corrections, forecasts and returned-token costs. Timeouts with no
returned usage are explicitly listed as unknown charges. The study does not
configure a production Claude backend or change the existing free/local, Jev,
or Gemini routes. Merely adding `CLAUDE_API_KEY` does not enable Claude in the
scheduled pipeline.

## Credit-backed production routing — December 5, 2026

`llm.credit_routing.enabled` now selects direct OpenAI/Anthropic routes for
implicit production clients, ahead of the previous free-first/Haiku policy.
Jev remains first for duplicate decisions, and optional local curation is unchanged.
Explicit backend/model selections remain pinned for evaluations.

| Role | Route before existing Gemini fallback |
| --- | --- |
| Digestion, grouping, drafts, framing, curation and other routine work | Luna high → Haiku high → Terra high → Sonnet high |
| Article filtering | Terra medium → Sonnet high |
| Evidence extraction and rejected-draft rewrite | Terra high → Sonnet high |
| Verification, coherence, membership and Jev's duplicate fallback | Sonnet high → Terra high |

Each model/effort profile is attempted at most once per route. API, transport, schema and
supplied domain-validator failures advance the chain. A valid negative review
is authoritative: the existing single draft repair uses Terra, then independent
Sonnet verification. Existing eligibility, factual checks and repair limits remain.

`pipeline/credit_routing.py` uses the existing httpx dependency and keys from
`OPENAI_API_KEY` and `ANTHROPIC_API_KEY` (or `CLAUDE_API_KEY`). Role views share
transport; process-wide provider gates permit six simultaneous requests, with
30-second admission and 120-second HTTP timeouts. Transport/status failures cool
the affected model for 60 seconds; authentication/billing HTTP 401/402/403 cool
the account for one hour. Retry-After can extend either cooldown. Missing keys
skip that provider. Schema/domain failures fall through without disabling a
provider for unrelated inputs. Gemini remains the final existing purpose-specific
chain. Valid rejections do not trigger fallback to another reviewer.

Usage includes cached reads/writes and reasoning tokens without double billing;
returned but rejected responses retain their charges. Prices are recorded in the
adapter's profiles. The $200/month per-provider credits are not a hard application
spending cap: fallback handles provider errors, but automatic paid overage is
controlled by the provider account's billing settings. No new monthly budget
reset or billing-cycle assumptions are introduced.

Set `CREDIT_ROUTING_DISABLED=1` or disable `llm.credit_routing.enabled` to restore
the previous free-first/role-scoped Haiku policy. Running processes retain loaded
clients; new clients use the configuration. No dependency or schema change.
