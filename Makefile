# Runs on the runtime host (annarbor) from the project root. Tools are user-local (~/citibike/env.sh).
SHELL := /bin/bash
MODE ?= jc_smoke
SCOPE ?= jersey_city_only
ENVSH := source "$$HOME/citibike/env.sh"
export CITIBIKE_HOST_GID := $(shell id -g "$$(id -un)")
DCI := $(ENVSH) && docker compose -f infra/compose.infra.yaml --env-file infra/.env
LOG := scripts/run_logged.sh

.PHONY: init-env doctor build infra-up infra-stop health hdfs-init ps pilot ingest clean gbfs-snapshot gold features validate test-eval migrate kafka-topic build-app apps-up apps-stop apps-ps apps-logs export-serving forecast window-audit retry-replay recovery-drill web-check lineage-check persistence-check web-screenshot nmf-primitives web-autorefresh weather-ingest features-f2 validate-f2 test-eval-f2 export-serving-f2 apps-up-f2 apps-stop-f2 features-f3 walkforward-f3 final-f3 export-serving-f3 apps-up-f3 apps-stop-f3

init-env:          ## create infra/.env with random passwords (never printed)
	@mkdir -p data/raw artifacts/jc_smoke artifacts/jc_full manifests/jc_smoke manifests/jc_full evidence/runs tests
	@chmod g+rws data data/raw artifacts artifacts/jc_smoke artifacts/jc_full manifests manifests/jc_smoke manifests/jc_full models evidence evidence/runs
	@test -f infra/.env && echo "infra/.env exists; not overwriting" || { \
	  umask 077; { echo "PROJECT_DIR=$$(pwd)"; \
	  echo "PG_ADMIN_PASSWORD=$$(openssl rand -hex 24)"; \
	  echo "PG_WEB_PASSWORD=$$(openssl rand -hex 24)"; } > infra/.env; echo "created infra/.env"; }

doctor:            ## host + VM + docker checks (read-only)
	@$(LOG) doctor bash scripts/doctor.sh

build:             ## build pinned images
	@$(LOG) build_images bash -c '$(DCI) --profile tools build'

infra-up:          ## start shared infra (idempotent; never formats existing volumes)
	@$(LOG) infra_up bash -c '$(DCI) up -d --wait namenode datanode kafka postgres spark-master spark-worker'

infra-stop:        ## stop containers, KEEP volumes
	@$(DCI) stop

vm-down:           ## stop the Colima VM (disk/volumes kept; logs the live-data gap to evidence/vm_downtime.tsv)
	@bash scripts/vm_down.sh

vm-up:             ## start the VM + infra + jc_full apps + f3 dashboard, then health (VM_MEMORY=8 optional)
	@bash scripts/vm_up.sh

health:            ## real requests to every service
	@$(LOG) health_$(MODE) bash scripts/health.sh $(MODE)

hdfs-init:         ## create /citibike/<scope>/<mode> layout (idempotent)
	@$(LOG) hdfs_init_$(MODE) bash scripts/hdfs_init.sh $(SCOPE) $(MODE)

ps:
	@$(DCI) ps

PYIMG := python:3.12.16-slim-bookworm
pilot:             ## Phase 2 bounded real-data source pilot (stdlib only, isolated python -I)
	@$(LOG) source_pilot bash -c '$(ENVSH) && docker run --rm -v "$$(pwd)":/opt/project -w /opt/project -e CITIBIKE_RUN_ID --user "$$(id -u):$$(id -g)" $(PYIMG) python -I scripts/pilot/source_pilot.py'

# Python step inside the spark image on the compose network (WebHDFS, Kafka, PG reachable).
PYRUN := $(DCI) --profile tools run --rm -T --entrypoint python3 spark-client -m
ingest:            ## Phase 3: immutable JC archives -> HDFS Bronze (MONTHS=2025-01 optional)
	@$(LOG) ingest_$(MODE) bash -c '$(PYRUN) citibike.ingest.trips_ingest --mode $(MODE) $(if $(MONTHS),--months $(MONTHS),)'

SPARK := $(DCI) --profile tools run --rm -T spark-client
clean:             ## Phase 4: Bronze CSV -> Silver Parquet + quarantine + quality report
	@$(LOG) clean_$(MODE) bash -c '$(SPARK) /opt/project/src/citibike/batch/clean_trips.py --mode $(MODE)'
gbfs-snapshot:     ## versioned GBFS metadata snapshot -> HDFS Bronze + allowlist manifest
	@$(LOG) gbfs_snapshot_$(MODE) bash -c '$(PYRUN) citibike.ingest.gbfs_snapshot --mode $(MODE)'
gold:              ## Phase 5: crosswalk + JC scope + station_hour/od_hour/top_od
	@$(LOG) gold_$(MODE) bash -c '$(SPARK) /opt/project/src/citibike/batch/build_gold.py --mode $(MODE)'
features:          ## Phase 6+7: splits, frozen reference profiles/baseline, NMF, feature table
	@$(LOG) features_$(MODE) bash -c '$(SPARK) /opt/project/src/citibike/features/build_features.py --mode $(MODE)'
validate:          ## Phase 8: fit on train, score validation, freeze experiment manifest
	@$(LOG) validate_$(MODE) bash -c '$(SPARK) /opt/project/src/citibike/models/train_eval.py --mode $(MODE) --stage validate'
test-eval:         ## Phase 9: refit frozen configs, evaluate test ONCE, save models/predictions
	@$(LOG) test_$(MODE) bash -c '$(SPARK) /opt/project/src/citibike/models/train_eval.py --mode $(MODE) --stage test'

# ---- f2 experiment: f1 features + weather (Open-Meteo) + US federal holidays; f1 artifacts and the live model untouched
# f2 Spark jobs run in local[2] inside spark-client so the live stack keeps its cluster cores/memory (stream 1 core, hourly forecaster 1 core).
F2SPARK := $(ENVSH) && docker compose -f infra/compose.infra.yaml -f infra/compose.f2-local.yaml --env-file infra/.env --profile tools run --rm -T --entrypoint /opt/spark/bin/spark-submit spark-client --master "local[2]" --driver-memory 2500m
weather-ingest:    ## f2: hourly weather (Open-Meteo historical forecast) -> HDFS Bronze + manifest
	@$(LOG) weather_$(MODE) bash -c '$(PYRUN) citibike.ingest.weather --mode $(MODE)'
weather-append:    ## ADR-016: append only the holdout month 2026-10 weather chunk to the HDFS weather manifest (old chunks untouched)
	@$(LOG) weather_append_$(MODE) bash -c '$(PYRUN) citibike.ingest.weather_append --mode $(MODE)'
features-f2:       ## f2: gold/features + weather + holidays -> gold/features_f2 + contract
	@$(LOG) features_f2_$(MODE) bash -c '$(F2SPARK) /opt/project/src/citibike/features/build_features_f2.py --mode $(MODE)'
validate-f2:       ## f2: validation selection incl. f1-feature control, separate manifest
	@$(LOG) validate_f2_$(MODE) bash -c '$(F2SPARK) /opt/project/src/citibike/models/train_eval.py --mode $(MODE) --stage validate --feature-version f2'
test-eval-f2:      ## f2: post-hoc test (test months already opened for f1); does NOT change the live model
	@$(LOG) test_f2_$(MODE) bash -c '$(F2SPARK) /opt/project/src/citibike/models/train_eval.py --mode $(MODE) --stage test --feature-version f2'
export-serving-f2: ## f2: f2 metrics/test predictions + model_variant row -> PostgreSQL (run `make migrate` first)
	@$(LOG) export_f2_$(MODE) bash -c '$(F2SPARK) /opt/project/src/citibike/serving/export_serving.py --mode $(MODE) --variant f2'
apps-up-f2:        ## f2: start the side-by-side f2 forecaster + dashboard (web port 18503)
	@$(LOG) apps_up_f2_$(MODE) bash -c '$(DCA) --profile f2 up -d forecaster-f2 web-f2 && $(DCA) --profile f2 ps'
apps-stop-f2:
	@$(LOG) apps_stop_f2_$(MODE) bash -c '$(DCA) --profile f2 stop forecaster-f2 web-f2'
features-f3:       ## f3: features_f2 + causal lag profiles (m-4..m-2), station age, active stations, season sin/cos
	@$(LOG) features_f3_$(MODE) bash -c '$(F2SPARK) /opt/project/src/citibike/features/build_features_f3.py --mode $(MODE)'
WF_FOLDS := 2025-10 2025-11 2025-12 2026-01 2026-02 2026-03 2026-04 2026-05 2026-06 2026-07 2026-08 2026-09
walkforward-f3:    ## f3: monthly walk-forward, one fresh Spark process per fold (resumable), then summarize + selection
	@for m in $(WF_FOLDS); do $(LOG) walkforward_f3_$(MODE)_$$m bash -c '$(F2SPARK) /opt/project/src/citibike/models/walkforward.py --mode $(MODE) --stage evaluate --folds '"$$m" || exit 1; done
	@$(LOG) walkforward_summary_f3_$(MODE) bash -c '$(F2SPARK) /opt/project/src/citibike/models/walkforward.py --mode $(MODE) --stage summarize'
final-f3:          ## f3: refit the walk-forward-selected recipe on all months -> models/ACTIVE_f3.json (live f1 untouched)
	@$(LOG) final_f3_$(MODE) bash -c '$(F2SPARK) /opt/project/src/citibike/models/walkforward.py --mode $(MODE) --stage final'
export-serving-f3: ## f3: walk-forward metrics + aggregated walk-forward predictions + model_variant row -> PostgreSQL
	@$(LOG) export_f3_$(MODE) bash -c '$(F2SPARK) /opt/project/src/citibike/serving/export_serving.py --mode $(MODE) --variant f3'
apps-up-f3:        ## f3: start the side-by-side f3 forecaster (HH:08) + dashboard (web port 18504)
	@$(LOG) apps_up_f3_$(MODE) bash -c '$(DCA) --profile f3 up -d forecaster-f3 web-f3 && $(DCA) --profile f3 ps'
apps-stop-f3:
	@$(LOG) apps_stop_f3_$(MODE) bash -c '$(DCA) --profile f3 stop forecaster-f3 web-f3'

# ---- per-mode application stack (collector, streaming, web)
WEB_PORT_jc_smoke := 18501
WEB_PORT_jc_full := 18502
TOPIC := citibike.$(SCOPE).$(MODE).station_status.v1
DCA := $(ENVSH) && set -a && source infra/.env && set +a && CITIBIKE_MODE=$(MODE) WEB_PORT=$(WEB_PORT_$(MODE)) docker compose -p citibike-$(subst _,-,$(MODE)) -f infra/compose.apps.yaml --env-file infra/.env
migrate:           ## PostgreSQL serving schema citibike_<mode> + read-only web role
	@$(LOG) migrate_$(MODE) bash -c '$(PYRUN) citibike.serving.migrate --mode $(MODE)'
kafka-topic:       ## create the mode topic (idempotent), retention 72 h
	@$(LOG) kafka_topic_$(MODE) bash -c '$(DCI) exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic $(TOPIC) --partitions 1 --replication-factor 1 --config retention.ms=259200000 && $(DCI) exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic $(TOPIC)'
build-app:
	@$(LOG) build_app bash -c '$(DCA) build collector'
apps-up:           ## start collector + streaming + web for MODE
	@$(LOG) apps_up_$(MODE) bash -c '$(DCA) up -d $(or $(SERVICES),collector streaming forecaster web) && $(DCA) ps'
apps-stop:         ## stop app services for MODE (keeps volumes/checkpoints)
	@$(LOG) apps_stop_$(MODE) bash -c '$(DCA) stop $(SERVICES)'
apps-ps:
	@$(DCA) ps
apps-logs:
	@$(DCA) logs --tail $(or $(N),40) $(SERVICES)
export-serving:    ## Phase 11: Gold/model aggregates -> PostgreSQL (atomic)
	@$(LOG) export_$(MODE) bash -c '$(SPARK) /opt/project/src/citibike/serving/export_serving.py --mode $(MODE)'
forecast:          ## Phase 11: one next-full-hour forecast now (the forecaster service does this hourly)
	@$(LOG) forecast_$(MODE) bash -c '$(SPARK) /opt/project/src/citibike/serving/forecast_job.py --mode $(MODE)'
window-audit:      ## J07: finalized windows vs independent distinct-event recount; latest-state check
	@$(LOG) window_audit_$(MODE) bash -c '$(DCI) --profile tools run --rm -T --entrypoint /opt/spark/bin/spark-submit spark-client --master "local[2]" /opt/project/scripts/checks/window_audit.py $(MODE) 2>&1 | grep -E "^AUDIT|Error|Traceback"'
retry-replay:      ## J07/J10: re-publish an already-sent poll with the same ids (simulated crash)
	@$(LOG) retry_replay_$(MODE) bash scripts/checks/retry_replay.sh $(MODE)
recovery-drill:    ## J09/J10: streaming restart, collector stop/resume (stale UI), PG outage
	@$(LOG) recovery_drill_$(MODE) bash scripts/checks/recovery_drill.sh $(MODE)
WEB_SERVICE ?= web
WEB_REFRESH_DURATION ?= 135
WEB_SCREENSHOT_DIR ?= evidence/screenshots
WEB_SCREENSHOT_PREFIX ?= $(MODE)
BROWSER_IMAGE := citibike/verification-browser:bookworm
BROWSER := docker run --rm --network citibike-net --user "$$(id -u):$$(id -g)" -v "$$(pwd)/scripts/checks:/w:ro" -v "$$(realpath "$(WEB_SCREENSHOT_DIR)"):/out" --entrypoint python $(BROWSER_IMAGE)

.PHONY: build-browser-check
build-browser-check: build-app
	@$(LOG) build_browser_check bash -c '$(ENVSH) && docker build --tag "$(BROWSER_IMAGE)" infra/browser'

web-check:         ## headless AppTest of the dashboard
	@$(LOG) web_check_$(MODE) bash -o pipefail -c '$(ENVSH) && docker exec -i citibike-$(subst _,-,$(MODE))-$(WEB_SERVICE)-1 python - < scripts/checks/web_apptest.py 2>/dev/null | grep ^APPTEST'
lineage-check:     ## J11: PG serving vs Gold, forecast keys/scope
	@$(LOG) lineage_$(MODE) bash -c '$(DCI) --profile tools run --rm -T --entrypoint /opt/spark/bin/spark-submit spark-client --master "local[2]" /opt/project/scripts/checks/lineage_check.py $(MODE) 2>&1 | grep -E "^LINEAGE|Error|Traceback"'
persistence-check: ## J11: restart infra containers (volumes kept) and verify state + resume. Do NOT run during batch jobs.
	@$(LOG) persistence_$(MODE) bash scripts/checks/persistence_check.sh $(MODE)
web-screenshot:    ## J09 visual: headless Chromium screenshots with the verification image
	@mkdir -p "$(WEB_SCREENSHOT_DIR)" && $(LOG) web_screenshot_$(MODE) bash -c '$(ENVSH) && $(BROWSER) /w/web_screenshot.py "http://citibike-$(subst _,-,$(MODE))-$(WEB_SERVICE)-1:8501" "/out/$(WEB_SCREENSHOT_PREFIX)"'
nmf-primitives:    ## exploratory: NMF components as mobility primitives (interpretability, parsimony, stability, transfer)
	@$(LOG) nmf_primitives_$(MODE) bash -c '$(DCI) --profile tools run --rm -T --entrypoint /opt/spark/bin/spark-submit spark-client --master "local[3]" --driver-memory 1500m /opt/project/scripts/analysis/nmf_primitives.py $(MODE) 2>&1 | grep -E "^PRIMITIVES|Error|Traceback|line [0-9]"'
web-autorefresh:   ## J09: real-browser check that the live section refreshes without reload
	@mkdir -p "$(WEB_SCREENSHOT_DIR)" && $(LOG) web_autorefresh_$(MODE) bash -c '$(ENVSH) && $(BROWSER) /w/web_autorefresh.py "http://citibike-$(subst _,-,$(MODE))-$(WEB_SERVICE)-1:8501" "/out/$(WEB_SCREENSHOT_PREFIX)" --duration $(WEB_REFRESH_DURATION)'
