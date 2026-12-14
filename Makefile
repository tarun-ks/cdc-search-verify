# One-command entry points. Everything runs locally; no cloud services.
PY=.venv/bin/python
.PHONY: setup health test model smoke pilot confirm analyze debezium-up pitfalls clean

setup:        ; ./scripts/setup.sh
health:       ; ./scripts/health.sh
test:         ; $(PY) -m pytest tests -q
model:        ; mkdir -p models/out && for p in naive ledger_restricted pause_snapshot fence_align bracket_1 bracket_1_nogen bracket_norefresh bracket_snap2_early bracket_2 bracket_lock bracket_lock_k0; do python3 models/cdcmodel.py $$p > models/out/$$p.txt; done; $(PY) models/make_table.py && $(PY) models/extract_counterexamples.py
smoke:        ; $(PY) experiments/run.py experiments/configs/smoke_bracket.json && $(PY) experiments/run.py experiments/configs/smoke_fence.json
pilot:        ; $(PY) experiments/make_configs.py pilot && $(PY) experiments/run_matrix.py pilot && $(PY) experiments/analyze.py pilot
confirm:      ; $(PY) experiments/make_configs.py confirm && $(PY) experiments/run_matrix.py confirm && $(PY) experiments/analyze.py confirm
analyze:      ; $(PY) experiments/analyze.py confirm && $(PY) experiments/make_figures.py confirm
debezium-up:  ; docker compose -f experiments/docker-compose.yml -f experiments/dbz/docker-compose.dbz.yml --profile dbz up -d kafka connect
pitfalls:     ; $(PY) experiments/run_pitfalls.py smoke
clean:        ; ./scripts/cleanup.sh
