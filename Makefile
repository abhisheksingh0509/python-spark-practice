PY := .venv/bin/python

.PHONY: help setup data day solution clean ui

help:
	@echo "make setup            install deps into .venv"
	@echo "make data             regenerate data/ (add SCALE=5 for bigger)"
	@echo "make day N=07         run exercises/day07_*.py"
	@echo "make solution N=07    run solutions/day07_*.py"
	@echo "make clean            wipe data/ and spark-warehouse"

setup:
	uv venv --python 3.13 .venv
	uv pip install --python $(PY) -r requirements.txt

SCALE ?= 1
data:
	$(PY) -m src.datagen --scale $(SCALE)

N ?= 01
day:
	$(PY) $(wildcard exercises/day$(N)_*.py)

solution:
	$(PY) $(wildcard solutions/day$(N)_*.py)

clean:
	rm -rf data spark-warehouse metastore_db derby.log
