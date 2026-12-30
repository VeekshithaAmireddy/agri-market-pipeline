.PHONY: install sample run quality test clean

install:
	pip install -r requirements.txt

sample:
	python scripts/make_history.py --days 88

run:
	PYTHONPATH=src python -m agri_pipeline.cli run --config config/local.yaml

quality:
	PYTHONPATH=src python -m agri_pipeline.cli quality --config config/local.yaml

test:
	PYTHONPATH=src python -m pytest -q

clean:
	rm -rf data/warehouse exports .pytest_cache
