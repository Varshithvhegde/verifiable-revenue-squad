.PHONY: install test clean
install:
	python -m pip install -e ".[dev]"
test:
	pytest
clean:
	rm -rf .pytest_cache .ruff_cache build dist *.egg-info
