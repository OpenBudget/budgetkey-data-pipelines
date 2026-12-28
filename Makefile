.PHONY: install test clean

install:
	pip install --upgrade -e .[develop]

test:
	python -m pytest -sv

clean:
	find . -type f -name "*.py[co]" -delete
	find . -type d -name "__pycache__" -delete
