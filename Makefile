# Makefile

.PHONY: pypi-landing

# This command will run your PySpark script
pypi-landing:
	@echo "--- Running PySpark landing Script ---"
	python src/landing.py
	@echo "--- Script finished ---"

.PHONY: pypi-staging
pypi-staging:
	@echo "--- Running PySpark staging Script ---"
	python src/staging.py
	@echo "--- Script finished ---"