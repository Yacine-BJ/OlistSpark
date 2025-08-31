SPARK_CONTAINER = spark-de-container

.PHONY: pypi-landing pypi-staging clean

pypi-landing:
	@echo "--- Soumission du script PySpark de landing à Spark ---"
	docker exec $(SPARK_CONTAINER) spark-submit \
		--packages mysql:mysql-connector-java:8.0.30 \
		/home/jovyan/work/src/landing.py
	@echo "--- Script de landing terminé ---"

pypi-staging:
	@echo "--- Soumission du script PySpark de staging à Spark ---"
	docker exec $(SPARK_CONTAINER) spark-submit \
		--packages mysql:mysql-connector-java:8.0.30 \
		/home/jovyan/work/src/staging.py
	@echo "--- Script de staging terminé ---"