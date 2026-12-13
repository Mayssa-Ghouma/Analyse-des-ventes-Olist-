FROM apache/superset:latest
USER root
RUN uv pip install --python /app/.venv/bin/python duckdb-engine
USER superset
RUN /app/.venv/bin/python -c "import duckdb; duckdb.install_extension('httpfs'); duckdb.install_extension('delta')"