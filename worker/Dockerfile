FROM python:3.12-slim
WORKDIR /app
COPY worker/pyproject.toml ./worker/
COPY worker/src ./worker/src
RUN pip install --no-cache-dir "./worker[claude]" && useradd --create-home pawl && mkdir .run && chown pawl .run
USER pawl
# Pinned, checksum-verified, and compiled ahead of time.
RUN python -m pawl.sandbox.install
COPY examples ./examples
CMD ["pawl", "worker", "examples.refund_agent", "examples.analyst_graph"]
