# syntax=docker/dockerfile:1
FROM python:3.12.12-slim AS runtime
WORKDIR /app
COPY --link patina_eval/suites/mcp.py patina_eval/suites/mcp.py
COPY --link data/research/ data/research/
COPY --link data/recovery/feed.json data/recovery/feed.json
COPY --link data/discovery/ data/discovery/
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["python", "-B", "patina_eval/suites/mcp.py"]
