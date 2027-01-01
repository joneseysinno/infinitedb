# infinite-db-server as a container. GitHub builds the programs first and puts
# them beside this file (.github/workflows/server-image.yml), so this only
# wraps them. The Ubuntu here must not be older than the one they were built on.
FROM ubuntu:24.04

LABEL org.opencontainers.image.source=https://github.com/joneseysinno/infinitedb
LABEL org.opencontainers.image.licenses=MIT

RUN useradd --uid 10001 --create-home infinite-db
COPY --chmod=755 infinite-db-server /usr/local/bin/
# What the machine around it needs, so that it always fits the program.
COPY setup.sh infinite-db.sh compose.yml Caddyfile /deploy/

USER infinite-db
EXPOSE 8420
ENTRYPOINT ["infinite-db-server"]
CMD ["serve", "/store/data", "--listen", "0.0.0.0:8420", "--backups", "/store/backups"]
