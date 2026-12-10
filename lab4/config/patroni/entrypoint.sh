#!/bin/sh
# ---------------------------------------------------------------------------
# Small wrapper used as the container entrypoint.
#
# A Docker named volume mounted at /home/postgres/data is created with the
# permissions of the image directory (0755).  PostgreSQL refuses to start from
# a data directory that is group/world readable, and replicas clone into the
# already existing mount point, so Patroni does not fix it for us.  The
# directory is owned by the "postgres" user, therefore the process can tighten
# the permissions before Patroni starts.
# ---------------------------------------------------------------------------
set -e

mkdir -p /home/postgres/data
chmod 700 /home/postgres/data

exec patroni /etc/patroni/patroni.yml
