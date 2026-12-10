# Patroni + PostgreSQL, built offline from local images and vendored wheels.

# The base image already contains Python 3.14 and the packages used by the
# application image (it is the Python image built for the previous lab).  We
# only add Patroni, its small dependencies (vendored under ./vendor) and a
# portable PostgreSQL 16 build from the pgserver wheel.  No Docker Hub or OS
# package downloads are required during the build.

FROM turbo-palm-tree-http-server-1:latest

ARG PATRONI_VERSION=4.1.5
ARG PG_SERVER_VERSION=0.1.4

USER root

ENV LANG=C.UTF-8 \
    PATH=/opt/pgserver/pgserver/pginstall/bin:$PATH \
    LD_LIBRARY_PATH=/opt/pgserver/pgserver/pginstall/lib

COPY vendor/ /vendor/
COPY entrypoint.sh /usr/local/bin/lab4-patroni-entrypoint.sh

# Unpack the PostgreSQL distribution bundled in the pgserver wheel.
RUN python3 -c "import glob, zipfile; zipfile.ZipFile(glob.glob('/vendor/pgserver-*.whl')[0]).extractall('/opt/pgserver')" \
    && chmod +x /opt/pgserver/pgserver/pginstall/bin/*

# Patroni and its dependencies are installed from the vendored wheels only.
RUN python3 -m pip install --no-cache-dir --no-index --no-build-isolation \
        --find-links=/vendor \
        "patroni[etcd3]==${PATRONI_VERSION}" \
        "psycopg[binary]==3.3.9" \
        "psycopg-binary==3.3.9" \
        "PyYAML==6.0.4" \
        "psutil==7.2.2" \
        "prettytable==3.19.0" \
        "ydiff==1.4.2" \
        "py-consul==1.8.0" \
        "python-etcd==0.4.5"

# Patroni must run as a non-root user; PostgreSQL refuses to start as root.
RUN useradd --create-home --shell /bin/bash postgres \
    && sed -i 's/\r$//' /usr/local/bin/lab4-patroni-entrypoint.sh \
    && mkdir -p /home/postgres/data \
    && chown -R postgres:postgres /home/postgres /opt/pgserver \
    && chmod 700 /home/postgres/data \
    && chmod +x /usr/local/bin/lab4-patroni-entrypoint.sh

USER postgres

EXPOSE 5432 8008

ENTRYPOINT ["/usr/local/bin/lab4-patroni-entrypoint.sh"]
