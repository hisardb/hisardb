# The image of a node (M3-01). Build the files first, in the root of the repository:
#   mvn package -DskipTests -pl image -am && docker build -t hisardb image
# glibc is needed: Ratis brings its TLS library only for that.
FROM eclipse-temurin:25-jre-noble@sha256:e1f573688f5faf6da5726c0edc3a52bfd8b160f512532ba3aa5a37a79d5c9ffb

# OpenShift gives a user of its own, always in group 0.
RUN mkdir -p /opt/hisardb /var/lib/hisardb /etc/hisardb \
    && chgrp 0 /var/lib/hisardb && chmod 0770 /var/lib/hisardb \
    && ln -s /opt/hisardb/bin/hisardb /usr/local/bin/hisardb
COPY --chmod=0755 hisardb /opt/hisardb/bin/hisardb
COPY --chmod=0644 logging.properties /opt/hisardb/
COPY --chmod=0755 target/lib /opt/hisardb/lib
COPY --chmod=0755 target/app target/hisardb-image-*.jar /opt/hisardb/app/

USER 10001:0
EXPOSE 7400 7500 7600
ENTRYPOINT ["/opt/hisardb/bin/hisardb"]
