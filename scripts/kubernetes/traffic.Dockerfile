# The client that writes while nodes stop and move. Only for the trials in this directory.
FROM hisardb:test
COPY hisardb-client-*.jar /opt/traffic/
COPY test-classes /opt/traffic/classes
ENTRYPOINT ["java", "-Xmx256m", "-cp", "/opt/traffic/classes:/opt/traffic/*:/opt/hisardb/app/*:/opt/hisardb/lib/*", "io.github.hisardb.program.Traffic"]
