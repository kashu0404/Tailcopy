FROM apache/kafka:4.4.0
USER root
ADD --checksum=sha256:2c06bbc7e25dda9c7abcd260fff326896a8b6f54b7e7a77beb1867cd27649346 \
    https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/3.8.0.Final/debezium-connector-postgres-3.8.0.Final-plugin.tar.gz /tmp/debezium.tar.gz
RUN mkdir -p /opt/plugins /var/lib/connect \
 && tar -xzf /tmp/debezium.tar.gz -C /opt/plugins \
 && rm /tmp/debezium.tar.gz \
 && chown -R appuser:appuser /var/lib/connect
# Connect runs as appuser, so appuser must own these files to be able to read them.
COPY --chown=appuser:appuser worker.properties postgres-source.properties /opt/connect/
USER appuser
ENTRYPOINT ["/opt/kafka/bin/connect-standalone.sh"]
CMD ["/opt/connect/worker.properties", "/opt/connect/postgres-source.properties"]
