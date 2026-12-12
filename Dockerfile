FROM prom/node-exporter:v1.9.1 AS node-exporter

FROM python:3.12-slim-bookworm

# Fluent Bit 3.2 depuis le depot officiel
RUN apt-get update && apt-get install -y --no-install-recommends curl gnupg ca-certificates \
 && curl -fsSL https://packages.fluentbit.io/fluentbit.key | gpg --dearmor -o /usr/share/keyrings/fluentbit.gpg \
 && echo "deb [signed-by=/usr/share/keyrings/fluentbit.gpg] https://packages.fluentbit.io/debian/bookworm bookworm main" > /etc/apt/sources.list.d/fluent-bit.list \
 && apt-get update && apt-get install -y --no-install-recommends fluent-bit=3.2.10 \
 && rm -rf /var/lib/apt/lists/*

COPY --from=node-exporter /bin/node_exporter /usr/local/bin/node_exporter

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY collector/ ./collector/

COPY fluent-bit/fluent-bit.conf fluent-bit/filter_events.lua /fluent-bit/etc/
# Tout est dans le meme conteneur : le port forward reste local
RUN sed -i -E 's/(Listen[[:space:]]+)0\.0\.0\.0/\1127.0.0.1/' /fluent-bit/etc/fluent-bit.conf

COPY entrypoint.sh /entrypoint.sh
RUN sed -i 's/\r$//' /entrypoint.sh && chmod +x /entrypoint.sh && mkdir -p /data /fluent-bit/data

ENV FLUENT_HOST=127.0.0.1 \
    FLUENT_PORT=24224 \
    NODE_EXPORTER_URL=http://127.0.0.1:9100/metrics

ENTRYPOINT ["/entrypoint.sh"]