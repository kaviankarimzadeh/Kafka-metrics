.PHONY: help download-jmx-exporter up down clean

JMX_EXPORTER_VERSION ?= 1.5.0
JMX_JAR := jmx-exporter/jmx_prometheus_javaagent-$(JMX_EXPORTER_VERSION).jar
JMX_URL := https://github.com/prometheus/jmx_exporter/releases/download/$(JMX_EXPORTER_VERSION)/jmx_prometheus_javaagent-$(JMX_EXPORTER_VERSION).jar

help:
	@echo "Available targets:"
	@echo "  download-jmx-exporter  Download the JMX exporter JAR (required before first run)"
	@echo "  up                     Start the full stack"
	@echo "  down                   Stop all containers"
	@echo "  clean                  Stop and remove all containers, volumes, and the JAR"

download-jmx-exporter:
	@if [ -f "$(JMX_JAR)" ]; then \
		echo "JAR already present: $(JMX_JAR)"; \
	else \
		echo "Downloading JMX exporter $(JMX_EXPORTER_VERSION)..."; \
		curl -sSfL -o "$(JMX_JAR)" "$(JMX_URL)"; \
		echo "Downloaded: $(JMX_JAR)"; \
	fi

up: download-jmx-exporter
	docker compose up -d

down:
	docker compose down

clean:
	docker compose down -v
	rm -f $(JMX_JAR)
