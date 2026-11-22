# Ruta 1: probarlo con solo Docker (docs/diario/08 §5.3). Kafka, el SR y los seis procesos en Docker Compose, sin mTLS.

.PHONY: demo-up demo-down demo demo-logs demo-status

##@ Ruta 1. Probarlo con solo Docker (Docker Compose)

demo-up: ## Arranca el modo Docker Compose (construye la imagen si ha cambiado el código)
	@# Las carpetas del volumen, antes de que las cree Docker: en Linux serían de root (los procesos corren como root) y
	@# el host no podría escribir los lectores ni borrar el buzón en demo-down
	@mkdir -p .demo/readers .demo/outbox
	docker compose up -d --build --wait --wait-timeout 180
	@bash demos/wait-ready.sh

demo-down: ## Para el modo Docker Compose y borra sus datos (topics, SR y buzón)
	docker compose down -v --remove-orphans
	rm -rf .demo

demo: ## Las cinco demostraciones (demos/), cada una termina en ✅ o ❌
	bash demos/all.sh

demo-%: ## Una demostración: make demo-2
	bash $$(ls demos/0$*-*.sh)

demo-logs: ## Sigue los logs de los seis procesos
	docker compose logs -f --tail 20 watcher assessor coordinator notifier lineage topics

demo-status: ## Estado de los rollouts en el modo Docker Compose
	docker compose exec -T coordinator avro-rollout rollout /config/demo.properties status 2>&1 | grep -v SLF4J
