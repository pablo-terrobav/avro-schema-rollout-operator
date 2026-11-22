# avro-schema-rollout-operator: todos los comandos. `make` (o `make help`) los lista agrupados por ruta.
# Cada ruta tiene su fichero en make/ (docs/diario/08 §5.3); los experimentos, en experiments/experiments.mk; el CI, en make/ci.mk.
#
# SEGURIDAD (D-14, D-16): kubectl y helm usan SIEMPRE un kubeconfig aislado (.lab/kubeconfig) que solo contiene el
# contexto del laboratorio, y además fijan ese contexto de forma explícita. El kubeconfig global de la máquina (que
# puede apuntar a clusters reales) no se usa nunca.

.DEFAULT_GOAL := help

# ---- Docker -------------------------------------------------------------------------------------------------------
# Qué Docker se usa, por orden: DOCKER_SOCKET=… si se pasa; el perfil `testcontainers` de Colima si existe (un Mac); y
# si no, el del entorno (DOCKER_HOST, o el del sistema: Linux, un CI, Docker Desktop). El perfil de Colima gana al
# DOCKER_HOST del entorno a propósito: este puede apuntar al perfil `default`, que no se toca (D-02).
COLIMA_PROFILE := testcontainers
COLIMA_SOCKET  := unix://$(HOME)/.colima/$(COLIMA_PROFILE)/docker.sock
DOCKER_SOCKET  ?= $(if $(wildcard $(HOME)/.colima/$(COLIMA_PROFILE)),$(COLIMA_SOCKET),$(DOCKER_HOST))
ifneq ($(DOCKER_SOCKET),)
export DOCKER_HOST := $(DOCKER_SOCKET)
endif
# Con Colima, Testcontainers monta el socket de DENTRO de la VM en sus contenedores (Ryuk), no la ruta del host
ifeq ($(DOCKER_SOCKET),$(COLIMA_SOCKET))
export TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE := /var/run/docker.sock
endif

docker-info: ## Qué Docker usaría make (DOCKER_SOCKET=… para cambiarlo)
	@echo "DOCKER_HOST=$${DOCKER_HOST:-(el del sistema)}"; v=$$(docker info --format '{{.ServerVersion}} ({{.OperatingSystem}})' 2>/dev/null) && echo "  responde: $$v" || echo "  no responde (¿make colima-up?)"

help: ## Muestra esta ayuda, por rutas
	@awk 'BEGIN {FS = ":.*## "} /^##@ / {printf "\n%s\n", substr($$0, 5); next} \
	  /^[a-zA-Z0-9_%-]+:.*## / {printf "  %-22s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

##@ Docker en un Mac (Colima: un perfil propio, aparte del `default`)

colima-up: ## Arranca el Docker del proyecto: perfil Colima `testcontainers` (4 CPU, 8 GB)
	colima start --profile $(COLIMA_PROFILE) --runtime docker --cpu 4 --memory 8 --disk 30

colima-down: ## Para ese Docker (el lab de kind y Compose se paran con él)
	colima stop --profile $(COLIMA_PROFILE)

include make/compose.mk
include make/lab.mk
include make/operator.mk
include make/dev.mk
include experiments/experiments.mk
include make/ci.mk
