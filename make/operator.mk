# Ruta 2 (2/2): el operador (docs/diario/08 §4.17). Los CRD salen del jar (generados desde las clases Java); la plataforma de
# cada cluster, de su SchemaGovernance; las órdenes de las personas son recursos de Kubernetes.

.PHONY: platform-image rollout-operator governance lab-demo-k8s lab-demo rollout-operator-logs platform-logs

##@ Ruta 2. En Kubernetes: el operador y las demostraciones

platform-image: ## Construye la imagen de la plataforma y la carga en el cluster de kind (sin registro de imágenes)
	docker build -q -t avro-schema-rollout:dev .
	kind load docker-image avro-schema-rollout:dev --name $(KIND_NAME)


rollout-operator: platform-image ## Instala el operador: sus CRD, su RBAC y su Deployment (namespace avro-rollout-system)
	docker run --rm avro-schema-rollout:dev crds | $(KUBECTL) apply --server-side -f -
	$(KUBECTL) apply -f infra/operator/operator.yaml
	$(KUBECTL) rollout restart deploy/avro-rollout-operator -n avro-rollout-system
	$(KUBECTL) rollout status deploy/avro-rollout-operator -n avro-rollout-system --timeout=3m

governance: ## [C=] La plataforma de C, generada por el operador desde su SchemaGovernance
	$(KUBECTL) apply -k infra/demo/$(C)
	$(KUBECTL) apply -f infra/operator/governance-$(C).yaml
	$(KUBECTL) wait schemagovernance/$(C) -n $(C) --for=jsonpath='{.status.phase}'=Ready --timeout=5m
	$(KUBECTL) get schemagovernance -n $(C)

lab-demo-k8s: ## Las demostraciones con el operador (demos/k8s): órdenes como recursos (make governance antes)
	bash demos/k8s/all.sh

lab-demo-k8s-%: ## Una demostración con el operador: make lab-demo-k8s-2
	bash $$(ls demos/k8s/0$*-*.sh)

rollout-operator-logs: ## Sigue los logs del operador
	$(KUBECTL) logs -n avro-rollout-system -f --tail 30 deploy/avro-rollout-operator

lab-demo: ## Las demostraciones de Compose contra el lab, sin recursos (prueba interna; make governance antes)
	DEMO_TARGET=lab bash demos/all.sh

lab-demo-%: ## Una demostración contra el lab: make lab-demo-2
	DEMO_TARGET=lab bash $$(ls demos/0$*-*.sh)

platform-logs: ## [C=] Sigue los logs de los seis procesos del cluster C
	$(KUBECTL) logs -n $(C) -f --tail 5 --max-log-requests 6 -l app.kubernetes.io/part-of=schema-platform --prefix
