# Ruta 2 (2/2): el operador (docs/diario/08 §4.17 y fase 6). Se instala con su chart de Helm (charts/), cuyos CRD
# se generan desde las clases Java; la plataforma de cada cluster sale de su SchemaGovernance; las órdenes de las
# personas son recursos de Kubernetes.

CHART      := charts/avro-schema-rollout-operator
OP_NS      := avro-rollout-system
OP_RELEASE := avro-rollout-operator
JAR        := cli/target/avro-schema-rollout.jar

.PHONY: platform-image rollout-operator platform-restart rollout-operator-uninstall governance lab-demo-k8s lab-demo \
        rollout-operator-logs platform-logs chart-crds chart-crds-check chart-lint

##@ Ruta 2. En Kubernetes: el operador y las demostraciones

platform-image: ## Construye la imagen de la plataforma y la carga en el cluster de kind (sin registro de imágenes)
	docker build -q -t avro-schema-rollout:dev .
	kind load docker-image avro-schema-rollout:dev --name $(KIND_NAME)

rollout-operator: platform-image ## Instala (o actualiza) el operador con su chart de Helm, en el namespace avro-rollout-system
	@# Los CRD, siempre: Helm solo los instala la primera vez (están en crds/) y nunca los actualiza
	$(KUBECTL) apply --server-side -f $(CHART)/crds/
	$(HELM) upgrade --install $(OP_RELEASE) $(CHART) --namespace $(OP_NS) --create-namespace --wait --timeout 3m
	@# La etiqueta :dev no cambia aunque cambie la imagen: se reinicia para que la coja
	$(KUBECTL) rollout restart deploy/$(OP_RELEASE) -n $(OP_NS)
	$(KUBECTL) rollout status deploy/$(OP_RELEASE) -n $(OP_NS) --timeout=3m

platform-restart: ## [C=] Reinicia la plataforma de C y su checker para que cojan la imagen :dev nueva (tras make rollout-operator)
	$(KUBECTL) -n $(C) rollout restart deploy -l app.kubernetes.io/part-of=schema-platform
	$(KUBECTL) -n $(C) rollout restart deploy/checker
	$(KUBECTL) -n $(C) rollout status deploy/checker --timeout=3m
	LAB_CLUSTER=$(C) DEMO_TARGET=lab bash demos/wait-ready.sh

rollout-operator-uninstall: ## Desinstala el operador (los CRD y los recursos se quedan: Helm nunca borra crds/)
	$(HELM) uninstall $(OP_RELEASE) --namespace $(OP_NS)

governance: ## [C=] La plataforma de C, generada por el operador desde su SchemaGovernance
	$(KUBECTL) apply -k infra/demo/$(C)
	$(KUBECTL) apply -f infra/operator/governance-$(C).yaml
	$(KUBECTL) wait schemagovernance/$(C) -n $(C) --for=jsonpath='{.status.phase}'=Ready --timeout=5m
	$(KUBECTL) get schemagovernance -n $(C)

lab-demo-k8s: ## Las demostraciones con el operador (demos/k8s): órdenes como recursos (make governance C=bss y C=cdr antes)
	bash demos/k8s/all.sh

lab-demo-k8s-%: ## Una demostración con el operador: make lab-demo-k8s-2
	bash $$(ls demos/k8s/0$*-*.sh)

rollout-operator-logs: ## Sigue los logs del operador
	$(KUBECTL) logs -n $(OP_NS) -f --tail 30 deploy/$(OP_RELEASE)

lab-demo: ## Las demostraciones de Compose contra el lab, sin recursos (prueba interna; make governance antes)
	DEMO_TARGET=lab bash demos/all.sh

lab-demo-%: ## Una demostración contra el lab: make lab-demo-2
	DEMO_TARGET=lab bash $$(ls demos/0$*-*.sh)

platform-logs: ## [C=] Sigue los logs de los seis procesos del cluster C
	$(KUBECTL) logs -n $(C) -f --tail 5 --max-log-requests 6 -l app.kubernetes.io/part-of=schema-platform --prefix

##@ El chart del operador (charts/)

chart-crds: ## Copia al chart los CRD generados desde las clases Java (make build antes)
	@test -f $(JAR) || { echo "Falta $(JAR): make build"; exit 1; }
	unzip -o -j -q $(JAR) 'META-INF/fabric8/*.yml' -d $(CHART)/crds

chart-crds-check: ## Falla si los CRD del chart no son los que genera el código (make build antes)
	@test -f $(JAR) || { echo "Falta $(JAR): make build"; exit 1; }
	@d=$$(mktemp -d) && unzip -o -j -q $(JAR) 'META-INF/fabric8/*.yml' -d $$d && \
	  if diff -r $$d $(CHART)/crds; then echo "✅ Los CRD del chart son los del código"; rm -rf $$d; \
	  else echo "❌ Los CRD del chart no son los del código: make build chart-crds"; rm -rf $$d; exit 1; fi

chart-lint: ## Valida el chart: helm lint y helm template (no necesita cluster)
	helm lint --strict $(CHART)
	helm template $(OP_RELEASE) $(CHART) --namespace $(OP_NS) > /dev/null && echo "✅ helm template"
