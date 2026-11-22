# Ruta 2 (1/2): el lab de Strimzi en kind (docs/diario/08 §4.4). kind crea el cluster con --kubeconfig .lab/kubeconfig: no
# toca el kubeconfig global ni cambia su contexto.

KIND_NAME       := schema-lab
KCTX            := kind-$(KIND_NAME)
STRIMZI_VERSION := 0.47.0
STRIMZI_CHART   := oci://quay.io/strimzi-helm/strimzi-kafka-operator
LAB_KUBECONFIG  := $(CURDIR)/.lab/kubeconfig
KUBECTL := KUBECONFIG=$(LAB_KUBECONFIG) kubectl --context $(KCTX)
HELM    := KUBECONFIG=$(LAB_KUBECONFIG) helm --kube-context $(KCTX)

# Un cluster de Kafka con su Schema Registry: C=<cluster> (bss por defecto; cdr es el segundo)
C           ?= bss
SR_PORT_bss := 32181
SR_PORT_cdr := 32281
SR_URL       = http://localhost:$(SR_PORT_$(C))
CDIR         = infra/clusters/$(C)

.PHONY: lab-up kubeconfig lab-stop lab-delete operator operator-uninstall cluster cluster-users cluster-sr \
        cluster-toolbox cluster-topics cluster-all schemas-raw status

##@ Ruta 2. En Kubernetes: el lab (kind, Strimzi y un cluster de Kafka)

lab-up: ## Crea (o arranca) el cluster del lab y genera .lab/kubeconfig. Con --kubeconfig, kind NO toca el kubeconfig global
	@mkdir -p .lab
	@if kind get clusters 2>/dev/null | grep -qx $(KIND_NAME); then \
	  docker start $(KIND_NAME)-control-plane >/dev/null && echo "Cluster $(KIND_NAME) arrancado"; \
	else \
	  kind create cluster --name $(KIND_NAME) --config infra/kind.yaml --kubeconfig $(LAB_KUBECONFIG) --wait 120s; \
	fi
	@$(MAKE) --no-print-directory kubeconfig

kubeconfig: ## Regenera .lab/kubeconfig (solo el contexto del lab)
	@mkdir -p .lab
	@# get (no export): sobrescribe el fichero con SOLO el contexto de kind; export lo fusionaría con lo que hubiera
	@umask 077; kind get kubeconfig --name $(KIND_NAME) > $(LAB_KUBECONFIG)
	@echo "Generado $(LAB_KUBECONFIG) -> $$(KUBECONFIG=$(LAB_KUBECONFIG) kubectl config view -o jsonpath='{.clusters[0].cluster.server}')"

lab-stop: ## Para el cluster del lab (conserva el estado)
	docker stop $(KIND_NAME)-control-plane

lab-delete: ## Borra el cluster del lab y todo su contenido (irreversible)
	kind delete cluster --name $(KIND_NAME) --kubeconfig $(LAB_KUBECONFIG)

operator: ## Crea namespaces e instala el Cluster Operator de Strimzi
	$(KUBECTL) apply -f infra/namespaces.yaml
	$(HELM) upgrade --install strimzi $(STRIMZI_CHART) --version $(STRIMZI_VERSION) \
	  --namespace strimzi -f infra/strimzi/operator-values.yaml --wait --timeout 5m

operator-uninstall: ## Desinstala el Cluster Operator (no borra CRDs)
	$(HELM) uninstall strimzi --namespace strimzi

cluster: ## [C=] Crea el cluster Kafka C y espera a que esté Ready
	$(KUBECTL) apply -f $(CDIR)/kafka.yaml
	$(KUBECTL) wait kafka/$(C) -n $(C) --for=condition=Ready --timeout=10m

cluster-users: ## [C=] KafkaUsers del cluster C (lab-admin, schema-registry, avro-watcher)
	$(KUBECTL) apply -f $(CDIR)/users.yaml
	$(KUBECTL) wait kafkauser --all -n $(C) --for=condition=Ready --timeout=3m

cluster-sr: ## [C=] Schema Registry del cluster C (NodePort 32x81)
	$(KUBECTL) apply -f $(CDIR)/schema-registry.yaml
	$(KUBECTL) rollout status deploy/schema-registry -n $(C) --timeout=20m

cluster-toolbox: ## [C=] Pod toolbox del cluster C (herramientas de Kafka + certificado de lab-admin)
	$(KUBECTL) apply -f $(CDIR)/toolbox.yaml
	$(KUBECTL) rollout status deploy/kafka-toolbox -n $(C) --timeout=3m

cluster-topics: ## [C=] Topics de plataforma del cluster C (KafkaTopic)
	$(KUBECTL) apply -f $(CDIR)/topics/
	$(KUBECTL) wait kafkatopic --all -n $(C) --for=condition=Ready --timeout=2m

cluster-all: cluster cluster-users cluster-sr cluster-toolbox cluster-topics ## [C=] Todo lo anterior, en orden (la plataforma la pone después el operador)

schemas-raw: ## [C=] Vuelca _schemas del cluster C en crudo desde su toolbox (mTLS)
	$(KUBECTL) exec -n $(C) deploy/kafka-toolbox -- bin/kafka-console-consumer.sh \
	  --bootstrap-server $(C)-kafka-bootstrap.$(C).svc:9093 --consumer.config /tmp/client.properties \
	  --topic _schemas --from-beginning --timeout-ms 8000 \
	  --property print.offset=true --property print.timestamp=true --property print.key=true \
	  --property key.separator=' | ' 2>/dev/null || true

status: ## Estado del lab: nodos, pods y consumo
	@$(KUBECTL) get nodes -o wide
	@echo; $(KUBECTL) get pods -A -o wide
	@echo; $(KUBECTL) top pods -A 2>/dev/null || echo "(metrics-server aún no disponible)"
