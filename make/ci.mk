# Lo que usa el CI (.github/workflows/ci.yml, docs/diario/08 §5.16) y sirve igual en local cuando algo falla.
# El CI solo llama a objetivos de make: los mismos de cada ruta, más este diagnóstico.

DIAG ?= ci-diagnostics

.PHONY: ci-diagnostics

##@ CI (también en local, cuando una demostración falla)

ci-diagnostics: ## Vuelca en ci-diagnostics/ el estado y los logs de Compose y del lab que estén en marcha (sin -f)
	@rm -rf $(DIAG) && mkdir -p $(DIAG)
	@if [ -n "$$(docker compose ps -q 2>/dev/null)" ]; then \
	  echo "== Compose -> $(DIAG)/compose-*"; \
	  docker compose ps -a > $(DIAG)/compose-ps.txt 2>&1 || true; \
	  docker compose logs --no-color --timestamps > $(DIAG)/compose-logs.txt 2>&1 || true; \
	  $(MAKE) -s demo-status > $(DIAG)/compose-rollouts.txt 2>&1 || true; \
	  if [ -d .demo/outbox ]; then cp -R .demo/outbox $(DIAG)/compose-outbox; fi; \
	else echo "== Compose: no está en marcha"; fi
	@if kind get clusters 2>/dev/null | grep -qx $(KIND_NAME) && [ -f $(LAB_KUBECONFIG) ]; then \
	  echo "== Lab ($(KIND_NAME)) -> $(DIAG)/lab-*"; \
	  $(KUBECTL) get nodes -o wide > $(DIAG)/lab-nodes.txt 2>&1 || true; \
	  $(KUBECTL) get pods -A -o wide > $(DIAG)/lab-pods.txt 2>&1 || true; \
	  $(KUBECTL) get events -A --sort-by=.lastTimestamp > $(DIAG)/lab-events.txt 2>&1 || true; \
	  $(KUBECTL) get kafka,kafkanodepool,kafkauser,kafkatopic -A > $(DIAG)/lab-strimzi.txt 2>&1 || true; \
	  $(KUBECTL) get sgov,srol,sack,swaiv -A -o yaml > $(DIAG)/lab-resources.yaml 2>&1 || true; \
	  $(KUBECTL) logs -n avro-rollout-system deploy/avro-rollout-operator --tail=-1 --timestamps \
	    > $(DIAG)/lab-operator.log 2>&1 || true; \
	  for ns in $$($(KUBECTL) get sgov -A -o jsonpath='{.items[*].metadata.namespace}' 2>/dev/null); do \
	    $(KUBECTL) logs -n $$ns -l app.kubernetes.io/part-of=schema-platform --tail=-1 --timestamps --prefix \
	      --max-log-requests 10 > $(DIAG)/lab-platform-$$ns.log 2>&1 || true; \
	    $(KUBECTL) describe pods -n $$ns > $(DIAG)/lab-pods-$$ns.txt 2>&1 || true; \
	  done; \
	  $(KUBECTL) logs -n strimzi deploy/strimzi-cluster-operator --tail=500 > $(DIAG)/lab-strimzi-operator.log 2>&1 || true; \
	else echo "== Lab: no está en marcha"; fi
	@ls $(DIAG)
