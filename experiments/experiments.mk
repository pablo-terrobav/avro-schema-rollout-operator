# Los experimentos del laboratorio (experiments/, docs/diario/05): los procesos lanzados DESDE LA MÁQUINA contra el
# listener externo de un cluster del lab, con los certificados de cada identidad en .lab/certs/<cluster>/.
# Es como se construyó y se investigó el sistema (fases 0-8 de docs/diario/05); hoy la plataforma corre dentro del cluster
# (make rollout-operator governance) y esto sirve para los escenarios 01-18 y para depurar.
#
# Cómo reproducir docs/diario/05 (docs/diario/08 §5.13): un lab recién creado, SIN la plataforma dentro, y los escenarios en orden
# (unos dependen de los anteriores; la mayoría se pensó para ejecutarse una vez):
#   make lab-up operator cluster-all C=bss cluster-all C=cdr     (cdr solo para el 06 y el 08)
#   make build exp-setup C=bss exp-setup C=cdr
#   bash experiments/01-raw-schemas.sh
#   make watcher-run C=bss   (en otra terminal, del 02 al 08; el 07 lo pide parado; el 06 y el 08, también el de cdr)
#   bash experiments/02-…  …  08-…;  después make assessor-run C=bss
#   bash experiments/09-…  …  18-…   (arrancan sus propios procesos: con los Watchers de arriba ya parados)
# Con la plataforma dentro (hay un SchemaGovernance), exp-guard no deja arrancar nada: habría dos copias de cada proceso.

.PHONY: exp-setup exp-guard cluster-certs contract-register

##@ Ruta 4. Experimentos (experiments/: los procesos desde la máquina, contra el listener externo)

ROLLOUT_OPTS ?=   # p. ej. -Drollout.minNoticeBusinessDays=0 -Drollout.requiresApproval=true
WATCHER_JAR = cli/target/avro-schema-rollout.jar

EXP_CONFIG  = experiments/config

exp-guard: ## [C=] Comprueba que el cluster C no tiene la plataforma dentro (correrían dos copias de cada proceso)
	@./experiments/scripts/no-platform.sh $(C)

# Los procesos desde la máquina no arrancan si el operador ha puesto la plataforma en C
watcher-run watcher-replay assessor-run assessor-live coordinator-run notifier-run coordinator-live notifier-live lineage-run lineage-live topics-run topics-live rollout: exp-guard

exp-setup: exp-guard cluster-certs contract-register ## [C=] Experimentos: certificados en .lab/certs/C y contratos registrados

cluster-certs: ## [C=] Certificados de avro-watcher, avro-assessor, avro-coordinator, avro-notifier, avro-lineage y avro-topics del cluster C para el Mac
	./experiments/scripts/extract-certs.sh $(C) avro-watcher
	./experiments/scripts/extract-certs.sh $(C) avro-assessor
	./experiments/scripts/extract-certs.sh $(C) avro-coordinator
	./experiments/scripts/extract-certs.sh $(C) avro-notifier
	./experiments/scripts/extract-certs.sh $(C) avro-lineage
	./experiments/scripts/extract-certs.sh $(C) avro-topics

contract-register: ## [C=] Registra los contratos schemafacts, assessments, rolloutevents, notifications, lineagefacts y topicfacts en el SR del cluster C (FORWARD_TRANSITIVE)
	./experiments/scripts/register-contract.sh $(SR_URL) $(C).platform.schemafacts.v1-value \
	  contract/avro/schemafacts.avsc FORWARD_TRANSITIVE
	./experiments/scripts/register-contract.sh $(SR_URL) $(C).platform.assessments.v1-value \
	  contract/avro/assessments.avsc FORWARD_TRANSITIVE
	./experiments/scripts/register-contract.sh $(SR_URL) $(C).platform.rolloutevents.v1-value \
	  contract/avro/rolloutevents.avsc FORWARD_TRANSITIVE
	./experiments/scripts/register-contract.sh $(SR_URL) $(C).platform.notifications.v1-value \
	  contract/avro/notifications.avsc FORWARD_TRANSITIVE
	./experiments/scripts/register-contract.sh $(SR_URL) $(C).platform.lineagefacts.v1-value \
	  contract/avro/lineagefacts.avsc FORWARD_TRANSITIVE
	./experiments/scripts/register-contract.sh $(SR_URL) $(C).platform.topicfacts.v1-value \
	  contract/avro/topicfacts.avsc FORWARD_TRANSITIVE

watcher-run: ## [C=] Ejecuta el Watcher del cluster C en primer plano (Ctrl+C para parar)
	java -jar $(WATCHER_JAR) run $(EXP_CONFIG)/lab-$(C).properties

watcher-replay: ## [C=] Simula un arranque en frío del Watcher de C: imprime los hechos, no publica
	java -jar $(WATCHER_JAR) replay $(EXP_CONFIG)/lab-$(C).properties

watcher-classify: ## [C=] Clasifica cada versión usando solo los hechos (contrato v4), sin consultar el SR
	java -jar $(WATCHER_JAR) classify $(EXP_CONFIG)/lab-$(C).properties

assessor-run: ## [C=] Motor de evaluación del cluster C (lote idempotente: publica lo que falte en assessments)
	java -jar $(WATCHER_JAR) assess $(EXP_CONFIG)/lab-$(C)-assessor.properties

assessor-live: ## [C=] Motor de evaluación en vivo: se pone al día y sigue los hechos (Ctrl+C para parar)
	java -jar $(WATCHER_JAR) assess-live $(EXP_CONFIG)/lab-$(C)-assessor.properties

coordinator-run: ## [C=] Coordinador: anuncia los rollouts cuyo cambio ya se registró y marca los vencidos (idempotente)
	java $(ROLLOUT_OPTS) -jar $(WATCHER_JAR) coordinate $(EXP_CONFIG)/lab-$(C)-coordinator.properties

notifier-run: ## [C=] Notificador: pide, redacta, entrega (buzón .lab/outbox/<C>) y reintenta lo fallido; idempotente
	java $(ROLLOUT_OPTS) -jar $(WATCHER_JAR) notify $(EXP_CONFIG)/lab-$(C)-notifier.properties

coordinator-live: ## [C=] Coordinador en vivo: un ciclo cada 5 s (-Dloop.seconds) hasta Ctrl+C
	java $(ROLLOUT_OPTS) -jar $(WATCHER_JAR) coordinate-live $(EXP_CONFIG)/lab-$(C)-coordinator.properties

notifier-live: ## [C=] Notificador en vivo: un ciclo cada 5 s (-Dloop.seconds) hasta Ctrl+C
	java $(ROLLOUT_OPTS) -jar $(WATCHER_JAR) notify-live $(EXP_CONFIG)/lab-$(C)-notifier.properties

lineage-run: ## [C=] Lineage: una foto de metadata (groups, offsets, ACLs, describeProducers) -> hechos lineagefacts nuevos
	java $(ROLLOUT_OPTS) -jar $(WATCHER_JAR) lineage $(EXP_CONFIG)/lab-$(C)-lineage.properties

lineage-live: ## [C=] Lineage en vivo: una foto cada 5 s (-Dloop.seconds) hasta Ctrl+C
	java $(ROLLOUT_OPTS) -jar $(WATCHER_JAR) lineage-live $(EXP_CONFIG)/lab-$(C)-lineage.properties

lineage-graph: ## [C=] Imprime el grafo de lineage (quién consume y quién produce cada subject), reconstruido de los hechos
	java -jar $(WATCHER_JAR) lineage-graph $(EXP_CONFIG)/lab-$(C)-lineage.properties

topics-run: ## [C=] Poller de topics: una foto de los tenant topics -> hechos topicfacts nuevos
	java $(ROLLOUT_OPTS) -jar $(WATCHER_JAR) topics $(EXP_CONFIG)/lab-$(C)-topics.properties

topics-live: ## [C=] Poller de topics en vivo: una foto cada 5 s (-Dloop.seconds) hasta Ctrl+C
	java $(ROLLOUT_OPTS) -jar $(WATCHER_JAR) topics-live $(EXP_CONFIG)/lab-$(C)-topics.properties

topics-list: ## [C=] Tenant topics vigentes y su historia, reconstruidos de los hechos
	java -jar $(WATCHER_JAR) topics-list $(EXP_CONFIG)/lab-$(C)-topics.properties

rollout: ## [C=] Orden al coordinador: make rollout C=bss ARGS="request subject=... release=... owner=... reason=... participants=a,b by=ana"
	java $(ROLLOUT_OPTS) -jar $(WATCHER_JAR) rollout $(EXP_CONFIG)/lab-$(C)-coordinator.properties $(ARGS)

watcher-dump: ## [C=] Imprime el topic de hechos del cluster C
	java -jar $(WATCHER_JAR) dump $(EXP_CONFIG)/lab-$(C).properties

