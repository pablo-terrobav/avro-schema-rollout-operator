# Ruta 3: desarrollar (docs/diario/08 §5.3). Java 21 y Maven; los tests de integración necesitan Docker (Testcontainers).

.PHONY: build it

##@ Ruta 3. Desarrollar (Java 21, Maven y Docker)

build: ## Compila los cinco módulos, pasa los tests unitarios y genera cli/target/avro-schema-rollout.jar
	mvn -q -B package

it: ## Tests unitarios y de integración (Testcontainers: Kafka y SR reales en Docker)
	mvn -q -B verify
