SHELL := /bin/bash
JOB_DIR      := jobs/pyflink-clickstream-sessions
PULUMI       := infra/pulumi
ENV          ?= dev
IMAGE        ?= session-click-stream/clickstream-sessions
TAG          ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo dev)
GITHUB_OWNER ?=
GITHUB_REPO  ?= session-click-stream
KUSTOMIZE_PATHS := gitops/infrastructure platform/strimzi-operator platform/flink-operator \
                   platform/kafka gitops/overlays/dev gitops/overlays/prod \
                   platform/kafka-local gitops/overlays/local
LOCAL_CLUSTER   := session-click-stream
LOCAL_REGISTRY  := scs-registry
LOCAL_REG_PORT  := 5050
LOCAL_STATE_DIR := $(CURDIR)/.local/flink-state
LOCAL_IMAGE     := session-click-stream/clickstream-sessions:local
KAFKA_POD       := clickstream-dual-role-0
GEN_ARGS        ?= --users 50 --rate 20 --backfill 7200 --idle-min 30 --idle-max 900
REPLAY_ARGS     ?=

.PHONY: help test lint gen-dry image gitops-validate pulumi-venv pulumi-preview pulumi-up \
        pulumi-destroy kubeconfig gitops-vars flux-bootstrap flux-status flux-reconcile savepoint \
        local-up local-image local-sync local-status local-gen local-ui local-down replay compare

help: ## List targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk -F':.*?## ' '{printf "  %-16s %s\n", $$1, $$2}'

# --- Job ---------------------------------------------------------------------
test: ## Unit tests for the job (no JVM)
	cd $(JOB_DIR) && python3 -m pytest -q

lint: ## Ruff on the job and scripts
	ruff check $(JOB_DIR) scripts

gen-dry: ## Print 10 s of synthetic events
	python3 scripts/gen_clickstream.py --dry-run --users 5 --rate 5 --duration 10 --seed 42

image: ## Build the job image
	docker build -t $(IMAGE):$(TAG) $(JOB_DIR)

# --- GitOps manifests (offline) ------------------------------------------------
gitops-validate: ## kustomize build of every path Flux reconciles
	@for p in $(KUSTOMIZE_PATHS); do \
	  kustomize build $$p > /dev/null && echo "ok   $$p" || { echo "FAIL $$p"; exit 1; }; \
	done

# --- Infrastructure (Pulumi) ---------------------------------------------------
pulumi-venv:
	cd $(PULUMI) && test -d venv || (python3 -m venv venv && venv/bin/pip install -q -r requirements.txt)

pulumi-preview: pulumi-venv ## Infrastructure plan (ENV=dev|prod)
	cd $(PULUMI) && pulumi preview -s $(ENV)

pulumi-up: pulumi-venv ## Create / update the infrastructure
	cd $(PULUMI) && pulumi up -s $(ENV)

pulumi-destroy: ## Tear the infrastructure down (cost)
	cd $(PULUMI) && pulumi destroy -s $(ENV)

kubeconfig: ## Write the cluster kubeconfig
	cd $(PULUMI) && pulumi stack output -s $(ENV) kubeconfig --show-secrets > $(HOME)/.kube/session-click-stream-$(ENV)
	@echo "export KUBECONFIG=$(HOME)/.kube/session-click-stream-$(ENV)"

# --- GitOps (Flux) -------------------------------------------------------------
gitops-vars: ## Render gitops/bootstrap/$(ENV)/cluster-vars.yaml from Pulumi outputs
	scripts/render_cluster_vars.sh $(ENV)

flux-bootstrap: ## Install Flux on the current cluster and point it at gitops/bootstrap/$(ENV)
	@test -n "$(GITHUB_OWNER)" || { echo "usage: make flux-bootstrap GITHUB_OWNER=<user> [ENV=dev]"; exit 1; }
	flux check --pre
	flux bootstrap github \
	  --owner=$(GITHUB_OWNER) --repository=$(GITHUB_REPO) --personal \
	  --branch=main --path=gitops/bootstrap/$(ENV) \
	  --components-extra=image-reflector-controller,image-automation-controller \
	  --read-write-key

flux-status: ## Reconciliation state of every Flux object
	flux get all -A --status-selector ready=false || true
	flux get kustomizations
	flux get helmreleases -A

flux-reconcile: ## Force a sync now (instead of waiting for the interval)
	flux reconcile source git flux-system
	flux reconcile kustomization clickstream-sessions --with-source

# --- Operations ----------------------------------------------------------------
savepoint: ## Savepoint of the running job
	scripts/savepoint.sh clickstream-sessions flink

# --- Local environment (k3d, zero cloud cost) ----------------------------------
local-up: ## Create the k3d cluster + local OCI registry, install Flux, apply gitops/bootstrap/local
	mkdir -p $(LOCAL_STATE_DIR) && chmod 777 $(LOCAL_STATE_DIR)
	k3d registry list $(LOCAL_REGISTRY) >/dev/null 2>&1 || k3d registry create $(LOCAL_REGISTRY) --port 0.0.0.0:$(LOCAL_REG_PORT)
	k3d cluster list $(LOCAL_CLUSTER) >/dev/null 2>&1 || k3d cluster create $(LOCAL_CLUSTER) \
	  --agents 2 \
	  --volume "$(LOCAL_STATE_DIR):/var/flink-state@all" \
	  --k3s-arg "--disable=traefik@server:*" --wait
	flux install
	kubectl apply -f gitops/bootstrap/local/
	@echo "next: make local-image local-sync, then make local-status"

local-image: ## Build the job image and load it into k3d (no registry pull)
	docker build -t $(LOCAL_IMAGE) $(JOB_DIR)
	k3d image import -c $(LOCAL_CLUSTER) $(LOCAL_IMAGE)

local-sync: ## Push the working tree as an OCI artifact; Flux reconciles it
	flux push artifact oci://localhost:$(LOCAL_REG_PORT)/session-click-stream:local \
	  --path=. --source="file://$(CURDIR)" --revision="local/$$(date +%s)" \
	  --ignore-paths=".local/,infra/pulumi/venv/,**/__pycache__/,**/.pytest_cache/"
	flux reconcile source oci session-click-stream -n flux-system

local-status: ## Flux, Kafka and Flink state on k3d
	flux get kustomizations
	kubectl -n kafka get kafka,kafkanodepool,kafkatopic,pods
	kubectl -n flink get flinkdeployment,flinkstatesnapshot,pods

local-gen: ## Produce 2 h of history then live traffic into clickstream.events (Ctrl-C to stop)
	python3 scripts/gen_clickstream.py --dry-run --print-key $(GEN_ARGS) | \
	  kubectl -n kafka exec -i $(KAFKA_POD) -c kafka -- /opt/kafka/bin/kafka-console-producer.sh \
	    --bootstrap-server localhost:9092 --topic clickstream.events \
	    --property parse.key=true --property key.separator=$$'\t'

local-ui: ## Flink web UI on http://localhost:8081
	kubectl -n flink port-forward svc/clickstream-sessions-rest 8081

local-down: ## Delete the k3d cluster and registry (state dir kept in .local/)
	k3d cluster delete $(LOCAL_CLUSTER)
	k3d registry delete $(LOCAL_REGISTRY)

# --- Replay (any environment) ---------------------------------------------------
replay: ## Bounded replay job next to the live one, e.g. make replay REPLAY_ARGS="--gap 2"
	scripts/replay.sh $(REPLAY_ARGS)

compare: ## Dump live + replay output topics and compare them
	mkdir -p .local
	scripts/dump_topic.sh clickstream.sessions > .local/live.jsonl
	scripts/dump_topic.sh clickstream.sessions.replay > .local/replay.jsonl
	scripts/compare_sessions.py .local/live.jsonl .local/replay.jsonl
