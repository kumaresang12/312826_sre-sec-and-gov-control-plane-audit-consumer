# Kubernetes Manifests for Audit Consumers

This directory contains Kustomize-based Kubernetes manifests for deploying the three audit consumer applications across multiple environments.

**Pattern Reference:** These manifests follow the same structure as `312826_sre-sec-and-gov-control-plane-api/k8s/`, using:
- Simplified label structure (`app` and `version` labels)
- JSON patches in base kustomization for environment variable substitution
- Environment-specific overlays for replica count, resources, and LOG_LEVEL
- Namespace defined in base deployment metadata

## Structure

```
k8s/
├── base/                           # Base manifests (environment-agnostic)
│   ├── domain-event-router/
│   │   ├── deployment.yaml
│   │   └── kustomization.yaml
│   ├── audit-events/
│   │   ├── deployment.yaml
│   │   └── kustomization.yaml
│   └── decision-audit-events/
│       ├── deployment.yaml
│       └── kustomization.yaml
│
└── overlays/                       # Environment-specific overlays
    ├── sandbox/                     # sandbox/sandbox environment
    │   ├── domain-event-router/
    │   ├── audit-events/
    │   └── decision-audit-events/
    ├── dev/                        # Development environment
    │   ├── domain-event-router/
    │   ├── audit-events/
    │   └── decision-audit-events/
    ├── staging/                    # Staging environment
    │   ├── domain-event-router/
    │   ├── audit-events/
    │   └── decision-audit-events/
    └── prod/                       # Production environment
        ├── domain-event-router/
        ├── audit-events/
        └── decision-audit-events/
```

## Consumer Applications

| Consumer | Description | Kafka Topic | PostgreSQL |
|----------|-------------|-------------|------------|
| **domain-event-router** | Routes audit events to service-specific sub-topics | `secgov.audit.events` → routing table | No |
| **audit-events** | Persists all audit events to PostgreSQL | `secgov.audit.events` | `audit_events` table |
| **decision-audit-events** | Persists decision-specific audit events to PostgreSQL | `secgov.decision.audit.events` | `decision_audit_events` table |

## Environment Configuration

### Replica Counts

| Environment | Replicas | Purpose |
|-------------|----------|---------|
| **sandbox** / **dev** | 1 | Single instance for development/testing |
| **staging** | 2 | Increased parallelism for staging validation |
| **prod** | 3 | Maximum parallelism within partition count |

**Note:** Replica count should not exceed the number of Kafka topic partitions, as additional consumers will remain idle.

### Resource Allocation

| Environment | CPU Request | Memory Request | CPU Limit | Memory Limit |
|-------------|-------------|----------------|-----------|--------------|
| **sandbox** / **dev** | 100m | 256Mi | 250m | 512Mi |
| **staging** | 200m | 384Mi | 400m | 768Mi |
| **prod** | 250m | 512Mi | 500m | 1Gi |

### Log Levels

| Environment | LOG_LEVEL |
|-------------|-----------|
| **sandbox** / **dev** | DEBUG |
| **staging** / **prod** | INFO |

## Building Manifests

### Prerequisites

Install `kustomize`:
```bash
# Using Homebrew (macOS/Linux)
brew install kustomize

# Or download from GitHub releases
curl -s "https://raw.githubusercontent.com/kubernetes-sigs/kustomize/master/hack/install_kustomize.sh" | bash
```

### Build for Specific Environment

```bash
# Build domain-event-router for dev
kustomize build k8s/overlays/dev/domain-event-router

# Build audit-events for staging
kustomize build k8s/overlays/staging/audit-events

# Build decision-audit-events for prod
kustomize build k8s/overlays/prod/decision-audit-events
```

### Preview Before Applying

```bash
kustomize build k8s/overlays/prod/domain-event-router | kubectl apply --dry-run=client -f -
```

## Deployment

### Apply to Cluster

```bash
# Deploy domain-event-router to dev namespace
kustomize build k8s/overlays/dev/domain-event-router | kubectl apply -f -

# Deploy all consumers to staging
kustomize build k8s/overlays/staging/audit-events | kubectl apply -f -
kustomize build k8s/overlays/staging/decision-audit-events | kubectl apply -f -
kustomize build k8s/overlays/staging/domain-event-router | kubectl apply -f -

# Deploy to prod (recommended: use kubectl kustomize)
kubectl apply -k k8s/overlays/prod/domain-event-router
kubectl apply -k k8s/overlays/prod/audit-events
kubectl apply -k k8s/overlays/prod/decision-audit-events
```

### Environment Variable Substitution

The base kustomization.yaml uses JSON patches to add environment variables with `${VAR_NAME}` placeholders:

```yaml
patches:
  - patch: |-
      - op: add
        path: /spec/template/spec/containers/0/env/-
        value:
          name: KAFKA_BOOTSTRAP_SERVERS
          value: "${KAFKA_BOOTSTRAP_SERVERS}"
    target:
      kind: Deployment
      name: audit-consumer-domain-event-router
```

At deployment time, these are substituted with actual values:

```bash
# Export environment variables (fetched from SSM Parameter Store in CI/CD)
export KAFKA_BOOTSTRAP_SERVERS="kafka.example.com:9092"
export KAFKA_SASL_USERNAME="audit-consumer"
export KAFKA_SASL_PASSWORD="secret"

# Build with kustomize, substitute variables, and apply
kustomize build k8s/overlays/prod/audit-events | envsubst | kubectl apply -f -
```

**CI/CD Integration:** The GitHub Actions workflows automatically fetch values from AWS SSM Parameter Store and perform substitution before deploying.

## Configuration Details

### Environment Variables (All Consumers)

| Variable | Source | Description |
|----------|--------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | SSM `/riai/kafka/bootstrap_servers` | Kafka broker endpoints |
| `KAFKA_SECURITY_PROTOCOL` | Hardcoded `SASL_SSL` | Security protocol (SASL_SSL for non-local) |
| `KAFKA_SASL_USERNAME` | SSM `/riai/kafka/sasl_username` | SASL authentication username |
| `KAFKA_SASL_PASSWORD` | SSM `/riai/kafka/sasl_password` | SASL authentication password |
| `LOG_LEVEL` | Overlay patch | Log verbosity (DEBUG/INFO) |

### PostgreSQL Environment Variables (audit-events, decision-audit-events only)

| Variable | Source | Description |
|----------|--------|-------------|
| `POSTGRES_HOST` | SSM `/riai/audit/postgres_host` | PostgreSQL host |
| `POSTGRES_PORT` | SSM `/riai/audit/postgres_port` | PostgreSQL port |
| `POSTGRES_DB` | SSM `/riai/audit/postgres_db` | Database name |
| `POSTGRES_USER` | SSM `/riai/audit/postgres_user` | Database username |
| `POSTGRES_PASSWORD` | SSM `/riai/audit/postgres_password` | Database password |
| `POSTGRES_SCHEMA` | SSM `/riai/audit/postgres_schema` | PostgreSQL schema (search_path) |

### Router Configuration (domain-event-router only)

| Variable | Value | Description |
|----------|-------|-------------|
| `ROUTER_ROUTING_TABLE` | `{"decision-service":"secgov.decision.audit.events"}` | JSON routing map (service → topic) |

## Deployment Strategy

- **Type:** RollingUpdate
- **maxSurge:** 1
- **maxUnavailable:** 0

This ensures:
- **Zero downtime** during updates (new pod starts before old pod terminates)
- **Gradual rollout** prevents consumer group rebalance storms
- **Safe rollback** if new version fails health checks

## Health Checks

**Liveness Probe (all consumers):**
```yaml
exec:
  command: ["pgrep", "-f", "python"]
initialDelaySeconds: 30
periodSeconds: 30
timeoutSeconds: 5
failureThreshold: 3
```

**Why exec-based probes?**
- These are **headless consumers** (no HTTP interface)
- Process-based liveness ensures the Python application is running
- If the process crashes, Kubernetes automatically restarts the pod

**No readiness probe:** Consumers do not need readiness checks — they begin processing immediately upon startup.

## Key Differences from HTTP Services

| Aspect | HTTP Service | Kafka Consumer |
|--------|--------------|----------------|
| **Service** | Required (ClusterIP/LoadBalancer) | **Not needed** (headless) |
| **Ingress** | Required for external access | **Not needed** (no external traffic) |
| **Health Probes** | HTTP-based (httpGet) | **Process-based (exec)** |
| **Replicas** | Can scale independently | **Limited by Kafka partition count** |
| **Rolling Update** | Standard | **Avoid rebalance storms** (maxUnavailable=0) |

## Validation

### Verify Kustomize Build

```bash
# Validate YAML syntax
kustomize build k8s/overlays/prod/audit-events | yamllint -

# Check for common issues
kustomize build k8s/overlays/prod/audit-events | kubectl apply --dry-run=server -f -
```

### Post-Deployment Verification

```bash
# Check deployment status
kubectl get deployments -n audit-events

# View pod logs
kubectl logs -n audit-events deployment/audit-consumer-to-audit-events --tail=100 -f

# Check consumer group lag (requires Kafka tooling)
kafka-consumer-groups --bootstrap-server <KAFKA_BOOTSTRAP> \
  --group audit-events-consumer-group --describe
```

## Namespace Management

Each consumer is deployed to its own namespace:

- `audit-domain-event-router` → namespace `audit-domain-event-router`
- `audit-consumer-to-audit-events` → namespace `audit-events`
- `audit-consumer-to-decision-audit-events` → namespace `decision-audit-events`

Create namespaces before deploying:

```bash
kubectl create namespace audit-domain-event-router
kubectl create namespace audit-events
kubectl create namespace decision-audit-events
```

## Troubleshooting

### Common Issues

**1. Consumer group rebalance storms**
- **Cause:** Too many replicas or rapid restarts
- **Solution:** Ensure replicas ≤ partition count, use RollingUpdate with maxUnavailable=0

**2. Offset lag increasing**
- **Cause:** Insufficient consumer capacity or slow PostgreSQL writes
- **Solution:** Scale replicas (within partition count) or increase resource limits

**3. Connection errors to Kafka/PostgreSQL**
- **Cause:** Incorrect environment variable substitution
- **Solution:** Verify SSM parameter values, check network policies

**4. Pod crash loops**
- **Cause:** Missing dependencies or invalid configuration
- **Solution:** Check pod logs (`kubectl logs`), verify all environment variables are set

### Debugging Commands

```bash
# Describe deployment
kubectl describe deployment -n audit-events audit-consumer-to-audit-events

# Get pod details
kubectl get pods -n audit-events -l app.kubernetes.io/name=audit-consumer-to-audit-events

# Check events
kubectl get events -n audit-events --sort-by='.lastTimestamp'

# Execute command in running pod
kubectl exec -it -n audit-events deployment/audit-consumer-to-audit-events -- /bin/bash
```

## Additional Resources

- [Kustomize Documentation](https://kustomize.io/)
- [Kafka Consumer Groups](https://kafka.apache.org/documentation/#intro_consumers)
- [Kubernetes Deployment Strategies](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/#strategy)
