# Quick Reference: Kustomize Deployment

## Deploy Commands by Environment

### Development (sandbox/dev)
```bash
# Build and preview
kustomize build k8s/overlays/dev/domain-event-router
kustomize build k8s/overlays/dev/audit-events
kustomize build k8s/overlays/dev/decision-audit-events

# Apply to cluster
kubectl apply -k k8s/overlays/dev/domain-event-router
kubectl apply -k k8s/overlays/dev/audit-events
kubectl apply -k k8s/overlays/dev/decision-audit-events
```

### Staging
```bash
kubectl apply -k k8s/overlays/staging/domain-event-router
kubectl apply -k k8s/overlays/staging/audit-events
kubectl apply -k k8s/overlays/staging/decision-audit-events
```

### Production
```bash
kubectl apply -k k8s/overlays/prod/domain-event-router
kubectl apply -k k8s/overlays/prod/audit-events
kubectl apply -k k8s/overlays/prod/decision-audit-events
```

## With Environment Variable Substitution (CI/CD)

```bash
# Export SSM parameters as environment variables
export KAFKA_BOOTSTRAP_SERVERS="..."
export KAFKA_SASL_USERNAME="..."
export KAFKA_SASL_PASSWORD="..."
export POSTGRES_HOST="..."
export POSTGRES_PORT="..."
export POSTGRES_DB="..."
export POSTGRES_USER="..."
export POSTGRES_PASSWORD="..."
export POSTGRES_SCHEMA="..."

# Build, substitute, and apply
kustomize build k8s/overlays/prod/audit-events | envsubst | kubectl apply -f -
```

## Environment Comparison

| Setting | sandbox/dev | staging | prod |
|---------|------------|---------|------|
| Replicas | 1 | 2 | 3 |
| CPU Request | 100m | 200m | 250m |
| Memory Request | 256Mi | 384Mi | 512Mi |
| CPU Limit | 250m | 400m | 500m |
| Memory Limit | 512Mi | 768Mi | 1Gi |
| LOG_LEVEL | DEBUG | INFO | INFO |

## Verification

```bash
# Check deployment status
kubectl get deployments -n audit-events
kubectl get deployments -n decision-audit-events
kubectl get deployments -n audit-domain-event-router

# View logs
kubectl logs -n audit-events deployment/audit-consumer-to-audit-events --tail=100 -f

# Validate before applying
kubectl apply -k k8s/overlays/prod/audit-events --dry-run=server
```

## Structure

```
k8s/
├── README.md                  # Full documentation
├── QUICKSTART.md             # This file
├── base/                      # Base manifests
│   ├── domain-event-router/
│   ├── audit-events/
│   └── decision-audit-events/
└── overlays/                  # Environment overlays
    ├── sandbox/
    ├── dev/
    ├── staging/
    └── prod/
```

See [README.md](README.md) for complete documentation.
