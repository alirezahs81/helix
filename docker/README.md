# docker/

Deployment assets. The Dockerfile and docker-compose.yml live at the
repository root; this directory holds environment-specific compose
overrides.

Example production override (`docker/prod.override.yml`):

```yaml
services:
  api:
    environment:
      HELIX_ENVIRONMENT: prod
      HELIX_LOG_FORMAT: json
      HELIX_OTEL_ENABLED: "true"
      HELIX_OTEL_ENDPOINT: http://otel-collector:4318/v1/traces
    deploy:
      replicas: 2
```

Usage:

```bash
docker-compose -f docker-compose.yml -f docker/prod.override.yml up -d
```
