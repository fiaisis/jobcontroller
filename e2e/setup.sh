#!/usr/bin/env bash
set -euo pipefail

docker build -f container/job_creator.Dockerfile -t jobcontroller-e2e-creator:ci .
docker build -f container/job_watcher.Dockerfile -t jobcontroller-e2e-watcher:ci .
docker build -t jobcontroller-e2e-runner:ci e2e
kind load docker-image --name jobcontroller-e2e \
    jobcontroller-e2e-creator:ci jobcontroller-e2e-watcher:ci jobcontroller-e2e-runner:ci

kubectl apply -k e2e --context kind-jobcontroller-e2e
for deployment in rabbitmq fia-api jobcreator; do
    kubectl rollout status "deployment/${deployment}" --timeout=180s \
        --namespace jobcontroller-e2e --context kind-jobcontroller-e2e
done
