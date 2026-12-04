# Local Kubernetes deployment

The Kustomize bundle creates the `catalog` namespace with the API, relay, Kafka indexer, PostgreSQL primary, Redis, single-node Kafka and Elasticsearch, and an API HPA. It uses three persistent volume claims for PostgreSQL, Kafka, and Elasticsearch. Use a local cluster with a default StorageClass and room for the application, the backing services, and the Kubernetes system pods. The credentials in `02-secret.yaml` are local demo values. PostgreSQL and Redis use passwords. Kafka and Elasticsearch use internal plaintext endpoints.

## Build and select a cluster

Run these commands from the repository root. The existing Dockerfile builds the three app processes and the migration command into one non-root Linux image with `CGO_ENABLED=0`.

```powershell
docker build -t product-catalog:sis4 .
```

For Docker Desktop Kubernetes, create or start the cluster from the Kubernetes view, select its context and build into the Docker Desktop image store. Docker Desktop-managed kind uses the containerd image store. The Deployments use `IfNotPresent` for the local image. [Docker Desktop Kubernetes](https://docs.docker.com/desktop/use-desktop/kubernetes/).

```powershell
kubectl config use-context docker-desktop
kubectl get nodes
```

For standalone kind on Windows with Docker Desktop, the config maps the API's NodePort to loopback on the host.

```powershell
kind create cluster --name sis4 --config deployments/k8s/kind-local.yaml
kind load docker-image product-catalog:sis4 --name sis4
kubectl config use-context kind-sis4
```

For minikube, start it with the Docker driver, load the image using `minikube image load product-catalog:sis4`, and select the minikube context.

## Install Metrics Server if needed

Check `kubectl get apiservice v1beta1.metrics.k8s.io` first. If the Metrics API is missing, install the pinned release below on Kubernetes 1.31 or later. On minikube, `minikube addons enable metrics-server` is also available. [Metrics Server compatibility and requirements](https://github.com/kubernetes-sigs/metrics-server).

```powershell
kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/download/v0.8.1/components.yaml
kubectl -n kube-system rollout status deployment/metrics-server --timeout=120s
kubectl get apiservice v1beta1.metrics.k8s.io
```

If Metrics Server logs report a kubelet certificate verification error on this disposable local cluster, apply the repository patch once. It disables verification of the kubelet serving certificate for Metrics Server. Clusters with trusted kubelet certificates can use the upstream configuration.

```powershell
kubectl -n kube-system logs deployment/metrics-server --tail=30
kubectl -n kube-system patch deployment metrics-server --type=json --patch-file deployments/k8s/metrics-server-local.yaml
kubectl -n kube-system rollout status deployment/metrics-server --timeout=120s
```

## Apply and verify

```powershell
kubectl cluster-info
kubectl get storageclass
kubectl kustomize deployments/k8s
kubectl apply --dry-run=client -k deployments/k8s
kubectl apply -k deployments/k8s
kubectl -n catalog wait --for=condition=complete job/kafka-topics --timeout=300s
kubectl -n catalog rollout status deployment/api --timeout=300s
kubectl -n catalog rollout status deployment/relay --timeout=300s
kubectl -n catalog rollout status deployment/kafka-indexer --timeout=300s
kubectl -n catalog get pods,pvc,svc
kubectl -n catalog top pods
kubectl -n catalog get hpa -w
```

The API and relay each run `catalogctl migrate` as an init container. PostgreSQL serializes concurrent migrations with the existing advisory lock, so new pods wait for their schema before serving. The topic Job creates six product partitions and three DLQ partitions. The API, relay and indexer run their existing HTTP probes. On termination, Kubernetes withdraws the API endpoint while the five-second `preStop` delay gives routing changes time to propagate. The existing Go shutdown then drains active requests for up to nine seconds at the default request timeout, inside the 30-second grace period. [Kubernetes pod termination flow](https://kubernetes.io/docs/concepts/workloads/pods/pod-lifecycle/#pod-termination-flow).

| Cluster | API address for Windows |
|---|---|
| Docker Desktop | Use `http://localhost:8080` once `kubectl -n catalog get svc api` shows a local LoadBalancer address. |
| Standalone kind with the supplied config | `http://127.0.0.1:30080` through the mapped NodePort. |
| minikube | Run `minikube tunnel` in another terminal and use the LoadBalancer address from `kubectl -n catalog get svc api` on port 8080. |

Verify `/healthz`, `/readyz`, and `/v1/categories` on that address. For a quick connectivity check, `kubectl -n catalog port-forward svc/api 18080:8080` selects one pod. Use the LoadBalancer or NodePort path for an HPA load test so traffic can reach multiple replicas. A new catalog has an empty product table. Create fixtures or seed a separate load-test dataset before using product lookups.

The HPA starts with one replica so the experiment can compare the same deployment before and after scaling. It can scale to four replicas. The 60% CPU target is **60 millicores per pod** on average against a 100m request. Scale-down waits for a 120-second stabilization window and removes at most one pod per minute. Each API pod opens at most 12 PostgreSQL connections, so four API replicas and one relay have a combined configured maximum of 60. One API surge pod brings that maximum to 72 against the primary's 120-connection setting. These resources are local starting settings. CPU utilization can stay low when latency is dominated by PostgreSQL or another dependency. [Kubernetes HPA](https://kubernetes.io/docs/concepts/workloads/autoscaling/horizontal-pod-autoscale/).

## Verified locally

The image build and both Kubernetes dry runs passed on Windows. The Docker Desktop kind cluster ran Kubernetes v1.36.1. All seven Deployments became available, all three volume claims bound, and the Kafka topic Job completed. The Windows LoadBalancer returned HTTP 200 for health, readiness, category listing, and search. During a rolling restart the category route returned HTTP 200 on all 13 smoke requests. The previous endpoint was observed terminating with readiness false.

Metrics Server v0.8.1 required the local TLS patch because the kubelet certificate lacked an IP SAN. After the patch, `kubectl top pods` worked and the HPA reported `1%/60%` at idle with one replica. The subsequent [SIS #4 load test](SIS4-REPORT.md#kubernetes-hpa) verified scale-out from one to four replicas on Docker Desktop. The standalone kind and minikube procedures are provided for reproduction.

## Cleanup

Delete the namespace only when its local PostgreSQL, Kafka, and Elasticsearch data can be discarded. The provisioner's reclaim policy controls deletion of the underlying storage.

```powershell
kubectl delete namespace catalog
```

For a standalone kind cluster created solely for this lab, `kind delete cluster --name sis4` removes the cluster and its add-ons. Metrics Server is a cluster-wide add-on and can serve other namespaces on a shared local cluster.
