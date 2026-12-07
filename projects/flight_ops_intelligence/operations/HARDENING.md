# Infrastructure Ownership, Topology and Security

## Definitive ownership

| Resource | Primary owner | Terraform | Ansible | Runtime/application |
|---|---|---|---|---|
| vSphere VMs | Terraform | Create/update/import | — | — |
| Existing vSphere network/datastore/template | Platform administrator | Data lookup only | — | — |
| Host OS, packages, users, firewall | Ansible | — | Configure | — |
| kubeadm foundation | Ansible | Host placement only | Configure | Kubernetes is optional foundation |
| Release directories/config references | Ansible | — | Create/template | — |
| Compose networks/containers/volumes | Container runtime | — | Invoke reviewed release | Compose definitions |
| Kafka topics | Bootstrap application | — | — | Kafka bootstrap/config |
| MinIO bucket | Lakehouse initializer | — | Secret reference only | `flight-minio-init` |
| Iceberg namespace/tables | Lakehouse initializer | — | — | schema provisioning code |
| Trino catalog/access configuration | Release artifact | — | Deploy artifact | Trino config and SQL |
| FastAPI/dashboard | Release artifact/runtime | — | Select immutable release | Container runtime |
| Grafana dashboards/Prometheus alerts | Release artifact | — | Deploy artifact | Provisioned files |
| Runtime secrets | External secret owner | No values | Vault references | Environment injection |
| Backups | Backup operator | State backup | Schedule/permissions | MinIO/config exports |
| Terraform state | Infrastructure administrator | Read/write | — | Protected external backend or restricted local state |

Terraform does not invoke Ansible. Ansible does not create VMs. Application
initializers do not create hosts. This prevents dual ownership.

## Supported topology

The implemented application topology is a **single-host Docker Compose learning
deployment**. It is not highly available. Terraform and kubeadm can create a
three-node Kubernetes foundation, but this repository does not contain
Kubernetes manifests/operators for the flight application; calling that path a
multi-host application deployment would be inaccurate.

Recommended single-host development minimum:

- 8 CPU cores, 32 GB RAM, 250 GB SSD, 1 GbE;
- Ubuntu 22.04/24.04, synchronized UTC, Docker Engine with Compose v2;
- `/srv/global-flight-interceptor` on monitored persistent storage;
- separate backup target outside the host.

No sizing change is presented as evidence-based capacity tuning: Iteration 11
could not run the full platform baseline.

## Network and ports

| Port | Bind/exposure | Consumer | Purpose |
|---:|---|---|---|
| 15173 | configurable external edge | Users | Dashboard/reverse proxy |
| 18000 | loopback | Admin testing | FastAPI; dashboard uses internal proxy |
| 18080 | loopback | Admin testing | Trino |
| 19092 | loopback | Local producer/testing | Kafka |
| 19000/19001 | loopback | Administrator | MinIO API/console |
| 18181 | loopback | Administrator | Iceberg REST |
| 13000/19090 | loopback | Management tunnel | Grafana/Prometheus |
| 18090 | loopback | Load environment | Mock weather |
| 22/443 | trusted management/user CIDRs | Admin/users | SSH and production TLS edge |

The Compose network is a single trusted host boundary. It is segmentation by
host binding, not cryptographic isolation. Kafka, MinIO, Trino, Iceberg, Flink
and observability administration must not be routed from untrusted networks.

## Identities and practical limits

- Producer: raw-topic publish only in the intended ACL model.
- Flink: required consume/publish topics, checkpoint/savepoint and target-table
  writes.
- Trino admin: view creation; `flight_api`: governed-view reads only.
- Dashboard: no credential, same-origin FastAPI access only.
- Backup operator: read warehouse/config and write backup destination.
- `flight` host user: non-login owner for platform directories.

Redpanda and single-node MinIO currently lack fully applied per-service
authentication/authorization. Trino trusts supplied usernames inside the
restricted network. These are significant remaining controls, not complete IAM.

## Applied security controls

- Version-pinned images/dependencies; custom containers run non-root.
- API/dashboard resource and PID bounds, capability drop and
  `no-new-privileges`.
- Internal administrative ports bind to loopback.
- Dashboard CSP, frame denial, request bounds, CORS and parameterized SQL.
- MinIO anonymous access disabled.
- Secrets ignored by Git, templated from Ansible Vault with `no_log`, and
  rejected when mandatory production values are absent.
- Container JSON log size/rotation limits on hardened edge services.
- Optional UFW role is explicit, CIDR-scoped and disabled until reviewed.
- TLS private-key patterns are ignored; certificate procedure is documented.

Remaining: internal HTTP, no external IdP, incomplete Kafka/MinIO ACLs, no image
scanner/SBOM tool established, single-host failure domain and self-managed CA.
