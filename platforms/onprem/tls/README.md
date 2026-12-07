# TLS material

No private key belongs in Git. For production-oriented deployment, issue the
dashboard/reverse-proxy certificate from the organization's internal CA, place
the certificate and key on the host with root ownership and mode `0640`, and
mount them read-only through an environment-specific Compose override.

Development currently uses HTTP on an isolated network. Service-to-service
traffic stays on the Compose network but is not encrypted. Multi-host
deployment requires TLS for Dashboard→FastAPI, Trino, Kafka, MinIO and the
Iceberg REST endpoint before those links cross an untrusted network.

Record owner, SANs, serial, issuer, issue/expiry dates and rotation ticket in the
secret manager. Rotate at 2/3 certificate lifetime and test the replacement
with a parallel reverse-proxy instance before switching.
