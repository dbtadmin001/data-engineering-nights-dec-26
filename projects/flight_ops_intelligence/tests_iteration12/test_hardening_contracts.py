from pathlib import Path


ROOT = Path(__file__).parents[3]
COMPOSE = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
OPERATIONS = ROOT / "projects/flight_ops_intelligence/operations"


def test_administrative_ports_are_loopback_and_dashboard_is_the_edge():
    for port in ("19092", "19000", "19001", "18181", "18080", "18000", "18090", "19090", "13000"):
        assert f'127.0.0.1:{port}:' in COMPOSE
    assert "${FLIGHT_DASHBOARD_BIND_ADDRESS:-127.0.0.1}:15173:8080" in COMPOSE


def test_edge_containers_have_resource_and_privilege_bounds():
    assert COMPOSE.count('security_opt: ["no-new-privileges:true"]') >= 3
    assert COMPOSE.count('cap_drop: ["ALL"]') >= 3
    assert "mem_limit:" in COMPOSE
    assert "pids_limit:" in COMPOSE


def test_final_operational_package_is_explicit_about_evidence_gaps():
    expected = {"HARDENING.md", "DEPLOYMENT.md", "BACKUP_RECOVERY.md", "FINAL_ASSESSMENT.md"}
    assert expected <= {path.name for path in OPERATIONS.iterdir()}
    assessment = (OPERATIONS / "FINAL_ASSESSMENT.md").read_text(encoding="utf-8")
    assert "not “production ready”" in assessment
    assert "full chain not executed" in assessment


def test_secret_template_references_vault_and_never_contains_values():
    template = (
        ROOT / "platforms/onprem/ansible/playbooks/roles/flight-platform/templates/flight.env.j2"
    ).read_text(encoding="utf-8")
    assert "vault_minio_secret_key" in template
    assert "vault_opensky_client_secret" in template
    assert "change-me" not in template
