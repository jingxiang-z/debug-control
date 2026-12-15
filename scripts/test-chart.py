#!/usr/bin/env python3
"""Check deployment contracts without requiring a Kubernetes cluster."""
import json
import os
from pathlib import Path
import subprocess
import unittest

import yaml

ROOT = Path(__file__).resolve().parents[1]
HELM = os.environ.get("HELM", "helm")


def render(*args, release="sreplane", namespace="sreplane-system"):
    result = subprocess.run(
        [HELM, "template", release, str(ROOT / "charts/sreplane"),
         "--namespace", namespace, "--include-crds",
         "-f", str(ROOT / "charts/sreplane/ci/test-values.yaml"), *args],
        text=True, capture_output=True, check=True,
    )
    return [doc for doc in yaml.safe_load_all(result.stdout) if doc]


def one(docs, kind, name=None):
    matches = [doc for doc in docs if doc["kind"] == kind
               and (name is None or doc["metadata"]["name"] == name)]
    if len(matches) != 1:
        raise AssertionError(f"Expected one {kind} {name}, found {len(matches)}")
    return matches[0]


class ChartTest(unittest.TestCase):
    def test_default_server_has_no_database_or_operator_grant(self):
        docs = render()
        deployment = one(docs, "Deployment")
        spec = deployment["spec"]
        self.assertEqual(spec["replicas"], 1)
        self.assertEqual(spec["strategy"]["type"], "Recreate")
        pod = spec["template"]["spec"]
        self.assertIn("initContainers", pod)
        app = pod["containers"][0]
        self.assertIn("-audit-dsn=$(SREPLANE_AUDIT_DSN)", app["args"])
        self.assertEqual(app["resources"]["requests"]["memory"], "128Mi")
        self.assertNotIn(":dev", app["image"])
        self.assertEqual(pod["securityContext"]["runAsNonRoot"], True)
        self.assertFalse(any(doc["kind"] == "StatefulSet" for doc in docs))
        self.assertEqual(len([d for d in docs if d["kind"] == "ClusterRoleBinding"]), 1)
        one(docs, "CustomResourceDefinition", "machines.sreplane.io")
        self.assertEqual(one(docs, "Service", "sreplane")["spec"]["type"], "ClusterIP")

    def test_inventory_http_service_stays_internal(self):
        docs = render("--set", "service.type=NodePort,httpService.port=9080")
        app = one(docs, "Deployment")["spec"]["template"]["spec"]["containers"][0]
        self.assertIn("-http-listen=:8080", app["args"])
        self.assertIn({"name": "http", "containerPort": 8080}, app["ports"])
        http = one(docs, "Service", "sreplane-http")["spec"]
        grpc = one(docs, "Service", "sreplane")["spec"]
        self.assertEqual(http["type"], "ClusterIP")
        self.assertEqual(http["selector"], grpc["selector"])
        self.assertEqual(http["ports"], [{"name": "http", "port": 9080, "targetPort": "http"}])
        self.assertEqual([p["name"] for p in grpc["ports"]], ["grpc"])

    def test_dev_database_migrations_and_operator_identity(self):
        docs = render("-f", str(ROOT / "dev/server-values.yaml"))
        pod = one(docs, "Deployment")["spec"]["template"]["spec"]
        init = pod["initContainers"][0]
        app = pod["containers"][0]
        self.assertEqual(init["env"], app["env"])
        secret = app["env"][0]["valueFrom"]["secretKeyRef"]
        self.assertEqual(secret, {"name": "sreplane-audit", "key": "dsn"})
        self.assertIn("-audit-dsn=$(SREPLANE_AUDIT_DSN)", app["args"])
        stateful = one(docs, "StatefulSet")
        self.assertEqual(stateful["spec"]["template"]["spec"]["securityContext"]["runAsNonRoot"], True)
        self.assertEqual(stateful["spec"]["volumeClaimTemplates"][0]["spec"]["accessModes"],
                         ["ReadWriteOnce"])
        postgres = stateful["spec"]["template"]["spec"]["containers"][0]
        password = next(e for e in postgres["env"] if e["name"] == "POSTGRES_PASSWORD")
        self.assertEqual(password["valueFrom"]["secretKeyRef"]["name"], secret["name"])
        self.assertEqual(one(docs, "Service", "sreplane")["spec"]["ports"][0]["nodePort"], 30443)
        self.assertFalse(one(docs, "ServiceAccount", "sreplane-admin")["automountServiceAccountToken"])
        binding = one(docs, "ClusterRoleBinding", "sreplane-system-sreplane-admin")
        self.assertEqual(binding["subjects"][0]["name"], "sreplane-admin")
        self.assertEqual(binding["roleRef"]["name"], "sreplane-system-sreplane-admin")
        data = one(docs, "ConfigMap")["data"]
        migration = data["migrate.sql"]
        sources = sorted((ROOT / "charts/sreplane/files/migrations").glob("*.sql"))
        self.assertTrue(sources, "The chart must include the audit schema migration")
        self.assertEqual({name for name in data if name != "migrate.sql"},
                         {source.name for source in sources})
        positions = [migration.index(source.name) for source in sources]
        self.assertEqual(positions, sorted(positions))
        self.assertIn("pg_advisory_xact_lock", migration)
        self.assertIn("\\gset", migration)
        self.assertNotIn("\\\\", migration)
        for source in sources:
            self.assertEqual(data[source.name].strip(), source.read_text().strip())

    def test_external_database_needs_no_bundled_postgres(self):
        docs = render("--set", "audit.enabled=true,audit.existingSecret=external")
        self.assertFalse(any(doc["kind"] == "StatefulSet" for doc in docs))
        self.assertIn("initContainers", one(docs, "Deployment")["spec"]["template"]["spec"])
        docs = render("--set", "audit.enabled=true,audit.existingSecret=external,audit.migrations.enabled=false")
        self.assertNotIn("initContainers", one(docs, "Deployment")["spec"]["template"]["spec"])

    def test_bundled_database_and_admin_with_production_values(self):
        docs = render("--set", "postgresql.enabled=true,admin.createServiceAccount=true")
        postgres = one(docs, "StatefulSet")
        self.assertEqual(postgres["spec"]["volumeClaimTemplates"][0]["spec"]["resources"]["requests"]["storage"], "10Gi")
        binding = one(docs, "ClusterRoleBinding", "sreplane-system-sreplane-admin")
        self.assertEqual(binding["subjects"][0]["name"], "sreplane-admin")
        self.assertEqual(one(docs, "Service", "sreplane")["spec"]["type"], "ClusterIP")

    def test_rendered_operator_roles_use_tested_definitions(self):
        docs = render()
        for role in ("viewer", "operator", "admin"):
            expected = yaml.safe_load((ROOT / f"charts/sreplane/files/rbac/{role}.yaml").read_text())
            actual = one(docs, "ClusterRole", f"sreplane-system-sreplane-{role}")
            self.assertCountEqual(actual["rules"], expected["rules"])

    def test_nondefault_release_wires_service_account_and_role_names(self):
        docs = render("--set", "admin.createServiceAccount=true", release="other", namespace="sandbox")
        sa = one(docs, "Deployment")["spec"]["template"]["spec"]["serviceAccountName"]
        one(docs, "ServiceAccount", sa)
        for binding in (d for d in docs if d["kind"] == "ClusterRoleBinding"):
            one(docs, "ClusterRole", binding["roleRef"]["name"])
            subject = binding["subjects"][0]
            one(docs, "ServiceAccount", subject["name"])
            self.assertEqual(subject["namespace"], "sandbox")

    def test_invalid_audit_configuration_is_rejected(self):
        for settings in ("audit.existingSecret=", "image.repository=", "image.tag=",
                         "postgresql.enabled=true,audit.enabled=false",
                         "admin.subjects[0].kind=ServiceAccount,admin.subjects[0].name=ops",
                         "admin.subjects[0].kind=Invalid,admin.subjects[0].name=ops"):
            with self.assertRaises(subprocess.CalledProcessError):
                render("--set", settings)

    def test_admin_can_bind_existing_users_groups_and_service_accounts(self):
        subjects = [
            {"kind": "User", "name": "alice", "apiGroup": "rbac.authorization.k8s.io"},
            {"kind": "Group", "name": "sre-admins", "apiGroup": "rbac.authorization.k8s.io"},
            {"kind": "ServiceAccount", "name": "automation", "namespace": "ops"},
        ]
        docs = render("--set-json", "admin.subjects=" + json.dumps(subjects))
        binding = one(docs, "ClusterRoleBinding", "sreplane-system-sreplane-admin")
        self.assertEqual(binding["subjects"], subjects)
        self.assertEqual(binding["roleRef"]["name"], "sreplane-system-sreplane-admin")
        self.assertEqual(len([d for d in docs if d["kind"] == "ServiceAccount"]), 1)

    def test_audit_can_be_explicitly_disabled(self):
        docs = render("--set", "audit.enabled=false")
        pod = one(docs, "Deployment")["spec"]["template"]["spec"]
        self.assertNotIn("initContainers", pod)
        self.assertIn("-audit-dsn=", pod["containers"][0]["args"])
        self.assertFalse(any(d["kind"] == "ConfigMap" for d in docs))

    def test_compose_agents_have_unique_identities_and_state(self):
        compose = yaml.safe_load((ROOT / "dev/compose.yaml").read_text())
        self.assertEqual(len(compose["services"]), 3)
        ids, volumes = set(), set()
        for agent in compose["services"].values():
            self.assertEqual(agent["network_mode"], "host")
            self.assertNotIn("privileged", agent)
            command = agent["command"]
            machine = next(arg.split("=", 1)[1] for arg in command if arg.startswith("-machine-id="))
            self.assertRegex(machine, r"^[a-f0-9]{32}$")
            ids.add(machine)
            volumes.add(next(v for v in agent["volumes"] if v.endswith(":/var/lib/sred")))
        self.assertEqual(len(ids), 3)
        self.assertEqual(len(volumes), 3)
        kind = yaml.safe_load((ROOT / "dev/kind.yaml").read_text())
        mapping = kind["nodes"][0]["extraPortMappings"][0]
        self.assertEqual(mapping["listenAddress"], "127.0.0.1")
        for agent in compose["services"].values():
            self.assertIn(f'-control-plane=127.0.0.1:{mapping["hostPort"]}', agent["command"])
        service = one(render("-f", str(ROOT / "dev/server-values.yaml")), "Service", "sreplane")
        self.assertEqual(service["spec"]["ports"][0]["nodePort"], mapping["containerPort"])


if __name__ == "__main__":
    unittest.main()
