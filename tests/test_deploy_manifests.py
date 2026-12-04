"""Deployment manifest checks for the S3-KB-CONTROL network boundary.

The lifecycle RPCs rely on gRPC metadata identity only (no mTLS). The formal
deployment entry therefore must ship and reference a NetworkPolicy that limits
kb-service ingress to ani-system governance. These checks fail if the
NetworkPolicy template is missing, its selector/ports drift from the
Deployment, or the README stops recording the mandatory precondition.
"""
from __future__ import annotations

import os
import re

import pytest

_SERVICE_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
_DEPLOY = os.path.join(_SERVICE_ROOT, "deploy", "kubernetes")
_POLICY = os.path.join(_DEPLOY, "kb-networkpolicy.yaml.template")
_MAIN = os.path.join(_DEPLOY, "kb.yaml.template")
_README = os.path.join(_DEPLOY, "README.md")


def _read(path: str) -> str:
    with open(path, encoding="utf-8") as fh:
        return fh.read()


def _without_comments(text: str) -> str:
    return "\n".join(
        line for line in text.splitlines() if not line.lstrip().startswith("#")
    )


def test_networkpolicy_template_exists_and_matches_kb_pod():
    assert os.path.isfile(_POLICY), f"missing NetworkPolicy template: {_POLICY}"
    text = _read(_POLICY)
    body = _without_comments(text)
    assert "kind: NetworkPolicy" in body
    assert "namespace: ani-platform" in body
    assert "policyTypes:" in body
    assert "- Ingress" in body
    # Selector must match the kb-service Deployment pod label.
    assert re.search(
        r"podSelector:\s*\n\s*matchLabels:\s*\n\s*app:\s*kb-service", body
    )
    # gRPC only from governance pods in ani-system.
    assert "kubernetes.io/metadata.name: ani-system" in body
    assert "app.kubernetes.io/name: ani-governance" in body
    assert "port: 50053" in body
    # HTTP (health/metrics) only from ani-system, no other ingress.
    assert "port: 8002" in body
    # No tenant namespace is allowed by any rule (comments may mention it).
    assert "tenant-" not in body


def test_deployment_pod_label_and_ports_align_with_networkpolicy():
    main = _read(_MAIN)
    # Deployment template pod label (spec.template.metadata.labels) and
    # container ports must be the ones the policy selects.
    assert re.search(
        r"template:\s*\n\s*metadata:\s*\n\s*labels:\s*\n\s*app:\s*kb-service",
        main,
    )
    assert "containerPort: 50053" in main
    assert "containerPort: 8002" in main
    assert "namespace: ani-platform" in main

    policy = _without_comments(_read(_POLICY))
    assert "app: kb-service" in policy
    assert "port: 50053" in policy
    assert "port: 8002" in policy


def test_readme_references_policy_and_verification_requirement():
    readme = _read(_README)
    assert "kb-networkpolicy.yaml.template" in readme
    assert "S3-KB-CONTROL lifecycle 网络强制前提" in readme
    assert "不得启用 KB lifecycle" in readme
    assert "tenant-*" in readme
    assert "nc -vz" in readme
    assert "ani-system" in readme
    assert "ani-governance" in readme
    # The apply example must actually apply the policy, not only link it.
    assert "apply -f .work/deploy/kb-networkpolicy.yaml" in readme


def test_main_manifest_points_to_required_networkpolicy():
    main = _read(_MAIN)
    assert "kb-networkpolicy.yaml.template" in main
    assert "未部署" in main
    assert "不得启用" in main


def test_networkpolicy_yaml_structure_if_parser_available():
    yaml = pytest.importorskip("yaml")
    documents = [
        doc
        for doc in yaml.safe_load_all(_read(_POLICY))
        if isinstance(doc, dict)
    ]
    assert len(documents) == 1
    policy = documents[0]
    assert policy["kind"] == "NetworkPolicy"
    assert policy["metadata"]["name"] == "kb-service"
    assert policy["metadata"]["namespace"] == "ani-platform"
    spec = policy["spec"]
    assert spec["podSelector"]["matchLabels"] == {"app": "kb-service"}
    assert spec["policyTypes"] == ["Ingress"]
    rules = spec["ingress"]
    assert len(rules) == 2
    grpc_rule, http_rule = rules
    assert grpc_rule["ports"] == [{"protocol": "TCP", "port": 50053}]
    assert grpc_rule["from"][0]["namespaceSelector"]["matchLabels"] == {
        "kubernetes.io/metadata.name": "ani-system"
    }
    assert grpc_rule["from"][0]["podSelector"]["matchLabels"] == {
        "app.kubernetes.io/name": "ani-governance"
    }
    assert http_rule["ports"] == [{"protocol": "TCP", "port": 8002}]
    assert "podSelector" not in http_rule["from"][0]
