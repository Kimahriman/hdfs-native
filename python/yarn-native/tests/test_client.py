from pathlib import Path
from uuid import uuid4

import pytest

from yarn_native import (
    ApplicationState,
    ApplicationSubmissionContext,
    NodeState,
    Resource,
    Token,
    YarnClient,
)
from yarn_native.cli import main
from yarn_native.error import ApplicationNotFound, YarnError


@pytest.fixture
def client(tmp_path: Path) -> YarnClient:
    return YarnClient(
        config={"yarn.resourcemanager.address": "127.0.0.1:8032"},
        config_dir=str(tmp_path),
    )


def test_configuration_overrides(tmp_path: Path):
    (tmp_path / "yarn-site.xml").write_text(
        "<configuration><property><name>yarn.resourcemanager.ha.enabled</name>"
        "<value>true</value></property></configuration>",
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="ha.rm-ids"):
        YarnClient(config_dir=str(tmp_path))

    YarnClient(
        config={
            "yarn.resourcemanager.address": "127.0.0.1:8032",
            "yarn.resourcemanager.ha.enabled": "false",
        },
        config_dir=str(tmp_path),
    )


def test_invalid_ids(client: YarnClient):
    with pytest.raises(ValueError, match="invalid application ID"):
        client.get_application_report("invalid")
    with pytest.raises(ValueError, match="invalid application ID"):
        client.submit_application(ApplicationSubmissionContext("invalid", "example"))
    with pytest.raises(ValueError, match="invalid application attempt ID"):
        client.get_containers("invalid")
    with pytest.raises(ValueError, match="invalid container ID"):
        client.get_container_report("invalid")


def test_delegation_token_checks_service(client: YarnClient):
    token = Token(
        b"\x00identifier", b"\xffpassword", "RM_DELEGATION_TOKEN", "127.0.0.1:8033"
    )
    assert token.identifier == b"\x00identifier"
    assert token.password == b"\xffpassword"
    with pytest.raises(ValueError, match="ResourceManager of this cluster"):
        client.renew_delegation_token(token)
    with pytest.raises(ValueError, match="ResourceManager of this cluster"):
        client.cancel_delegation_token(token)


def test_application_lifecycle(miniyarn: str, tmp_path: Path, capsys):
    (tmp_path / "yarn-site.xml").write_text(
        f"<configuration><property><name>yarn.resourcemanager.address</name>"
        f"<value>{miniyarn}</value></property></configuration>",
        encoding="utf-8",
    )
    cli_config = ["--config-dir", str(tmp_path)]
    client = YarnClient(
        config={
            "yarn.resourcemanager.connect.max-wait.ms": "5000",
            "yarn.client.application-client-protocol.poll-timeout-ms": "15000",
        },
        config_dir=str(tmp_path),
    )
    assert client.get_cluster_metrics().num_node_managers >= 1
    assert any(
        node.state == NodeState.RUNNING
        for node in client.get_nodes([NodeState.RUNNING])
    )
    assert client.get_queue_info("default").queue_name == "default"
    assert main([*cli_config, "cluster", "metrics"]) == 0
    assert "Total NodeManagers" in capsys.readouterr().out
    assert main([*cli_config, "queue", "status", "default"]) == 0
    assert "Capacity" in capsys.readouterr().out
    assert main([*cli_config, "node", "status", client.get_nodes()[0].node_id]) == 0
    assert "Health report" in capsys.readouterr().out

    application = client.create_application()
    assert isinstance(application.maximum_resource_capability, Resource)
    assert application.maximum_resource_capability.memory_mb > 0

    app_id = application.application_id
    tag = f"python-yarn-{uuid4().hex}"
    context = ApplicationSubmissionContext(
        app_id, "python-yarn-test", tags=[tag], unmanaged_am=True
    )
    assert client.submit_application(context) == app_id
    try:
        report = client.get_application_report(app_id)
        assert report.application_id == app_id
        assert report.name == context.name
        assert report.tags == [tag]
        assert report.unmanaged
        assert isinstance(report.state, ApplicationState)
        assert app_id in {entry.application_id for entry in client.get_applications()}
        reports = client.get_applications(
            states=(report.state,),
            application_types=[report.application_type],
            queues=[report.queue],
            users=[report.user],
            tags=[tag],
            limit=1,
        )
        assert [report.application_id for report in reports] == [app_id]
        assert client.get_applications(tags=[f"{tag}-missing"]) == []
        assert main([*cli_config, "app", "status", app_id]) == 0
        assert context.name in capsys.readouterr().out
        assert main([*cli_config, "app", "list", "--tag", tag]) == 0
        assert app_id in capsys.readouterr().out
        assert main([*cli_config, "appattempt", "list", app_id]) == 0
        assert "Attempt ID" in capsys.readouterr().out

        with pytest.raises(ApplicationNotFound) as error:
            client.get_application_report("application_1_999999")
        assert isinstance(error.value, YarnError)
    finally:
        client.kill_application(app_id, "Python binding test finished")
