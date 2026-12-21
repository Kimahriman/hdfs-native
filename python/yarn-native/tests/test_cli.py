from unittest.mock import create_autospec

import pytest

from yarn_native import (
    ApplicationState,
    NodeState,
    SignalContainerCommand,
    YarnClient,
    cli,
)
from yarn_native.error import ApplicationNotFound

APP = "application_123_0001"
ATTEMPT = "appattempt_123_0001_000001"
CONTAINER = "container_e02_123_0001_01_000001"


@pytest.fixture
def client(monkeypatch):
    factory = create_autospec(YarnClient)
    monkeypatch.setattr(cli, "YarnClient", factory)
    return factory


def test_application_list(client, capsys):
    client.return_value.get_applications.return_value = []
    assert (
        cli.main(
            [
                "--config-dir",
                "/etc/hadoop",
                "app",
                "list",
                "--state",
                "running",
                "--state",
                "ACCEPTED",
                "--type",
                "SPARK",
                "--queue",
                "default",
                "--user",
                "alice",
                "--tag",
                "batch",
                "--limit",
                "3",
            ]
        )
        == 0
    )
    client.assert_called_once_with(config_dir="/etc/hadoop")
    client.return_value.get_applications.assert_called_once_with(
        states=[ApplicationState.RUNNING, ApplicationState.ACCEPTED],
        application_types=["SPARK"],
        queues=["default"],
        users=["alice"],
        tags=["batch"],
        limit=3,
    )
    assert "Application ID" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("args", "method", "expected"),
    [
        (
            ["application", "kill", APP, "--diagnostics", "finished"],
            "kill_application",
            (APP, "finished"),
        ),
        (
            ["app", "change-queue", APP, "batch"],
            "move_application_across_queues",
            (APP, "batch"),
        ),
        (
            ["app", "update-priority", APP, "12"],
            "update_application_priority",
            (APP, 12),
        ),
        (["appattempt", "list", APP], "get_application_attempts", (APP,)),
        (
            ["applicationattempt", "fail", ATTEMPT],
            "fail_application_attempt",
            (ATTEMPT,),
        ),
        (["container", "list", ATTEMPT], "get_containers", (ATTEMPT,)),
        (
            ["container", "signal", CONTAINER, "output_thread_dump"],
            "signal_container",
            (CONTAINER, SignalContainerCommand.OUTPUT_THREAD_DUMP),
        ),
        (["node", "list", "--state", "lost"], "get_nodes", ([NodeState.LOST],)),
    ],
)
def test_command_dispatch(client, capsys, args, method, expected):
    operation = getattr(client.return_value, method)
    operation.return_value = 7 if method == "update_application_priority" else []
    assert cli.main(args) == 0
    operation.assert_called_once_with(*expected)
    if method == "update_application_priority":
        assert capsys.readouterr().out.split() == ["Priority", "7"]


def test_unknown_node(client, capsys):
    client.return_value.get_nodes.return_value = []
    assert cli.main(["node", "status", "missing:123"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "Unknown node missing:123" in captured.err


def test_yarn_error(client, capsys):
    client.return_value.get_application_report.side_effect = ApplicationNotFound(APP)
    assert cli.main(["application", "status", APP]) == 1
    assert APP in capsys.readouterr().err
