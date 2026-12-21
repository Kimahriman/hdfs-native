"""Command-line interface for the native YARN client."""

import argparse
import os
import sys
from collections.abc import Callable, Iterable, Sequence

from . import ApplicationState, NodeState, SignalContainerCommand, YarnClient
from .error import YarnError


def _value(value: object) -> str:
    return "-" if value is None or value == "" else str(value)


def _enum_name(value: object) -> str:
    return str(value).rsplit(".", 1)[-1]


def _enum_names(enum: type) -> list[str]:
    return [name for name in vars(enum) if name.isupper()]


def _table(headers: Sequence[str], rows: Iterable[Sequence[object]]) -> None:
    lines: list[Sequence[str]] = [headers]
    lines.extend([" ".join(_value(cell).split()) for cell in row] for row in rows)
    widths = [max(map(len, column)) for column in zip(*lines, strict=True)]
    for row in lines:
        print("  ".join(cell.ljust(width) for cell, width in zip(row, widths)).rstrip())


def _fields(*fields: tuple[str, object]) -> None:
    width = max(len(label) for label, _ in fields)
    for label, value in fields:
        print(f"{label:<{width}}  {_value(value)}")


def _application_list(client: YarnClient, args: argparse.Namespace) -> None:
    reports = client.get_applications(
        states=[getattr(ApplicationState, name) for name in args.state],
        application_types=args.type,
        queues=args.queue,
        users=args.user,
        tags=args.tag,
        limit=args.limit,
    )
    _table(
        ("Application ID", "Name", "Type", "User", "Queue", "State", "Final status"),
        (
            (
                app.application_id,
                app.name,
                app.application_type,
                app.user,
                app.queue,
                _enum_name(app.state),
                _enum_name(app.final_status),
            )
            for app in reports
        ),
    )


def _application_status(client: YarnClient, args: argparse.Namespace) -> None:
    report = client.get_application_report(args.application_id)
    _fields(
        ("Application ID", report.application_id),
        ("Name", report.name),
        ("Type", report.application_type),
        ("User", report.user),
        ("Queue", report.queue),
        ("Priority", report.priority),
        ("State", _enum_name(report.state)),
        ("Final status", _enum_name(report.final_status)),
        ("Progress", f"{report.progress:.1%}"),
        ("Current attempt", report.current_attempt_id),
        ("Tracking URL", report.tracking_url),
        ("Diagnostics", report.diagnostics),
    )


def _application_kill(client: YarnClient, args: argparse.Namespace) -> None:
    client.kill_application(args.application_id, args.diagnostics)


def _application_change_queue(client: YarnClient, args: argparse.Namespace) -> None:
    client.move_application_across_queues(args.application_id, args.queue)


def _application_update_priority(client: YarnClient, args: argparse.Namespace) -> None:
    priority = client.update_application_priority(args.application_id, args.priority)
    _fields(("Priority", priority))


def _attempt_list(client: YarnClient, args: argparse.Namespace) -> None:
    _table(
        ("Attempt ID", "State", "AM container", "Tracking URL"),
        (
            (
                app.attempt_id,
                _enum_name(app.state),
                app.am_container_id,
                app.tracking_url,
            )
            for app in client.get_application_attempts(args.application_id)
        ),
    )


def _attempt_status(client: YarnClient, args: argparse.Namespace) -> None:
    report = client.get_application_attempt_report(args.attempt_id)
    _fields(
        ("Attempt ID", report.attempt_id),
        ("State", _enum_name(report.state)),
        ("AM container", report.am_container_id),
        ("Host", report.host),
        ("RPC port", report.rpc_port),
        ("Tracking URL", report.tracking_url),
        ("Diagnostics", report.diagnostics),
    )


def _attempt_fail(client: YarnClient, args: argparse.Namespace) -> None:
    client.fail_application_attempt(args.attempt_id)


def _container_list(client: YarnClient, args: argparse.Namespace) -> None:
    _table(
        ("Container ID", "Node", "State", "Log URL"),
        (
            (
                report.container_id,
                report.node_id,
                _enum_name(report.state),
                report.log_url,
            )
            for report in client.get_containers(args.attempt_id)
        ),
    )


def _container_status(client: YarnClient, args: argparse.Namespace) -> None:
    report = client.get_container_report(args.container_id)
    _fields(
        ("Container ID", report.container_id),
        ("Node", report.node_id),
        ("State", _enum_name(report.state)),
        ("Exit status", report.exit_status),
        ("Memory (MiB)", report.resource.memory_mb),
        ("vCores", report.resource.vcores),
        ("Log URL", report.log_url),
        ("Diagnostics", report.diagnostics),
    )


def _container_signal(client: YarnClient, args: argparse.Namespace) -> None:
    client.signal_container(
        args.container_id, getattr(SignalContainerCommand, args.signal)
    )


def _node_list(client: YarnClient, args: argparse.Namespace) -> None:
    states = [getattr(NodeState, name) for name in args.state]
    _table(
        ("Node ID", "State", "HTTP address", "Containers"),
        (
            (
                report.node_id,
                _enum_name(report.state),
                report.http_address,
                report.num_containers,
            )
            for report in client.get_nodes(states)
        ),
    )


def _node_status(client: YarnClient, args: argparse.Namespace) -> None:
    report = next(
        (node for node in client.get_nodes() if node.node_id == args.node_id), None
    )
    if report is None:
        raise ValueError(f"Unknown node {args.node_id}")

    _fields(
        ("Node ID", report.node_id),
        ("State", _enum_name(report.state)),
        ("HTTP address", report.http_address),
        ("Rack", report.rack_name),
        ("Containers", report.num_containers),
        ("Used memory (MiB)", report.used.memory_mb),
        ("Total memory (MiB)", report.capability.memory_mb),
        ("Used vCores", report.used.vcores),
        ("Total vCores", report.capability.vcores),
        ("Labels", ", ".join(report.node_labels)),
        ("Health report", report.health_report),
    )


def _queue_status(client: YarnClient, args: argparse.Namespace) -> None:
    queue = client.get_queue_info(args.queue)
    _fields(
        ("Queue", queue.queue_path or queue.queue_name),
        ("State", _enum_name(queue.state)),
        ("Capacity", f"{queue.capacity:.1%}"),
        ("Maximum capacity", f"{queue.maximum_capacity:.1%}"),
        ("Current capacity", f"{queue.current_capacity:.1%}"),
        ("Child queues", ", ".join(child.queue_name for child in queue.child_queues)),
    )


def _cluster_metrics(client: YarnClient, args: argparse.Namespace) -> None:
    metrics = client.get_cluster_metrics()
    _fields(
        ("Total NodeManagers", metrics.num_node_managers),
        ("Active", metrics.num_active_node_managers),
        ("Decommissioning", metrics.num_decommissioning_node_managers),
        ("Decommissioned", metrics.num_decommissioned_node_managers),
        ("Lost", metrics.num_lost_node_managers),
        ("Unhealthy", metrics.num_unhealthy_node_managers),
        ("Rebooted", metrics.num_rebooted_node_managers),
        ("Shut down", metrics.num_shutdown_node_managers),
    )


def _command(
    group: "argparse._SubParsersAction[argparse.ArgumentParser]",
    name: str,
    help_text: str,
    handler: Callable[[YarnClient, argparse.Namespace], None],
    *arguments: tuple[str, str],
) -> argparse.ArgumentParser:
    command = group.add_parser(name, help=help_text, description=help_text)
    for dest, metavar in arguments:
        command.add_argument(dest, metavar=metavar)
    command.set_defaults(handler=handler)
    return command


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Interact with Apache Hadoop YARN.")
    parser.add_argument(
        "--config-dir", metavar="DIR", help="Hadoop configuration directory"
    )
    commands = parser.add_subparsers(required=True)

    apps = commands.add_parser(
        "application", aliases=["app"], help="Manage applications"
    )
    app_commands = apps.add_subparsers(required=True)
    app_id = ("application_id", "APP_ID")
    listing = _command(app_commands, "list", "List applications", _application_list)
    listing.add_argument(
        "--state",
        action="append",
        default=[],
        type=str.upper,
        choices=_enum_names(ApplicationState),
        help="Filter by state (repeatable)",
    )
    for option in ("type", "queue", "user", "tag"):
        listing.add_argument(
            f"--{option}", action="append", help=f"Filter by {option} (repeatable)"
        )
    listing.add_argument("--limit", type=int, help="Maximum number of applications")
    _command(
        app_commands,
        "status",
        "Show an application report",
        _application_status,
        app_id,
    )
    kill = _command(
        app_commands, "kill", "Kill an application", _application_kill, app_id
    )
    kill.add_argument("--diagnostics", help="Reason to record for the kill")
    _command(
        app_commands,
        "change-queue",
        "Move an application to a queue",
        _application_change_queue,
        app_id,
        ("queue", "QUEUE"),
    )
    priority = _command(
        app_commands,
        "update-priority",
        "Set an application priority",
        _application_update_priority,
        app_id,
    )
    priority.add_argument("priority", type=int, metavar="PRIORITY")

    attempts = commands.add_parser(
        "applicationattempt", aliases=["appattempt"], help="Manage application attempts"
    )
    attempt_commands = attempts.add_subparsers(required=True)
    attempt_id = ("attempt_id", "ATTEMPT_ID")
    _command(
        attempt_commands, "list", "List application attempts", _attempt_list, app_id
    )
    _command(
        attempt_commands,
        "status",
        "Show an attempt report",
        _attempt_status,
        attempt_id,
    )
    _command(
        attempt_commands,
        "fail",
        "Fail an application attempt",
        _attempt_fail,
        attempt_id,
    )

    containers = commands.add_parser("container", help="Manage containers")
    container_commands = containers.add_subparsers(required=True)
    container_id = ("container_id", "CONTAINER_ID")
    _command(
        container_commands,
        "list",
        "List containers for an attempt",
        _container_list,
        attempt_id,
    )
    _command(
        container_commands,
        "status",
        "Show a container report",
        _container_status,
        container_id,
    )
    signal = _command(
        container_commands,
        "signal",
        "Signal a container",
        _container_signal,
        container_id,
    )
    signal.add_argument(
        "signal", type=str.upper, choices=_enum_names(SignalContainerCommand)
    )

    nodes = commands.add_parser("node", help="Inspect NodeManagers")
    node_commands = nodes.add_subparsers(required=True)
    node_list = _command(node_commands, "list", "List NodeManagers", _node_list)
    node_list.add_argument(
        "--state",
        action="append",
        default=[],
        type=str.upper,
        choices=_enum_names(NodeState),
        help="Filter by state (repeatable)",
    )
    _command(
        node_commands,
        "status",
        "Show a NodeManager report",
        _node_status,
        ("node_id", "HOST:PORT"),
    )

    queues = commands.add_parser("queue", help="Inspect scheduler queues")
    _command(
        queues.add_subparsers(required=True),
        "status",
        "Show queue capacity and state",
        _queue_status,
        ("queue", "QUEUE"),
    )
    cluster = commands.add_parser("cluster", help="Inspect the YARN cluster")
    _command(
        cluster.add_subparsers(required=True),
        "metrics",
        "Show NodeManager counts",
        _cluster_metrics,
    )

    return parser


def main(in_args: Sequence[str] | None = None) -> int:
    """Run the YARN command-line interface.

    Args:
        in_args: Command-line arguments. Defaults to the process arguments.

    Returns:
        The process exit status.

    Raises:
        SystemExit: If argument parsing exits after displaying help or an error.
    """
    parser = _parser()
    args = parser.parse_args(in_args)
    try:
        args.handler(YarnClient(config_dir=args.config_dir), args)
        sys.stdout.flush()
    except BrokenPipeError:
        # Avoid a second error when Python flushes stdout at shutdown.
        with open(os.devnull, "wb") as devnull:
            os.dup2(devnull.fileno(), sys.stdout.fileno())
    except (YarnError, OSError, ValueError, OverflowError) as error:
        print(f"{parser.prog}: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
