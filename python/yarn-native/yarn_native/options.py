from dataclasses import dataclass, field

from ._internal import Resource


@dataclass
class ContainerLaunchContext:
    """Describe how YARN should start an ApplicationMaster container.

    Attributes:
        commands: Shell commands for the container. YARN expands ``<LOG_DIR>``
            to the container's log directory.
        environment: Environment variables for the container.
    """

    commands: list[str] = field(default_factory=list)
    environment: dict[str, str] = field(default_factory=dict)


@dataclass
class ApplicationSubmissionContext:
    """Describe an application to submit to the ResourceManager.

    Attributes:
        application_id: Hadoop application ID reserved by ``create_application``.
        name: Application name shown by the ResourceManager.
        queue: Scheduler queue.
        application_type: Application type reported to YARN.
        priority: Requested application priority.
        tags: Application tags.
        am_container: Launch settings for a managed ApplicationMaster.
        am_resource: Memory and CPU requested for the ApplicationMaster.
        unmanaged_am: Whether the caller launches the ApplicationMaster.
        max_app_attempts: Maximum attempts. Defaults to the cluster setting.
        keep_containers_across_application_attempts: Keep containers when the
            ApplicationMaster is retried.
        node_label_expression: Node label expression for the application.
    """

    application_id: str
    name: str
    queue: str = "default"
    application_type: str = "YARN"
    priority: int | None = None
    tags: list[str] = field(default_factory=list)
    am_container: ContainerLaunchContext = field(default_factory=ContainerLaunchContext)
    am_resource: Resource = field(default_factory=lambda: Resource(1024, 1))
    unmanaged_am: bool = False
    max_app_attempts: int | None = None
    keep_containers_across_application_attempts: bool = False
    node_label_expression: str | None = None
