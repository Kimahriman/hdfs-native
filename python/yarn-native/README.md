# yarn-native

Synchronous Python bindings for the native Apache Hadoop YARN client.

## Build and install

From this directory, build a wheel with maturin and install it in your Python
environment.

```sh
maturin build --release
```

Maturin prints the wheel's path. Install it with `pip install /path/to/wheel.whl`.
For a development install in an active virtual environment, run
`maturin develop`.

## Usage

```python
from yarn_native import ApplicationState, YarnClient

client = YarnClient(config={"yarn.resourcemanager.address": "rm.example.com:8032"})
for report in client.get_applications(states=[ApplicationState.RUNNING]):
    print(report.application_id, report.name)
```

`YarnClient()` uses the Hadoop configuration found through `HADOOP_CONF_DIR` or
`HADOOP_HOME`. Use `config_dir` to select a configuration directory and `config`
to override settings, including ResourceManager HA settings. For explicit
Kerberos credentials, pass `kerberos_principal` and optionally
`kerberos_keytab` or `kerberos_cache`. A keytab or cache requires a principal.
Kerberos authentication uses the system GSSAPI Kerberos library.

Client methods block until their RPCs complete and release Python's GIL while
waiting. IDs are Hadoop-formatted strings such as
`application_1700000000000_0042`. Catch specific server errors such as
`ApplicationNotFound` from `yarn_native.error`.

## Command-line interface

The package installs `yarnn`. It uses the same Hadoop configuration discovery as
`YarnClient`. To select a configuration directory, put `--config-dir DIR` before
the command group. Use `yarnn --help` or `yarnn app list --help` for usage.

| Command | Usage after `yarnn` |
| --- | --- |
| `application` or `app` | `list [--state STATE] [--type TYPE] [--queue QUEUE] [--user USER] [--tag TAG] [--limit N]`, `status APP_ID`, `kill APP_ID [--diagnostics MESSAGE]`, `change-queue APP_ID QUEUE`, `update-priority APP_ID PRIORITY` |
| `applicationattempt` or `appattempt` | `list APP_ID`, `status ATTEMPT_ID`, `fail ATTEMPT_ID` |
| `container` | `list ATTEMPT_ID`, `status CONTAINER_ID`, `signal CONTAINER_ID SIGNAL` |
| `node` | `list [--state STATE]`, `status HOST:PORT` |
| `queue` | `status QUEUE` |
| `cluster` | `metrics` |

List filters can be repeated, for example `yarnn app list --state RUNNING
--state ACCEPTED`. Container signals are `OUTPUT_THREAD_DUMP`,
`GRACEFUL_SHUTDOWN`, and `FORCEFUL_SHUTDOWN`.

## Tests

From the repository root, install the package and its test dependencies into
the shared uv environment.

```sh
uv sync --locked --package yarn-native
cd python/yarn-native
uv run --no-sync pytest
```

The application lifecycle test starts and stops a local MiniYARN cluster.
It requires Java and Maven on your PATH.
