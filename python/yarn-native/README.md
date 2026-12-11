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
