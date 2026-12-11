# AGENTS.md

## Project Overview

This project provides native Hadoop, HDFS, and YARN clients for Rust and Python. The Cargo workspace separates Hadoop-wide foundations from the HDFS and YARN implementations, and the Python package is built with maturin.

## Repository Structure

- `rust/hadoop-native/`: Hadoop-wide Rust foundations, including configuration, security, protobuf, and RPC support. This crate has no HDFS-specific APIs.
- `rust/hdfs-native/`: Native Rust HDFS client, including NameNode, DataNode, encryption, and glob functionality. Depends on `hadoop-native`.
- `rust/yarn-native/`: Native Rust YARN client. `YarnClient` talks to the ResourceManager, with HA failover and typed `YarnError`s; configuration, RPC proxying and protobuf definitions are internal. Depends on `hadoop-native`.
- `python/`: Python bindings, CLI, and fsspec integration. Built with maturin.
- `docs/`: Documentation sources.
- `wheels/`: Pre-built Python wheel files for various platforms.

## Building and Development

### Rust
- Use `cargo build --workspace` to build all Rust components.
- Run Rust tests with `cargo test --workspace`, or scope them with `cargo test -p hadoop-native`, `cargo test -p hdfs-native`, or `cargo test -p yarn-native`.
- Run a single Rust test with `cargo test -p <crate> <testname>`.
- Run HDFS integration tests with `cargo test -p hdfs-native --features integration-test`. This requires Java and Maven to be installed.
- Run YARN integration tests with `cargo test -p yarn-native --features integration-test --test miniyarn`. This starts a local `MiniYARNCluster` and requires Java and Maven; Hadoop command-line binaries are not needed.
- On macOS with Homebrew Kerberos, export `DYLD_LIBRARY_PATH="$(brew --prefix krb5)/lib${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}"` before running integration tests. Homebrew's GSSAPI supports the credential stores exercised by the explicit keytab/cache tests.

#### Rust benchmarks
- Run the I/O benchmarks from the repository root. They start a MiniDFS cluster, so Java, Maven, and Hadoop's `hadoop` command must be available.
- Include the generated MiniDFS config directory in both `HADOOP_CONF_DIR` and at the beginning of `CLASSPATH`. The libhdfs comparison needs these configs to connect to MiniDFS:
  ```bash
  export HADOOP_CONF_DIR="$PWD/rust/target/test"
  export CLASSPATH="$PWD/rust/target/test:$(hadoop classpath)"
  ```
- Run the full I/O benchmark suite with `cargo bench -p hdfs-native --features benchmark --bench io`.
- Pass a Criterion filter after `--` to select a subset. For example, `cargo bench -p hdfs-native --features benchmark --bench io -- write` runs the `write` and `write-ec` groups.

### Python
- Use the Python venv at `python/.venv` for building and running tests.
- Build Python wheels with `maturin build` (see `python/README.md` for details). Include `-E devel` to install development tools.
- Run Python tests with `pytest` in the `python/` directory.
- Install Sphinx dependencies with `uv sync --group dev --group docs`, then build HTML docs with `python/.venv/bin/sphinx-build -b html python/docs/source python/docs/build/html`.
- Write public Python function and method docstrings in Google style. Include
  `Args`, `Returns`, and `Raises` sections when applicable. Sphinx Napoleon is
  enabled in `python/docs/source/conf.py` to parse Google-style docstrings.

## Agents and Automation

- Agents can automate builds, tests, and packaging for both Rust and Python.
- Use CI/CD to ensure code quality and cross-platform compatibility.
- Rust releases are independent: pushing `hadoop-v<version>` publishes `hadoop-native`, `hdfs-v<version>` publishes `hdfs-native`, and `yarn-v<version>` publishes `yarn-native`.
- An `hdfs-v<version>` tag also publishes the Python package. Its version must match `hdfs-native`.
- See `README.md` and `python/README.md` for more detailed instructions.

## Contribution Guidelines

- Follow code style and linting rules for Rust and Python.
- Write tests for new features and bug fixes.
- Document public APIs and major changes.

## Additional Resources

- [README.md](./README.md): Main project overview and usage.
- [python/README.md](./python/README.md): Python-specific instructions.
