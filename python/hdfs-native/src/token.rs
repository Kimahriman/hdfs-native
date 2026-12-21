use std::path::PathBuf;

use hdfs_native::{Credentials, SerializedFormat, Token};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;

/// A Hadoop security token, such as an HDFS delegation token.
#[pyclass(
    frozen,
    from_py_object,
    name = "Token",
    module = "hdfs_native._internal"
)]
#[derive(Clone)]
pub(crate) struct PyToken(pub(crate) Token);

#[pymethods]
impl PyToken {
    /// Reconstruct a token from its Hadoop fields.
    ///
    /// Args:
    ///     identifier: Serialized token identifier.
    ///     password: Token password.
    ///     kind: Hadoop token kind.
    ///     service: Service the token authenticates to.
    #[new]
    fn new(identifier: &[u8], password: &[u8], kind: &str, service: &str) -> Self {
        Self(Token::new(
            identifier.to_vec(),
            password.to_vec(),
            kind,
            service,
        ))
    }

    /// Serialized identifier as bytes.
    #[getter]
    fn identifier<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, self.0.identifier())
    }

    /// Token password as bytes.
    #[getter]
    fn password<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, self.0.password())
    }

    /// Hadoop token kind.
    #[getter]
    fn kind(&self) -> &str {
        self.0.kind()
    }

    /// Service the token authenticates to.
    #[getter]
    fn service(&self) -> &str {
        self.0.service()
    }

    /// Alias in the credentials file, or an empty string if unset.
    #[getter]
    fn alias(&self) -> &str {
        self.0.alias()
    }

    /// Read tokens from a Hadoop credentials file in Writable or Protobuf format.
    ///
    /// Args:
    ///     path: Local path to the credentials file.
    ///
    /// Returns:
    ///     The tokens stored in the file.
    ///
    /// Raises:
    ///     OSError: If the file cannot be read or parsed.
    #[staticmethod]
    fn read_token_file(path: PathBuf, py: Python<'_>) -> PyResult<Vec<Self>> {
        let tokens = py.detach(|| Token::read_token_file(&path))?;
        Ok(tokens.into_iter().map(Self).collect())
    }

    /// Write tokens to a Hadoop credentials file, replacing any existing file.
    ///
    /// Use the resulting file with `HADOOP_TOKEN_FILE_LOCATION` to authenticate
    /// clients. Only tokens are written. On Unix the file is owner-only.
    ///
    /// Args:
    ///     path: Local path to write.
    ///     tokens: Tokens to store. Each token uses its alias or, if empty,
    ///         its service. The last token for each alias wins.
    ///     format: Either "writable" (Hadoop's default) or "protobuf".
    ///
    /// Raises:
    ///     ValueError: If the format is unsupported.
    ///     OSError: If the file cannot be written.
    #[staticmethod]
    #[pyo3(signature = (path, tokens, *, format="writable"))]
    fn write_token_file(
        path: PathBuf,
        tokens: Vec<Self>,
        format: &str,
        py: Python<'_>,
    ) -> PyResult<()> {
        let format = match format {
            "writable" => SerializedFormat::Writable,
            "protobuf" => SerializedFormat::Protobuf,
            _ => {
                return Err(PyValueError::new_err(
                    "format must be 'writable' or 'protobuf'",
                ));
            }
        };
        Ok(py.detach(move || {
            let mut credentials = Credentials::new();
            for Self(token) in tokens {
                let alias = if token.alias().is_empty() {
                    token.service()
                } else {
                    token.alias()
                };
                credentials.add_token(alias.to_owned(), token);
            }
            credentials.write_token_file(&path, format)
        })?)
    }
}
