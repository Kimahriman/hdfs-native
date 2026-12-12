use pyo3::exceptions::{PyException, PyIOError, PyPermissionError, PyValueError};
use pyo3::{PyErr, create_exception};
use yarn_native::YarnError as RustYarnError;

create_exception!(yarn_native.error, YarnError, PyException);
create_exception!(yarn_native.error, ApplicationNotFound, YarnError);
create_exception!(yarn_native.error, ApplicationMasterNotRegistered, YarnError);
create_exception!(yarn_native.error, OperationFailed, YarnError);
create_exception!(yarn_native.error, RPCError, YarnError);
create_exception!(yarn_native.error, FatalRPCError, YarnError);

pub(crate) fn to_python(error: RustYarnError) -> PyErr {
    let message = error.to_string();
    match error {
        RustYarnError::IOError(error) => PyIOError::new_err(error),
        RustYarnError::InvalidArgument(_) => PyValueError::new_err(message),
        RustYarnError::PermissionDenied(_) => PyPermissionError::new_err(message),
        RustYarnError::ApplicationNotFound(_) => ApplicationNotFound::new_err(message),
        RustYarnError::ApplicationMasterNotRegistered(_) => {
            ApplicationMasterNotRegistered::new_err(message)
        }
        RustYarnError::OperationFailed(_) => OperationFailed::new_err(message),
        RustYarnError::RPCError(_, _) => RPCError::new_err(message),
        RustYarnError::FatalRPCError(_, _) => FatalRPCError::new_err(message),
        _ => YarnError::new_err(message),
    }
}
