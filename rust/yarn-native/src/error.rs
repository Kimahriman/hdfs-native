use std::io;

use prost::DecodeError;
use thiserror::Error;

const ACCESS_CONTROL_EXCEPTION: &str = "org.apache.hadoop.security.AccessControlException";
const APPLICATION_NOT_FOUND_EXCEPTION: &str =
    "org.apache.hadoop.yarn.exceptions.ApplicationNotFoundException";
const APPLICATION_ATTEMPT_NOT_FOUND_EXCEPTION: &str =
    "org.apache.hadoop.yarn.exceptions.ApplicationAttemptNotFoundException";
const YARN_EXCEPTION: &str = "org.apache.hadoop.yarn.exceptions.YarnException";
const APPLICATION_MASTER_NOT_REGISTERED_EXCEPTION: &str =
    "org.apache.hadoop.yarn.exceptions.ApplicationMasterNotRegisteredException";

/// Errors returned by YARN clients.
///
/// Exceptions that callers commonly recover from have their own variants, so callers don't need
/// to match on Java exception class names. Any other exception the server raised is returned as
/// [`YarnError::RPCError`] with its class name and message.
#[derive(Error, Debug)]
#[non_exhaustive]
pub enum YarnError {
    #[error("IO error occurred while communicating with YARN: {0}")]
    IOError(#[from] io::Error),
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    #[error("operation failed: {0}")]
    OperationFailed(String),
    /// The application or application attempt is not known to the ResourceManager.
    #[error("application not found: {0}")]
    ApplicationNotFound(String),
    /// The ApplicationMaster called the ResourceManager without being registered, for example
    /// after a ResourceManager restart or failover. The ApplicationMaster should register again.
    #[error("application master not registered: {0}")]
    ApplicationMasterNotRegistered(String),
    #[error("permission denied: {0}")]
    PermissionDenied(String),
    #[error("internal error, this shouldn't happen: {0}")]
    InternalError(String),
    #[error("failed to decode RPC response: {0}")]
    InvalidRPCResponse(#[from] DecodeError),
    /// An exception the server raised for a call, as its Java class name and message.
    #[error("RPC error: {0} {1}")]
    RPCError(String, String),
    /// An exception after which the server closed the connection, as its Java class name and
    /// message.
    #[error("fatal RPC error: {0} {1}")]
    FatalRPCError(String, String),
    #[error("SASL error: {0}")]
    SASLError(String),
    #[error("GSSAPI error: {0:?} {1} {2}")]
    GSSAPIError(hadoop_native::security::gssapi::GssMajorCodes, u32, String),
    #[error("No valid SASL mechanism found")]
    NoSASLMechanism,
    #[error("XML parse error: {0}")]
    XmlParseError(#[from] roxmltree::Error),
    /// Any other error from the shared Hadoop foundations.
    #[error(transparent)]
    HadoopError(hadoop_native::HadoopError),
}

pub type Result<T> = std::result::Result<T, YarnError>;

impl YarnError {
    /// Converts an exception the server raised for a call into its dedicated variant, or
    /// [`YarnError::RPCError`] when it has none.
    pub(crate) fn from_rpc_exception(exception: String, message: String) -> Self {
        let (exception, message) = unwrap_yarn_exception(exception, message);
        match exception.as_str() {
            APPLICATION_NOT_FOUND_EXCEPTION | APPLICATION_ATTEMPT_NOT_FOUND_EXCEPTION => {
                Self::ApplicationNotFound(message)
            }
            APPLICATION_MASTER_NOT_REGISTERED_EXCEPTION => {
                Self::ApplicationMasterNotRegistered(message)
            }
            ACCESS_CONTROL_EXCEPTION => Self::PermissionDenied(message),
            _ => Self::RPCError(exception, message),
        }
    }
}

impl From<hadoop_native::HadoopError> for YarnError {
    fn from(error: hadoop_native::HadoopError) -> Self {
        use hadoop_native::HadoopError;

        match error {
            HadoopError::IOError(error) => Self::IOError(error),
            HadoopError::InvalidArgument(message) => Self::InvalidArgument(message),
            HadoopError::InvalidRPCResponse(error) => Self::InvalidRPCResponse(error),
            HadoopError::RPCError(class, message) => Self::RPCError(class, message),
            HadoopError::FatalRPCError(class, message) => Self::FatalRPCError(class, message),
            HadoopError::SASLError(message) => Self::SASLError(message),
            HadoopError::GSSAPIError(major, minor, message) => {
                Self::GSSAPIError(major, minor, message)
            }
            HadoopError::NoSASLMechanism => Self::NoSASLMechanism,
            HadoopError::OperationFailed(message) => Self::OperationFailed(message),
            HadoopError::XmlParseError(error) => Self::XmlParseError(error),
            error => Self::HadoopError(error),
        }
    }
}

/// Hadoop's `RPCUtil.getRemoteException` wraps a cause in a `YarnException` whose message is the
/// cause's `toString()`, as `org.example.SomeException: message`. The wire then carries the
/// wrapper's class, so the cause is recovered from the message, where it is the leading class.
fn unwrap_yarn_exception(exception: String, message: String) -> (String, String) {
    if exception != YARN_EXCEPTION {
        return (exception, message);
    }
    let (cause, rest) = match message.split_once(':') {
        Some((cause, rest)) => (cause.trim(), rest.trim()),
        None => (message.trim(), ""),
    };
    if cause.starts_with("org.apache.hadoop.") && cause.ends_with("Exception") {
        (cause.to_owned(), rest.to_owned())
    } else {
        (exception, message)
    }
}

#[cfg(test)]
mod tests {
    use super::YarnError;

    #[test]
    fn known_exceptions_have_their_own_variants() {
        let error = |class: &str| YarnError::from_rpc_exception(class.to_owned(), "msg".to_owned());

        assert!(matches!(
            error(super::APPLICATION_NOT_FOUND_EXCEPTION),
            YarnError::ApplicationNotFound(message) if message == "msg"
        ));
        assert!(matches!(
            error(super::APPLICATION_ATTEMPT_NOT_FOUND_EXCEPTION),
            YarnError::ApplicationNotFound(_)
        ));
        assert!(matches!(
            error(super::APPLICATION_MASTER_NOT_REGISTERED_EXCEPTION),
            YarnError::ApplicationMasterNotRegistered(_)
        ));
        assert!(matches!(
            error(super::ACCESS_CONTROL_EXCEPTION),
            YarnError::PermissionDenied(_)
        ));
    }

    #[test]
    fn wrapped_causes_are_mapped() {
        // An ACL denial on a kill comes wrapped in a YarnException
        let error = YarnError::from_rpc_exception(
            "org.apache.hadoop.yarn.exceptions.YarnException".to_owned(),
            "org.apache.hadoop.security.AccessControlException: User bob cannot kill".to_owned(),
        );
        assert!(
            matches!(&error, YarnError::PermissionDenied(message) if message == "User bob cannot kill"),
            "{error:?}"
        );

        // A wrapper without a known cause stays a YarnException
        let error = YarnError::from_rpc_exception(
            "org.apache.hadoop.yarn.exceptions.YarnException".to_owned(),
            "something else: failed".to_owned(),
        );
        assert!(matches!(error, YarnError::RPCError(class, _) if class.ends_with("YarnException")));
    }

    #[test]
    fn other_exceptions_keep_their_class_name() {
        let error =
            YarnError::from_rpc_exception("java.io.IOException".to_owned(), "failed".to_owned());

        assert!(matches!(
            error,
            YarnError::RPCError(class, message)
                if class == "java.io.IOException" && message == "failed"
        ));
    }

    #[test]
    fn hadoop_errors_convert_to_matching_variants() {
        use hadoop_native::HadoopError;

        assert!(matches!(
            YarnError::from(HadoopError::NoSASLMechanism),
            YarnError::NoSASLMechanism
        ));
        assert!(matches!(
            YarnError::from(HadoopError::RPCError("class".to_owned(), "msg".to_owned())),
            YarnError::RPCError(..)
        ));
        assert!(matches!(
            YarnError::from(HadoopError::InvalidPath("/x".to_owned())),
            YarnError::HadoopError(HadoopError::InvalidPath(_))
        ));
    }
}
