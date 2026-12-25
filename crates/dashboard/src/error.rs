use std::fmt;

#[derive(Debug)]
pub enum DashboardError {
    UnknownProjection(String),
    Operation(anyhow::Error),
}

impl fmt::Display for DashboardError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownProjection(name) => {
                write!(
                    formatter,
                    "projection '{name}' is not registered with the daemon"
                )
            }
            Self::Operation(error) => write!(formatter, "dashboard operation failed: {error}"),
        }
    }
}

impl std::error::Error for DashboardError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::UnknownProjection(_) => None,
            Self::Operation(error) => Some(error.as_ref()),
        }
    }
}

impl From<anyhow::Error> for DashboardError {
    fn from(error: anyhow::Error) -> Self {
        Self::Operation(error)
    }
}
