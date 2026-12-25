use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct MongoStoreConfig {
    pub(crate) events: String,
    pub(crate) streams: String,
    pub(crate) counters: String,
    pub(crate) projections: String,
}

impl MongoStoreConfig {
    pub fn new(prefix: String) -> Self {
        let n = |name| format!("{prefix}{name}");
        Self {
            events: n("events"),
            streams: n("streams"),
            counters: n("counters"),
            projections: n("projections"),
        }
    }
}
