use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct EventMetadata {
    pub correlation_id: String,
    pub causation_id: String,
}


#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Event {
    pub event_id: String,
    pub event: Value,
    pub category: String,
    pub event_type: String,
    pub metadata: EventMetadata,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct StoredEvent {
    #[serde(rename = "_id")]
    pub global_sequence: i64,
    pub event_id: String,
    pub stream_id: String,
    pub category: String,
    pub stream_version: i64,
    pub event_type: String,
    pub event: Value,
    pub metadata: EventMetadata,
    pub recorded_at: DateTime<Utc>,
}
