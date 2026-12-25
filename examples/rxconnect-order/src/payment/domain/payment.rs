use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize, Debug, Default, PartialEq, Eq)]
pub enum PaymentStatus {
    #[default]
    Pending,
    Paid,
    Rejected,
}

#[derive(Clone, Serialize, Deserialize, Debug, Default)]
pub struct Payment {
    #[serde(rename = "paymentId")]
    pub payment_id: String,
    #[serde(rename = "orderId")]
    pub order_id: String,
    pub amount: f32,
    #[serde(rename = "requestedBy")]
    pub requested_by: String,
    #[serde(rename = "requestedAt")]
    pub requested_at: Option<DateTime<Utc>>,
    #[serde(rename = "receivedAmount")]
    pub received_amount: Option<f32>,
    #[serde(rename = "receivedAt")]
    pub received_at: Option<DateTime<Utc>>,
    pub status: PaymentStatus,
}

#[derive(Clone, Serialize, Deserialize, Debug)]
#[serde(tag = "type", content = "data")]
pub enum PaymentEvent {
    PaymentRequested {
        payment_id: String,
        order_id: String,
        amount: f32,
        requested_by: String,
        requested_at: DateTime<Utc>,
    },
    PaymentReceived {
        #[serde(default)]
        amount: f32,
        received_at: DateTime<Utc>,
    },
    PaymentRejected {
        reason: String,
        rejected_at: DateTime<Utc>,
    },
}
