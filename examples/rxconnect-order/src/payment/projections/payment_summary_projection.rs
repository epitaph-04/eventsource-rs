use crate::payment::{PaymentEvent, PaymentStatus};
use eventsource_core::{Projection, ProjectionType, StoredEvent};
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize, Default)]
pub struct PaymentSummary {
    pub payment_id: String,
    pub order_id: String,
    pub amount: f32,
    pub received_amount: Option<f32>,
    pub status: PaymentStatus,
    pub requested_by: String,
}

#[derive(Debug, Serialize, Deserialize, Default)]
pub struct PaymentSummaryProjection;

impl Projection for PaymentSummaryProjection {
    type Model = PaymentSummary;
    type Event = PaymentEvent;

    fn name(&self) -> &str {
        "payment"
    }

    fn key(&self, event: &StoredEvent) -> String {
        event.stream_id.clone()
    }

    fn projection_type(&self) -> ProjectionType {
        ProjectionType::Asynchronous
    }

    fn apply(&self, model: &mut PaymentSummary, event: &PaymentEvent) -> anyhow::Result<()> {
        match event {
            PaymentEvent::PaymentRequested {
                payment_id,
                order_id,
                amount,
                requested_by,
                ..
            } => {
                model.payment_id = payment_id.clone();
                model.order_id = order_id.clone();
                model.amount = *amount;
                model.requested_by = requested_by.clone();
                model.status = PaymentStatus::Pending;
            }
            PaymentEvent::PaymentReceived { amount, .. } => {
                model.received_amount = Some(*amount);
                model.status = PaymentStatus::Paid;
            }
            PaymentEvent::PaymentRejected { .. } => model.status = PaymentStatus::Rejected,
        }
        Ok(())
    }
}
