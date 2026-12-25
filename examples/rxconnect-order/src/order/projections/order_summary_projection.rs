use crate::order::{OrderEvent, OrderStatus};
use eventsource_core::{Projection, ProjectionType, StoredEvent};
use serde::{Deserialize, Serialize};
use std::fmt::Debug;

#[derive(Debug, Serialize, Deserialize, Default)]
pub struct OrderSummary {
    pub order_number: String,
    pub order_total: f32,
    pub order_discount: f32,
    pub order_items_count: i16,
    pub status: OrderStatus,
    pub paid_amount: f32,
    pub due_amount: f32,
    pub created_by: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct OrderSummaryProjection;

impl Projection for OrderSummaryProjection {
    type Model = OrderSummary;
    type Event = OrderEvent;

    fn name(&self) -> &str {
        "orderSummary"
    }

    fn key(&self, event: &StoredEvent) -> String {
        event.stream_id.to_string()
    }

    fn projection_type(&self) -> ProjectionType {
        ProjectionType::Asynchronous
    }

    fn apply(&self, model: &mut OrderSummary, event: &OrderEvent) -> anyhow::Result<()> {
        match event {
            OrderEvent::OrderPlaced {
                order_number,
                items,
                created_by,
                ..
            } => {
                let total_amount = items
                    .iter()
                    .map(|i| match i.packet_quantity {
                        Some(v) => i.price * v as f32,
                        _ => i.price * i.quantity.map_or(0.0, |q| q as f32),
                    })
                    .sum();
                model.order_number = order_number.to_owned();
                model.status = OrderStatus::Created;
                model.order_total = total_amount;
                model.order_discount = 0.0;
                model.order_items_count = items.len() as i16;
                model.paid_amount = 0.0;
                model.due_amount = total_amount;
                model.created_by = created_by.to_owned();
            }
            OrderEvent::OrderApproved => model.status = OrderStatus::Approved,
            OrderEvent::OrderRejected { .. } => model.status = OrderStatus::Rejected,
            OrderEvent::ChangeRequested { .. } => model.status = OrderStatus::ChangeRequested,
            OrderEvent::ChangeRequestApproved { .. } => {
                model.status = OrderStatus::ChangeRequestApproved
            }
            OrderEvent::ChangeRequestRejected { .. } => {
                model.status = OrderStatus::ChangeRequestRejected
            }
            OrderEvent::Invoiced { .. } => model.status = OrderStatus::Invoiced,
            OrderEvent::SentForDelivery { .. } => model.status = OrderStatus::SentForDelivery,
            OrderEvent::ReadyToReceive => model.status = OrderStatus::ReadyToReceive,
            OrderEvent::Received { .. } => model.status = OrderStatus::Received,
            OrderEvent::PaymentRequested { .. } => model.status = OrderStatus::PaymentDue,
            OrderEvent::PaymentReceived { amount, .. } => {
                model.paid_amount += amount;
                model.due_amount -= amount;
            }
            OrderEvent::Paid => model.status = OrderStatus::Paid,
            OrderEvent::Completed => model.status = OrderStatus::Completed,
        }
        Ok(())
    }
}
