use crate::order::{OrderEvent, OrderItem, OrderStatus};
use eventsource_core::{Projection, ProjectionType, StoredEvent};
use serde::{Deserialize, Serialize};
use std::fmt::Debug;

#[derive(Debug, Serialize, Deserialize, Default)]
pub struct OrderSummary {
    pub order_number: String,
    pub order_total: f32,
    pub order_discount: f32,
    pub order_items_count: i16,
    #[serde(default)]
    pub items: Vec<OrderItem>,
    #[serde(default)]
    pub pending_additions: Vec<OrderItem>,
    #[serde(default)]
    pub pending_removals: Vec<OrderItem>,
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
                model.order_number = order_number.to_owned();
                model.status = OrderStatus::Created;
                model.items = items.clone();
                model.order_total = total(&model.items);
                model.order_discount = 0.0;
                model.order_items_count = items.len() as i16;
                model.paid_amount = 0.0;
                model.due_amount = model.order_total;
                model.created_by = created_by.to_owned();
            }
            OrderEvent::OrderApproved => model.status = OrderStatus::Approved,
            OrderEvent::OrderRejected { .. } => model.status = OrderStatus::Rejected,
            OrderEvent::ChangeRequested {
                added_items,
                removed_items,
                ..
            } => {
                model.pending_additions = added_items.clone();
                model.pending_removals = removed_items.clone();
                model.status = OrderStatus::ChangeRequested;
            }
            OrderEvent::ChangeRequestApproved { .. } => {
                model.status = OrderStatus::ChangeRequestApproved;
                for item in &model.pending_removals {
                    if let Some(index) = model
                        .items
                        .iter()
                        .position(|current| current.product_id == item.product_id)
                    {
                        model.items.remove(index);
                    }
                }
                model.items.extend(model.pending_additions.drain(..));
                model.pending_removals.clear();
                model.order_total = total(&model.items);
                model.due_amount = (model.order_total - model.paid_amount).max(0.0);
                model.order_items_count = model.items.len() as i16;
            }
            OrderEvent::PaymentReceived { amount, .. } => {
                model.paid_amount += amount;
                model.due_amount = (model.due_amount - *amount).max(0.0);
            }
            OrderEvent::ChangeRequestRejected { .. } => {
                model.pending_additions.clear();
                model.pending_removals.clear();
                model.status = OrderStatus::ChangeRequestRejected;
            }
            OrderEvent::Invoiced { .. } => model.status = OrderStatus::Invoiced,
            OrderEvent::SentForDelivery { .. } => model.status = OrderStatus::SentForDelivery,
            OrderEvent::ReadyToReceive => model.status = OrderStatus::ReadyToReceive,
            OrderEvent::Received { .. } => model.status = OrderStatus::Received,
            OrderEvent::PaymentRequested { .. } => model.status = OrderStatus::PaymentDue,
            OrderEvent::PaymentRejected { .. } => model.status = OrderStatus::PaymentDue,
            OrderEvent::Paid => model.status = OrderStatus::Paid,
            OrderEvent::Completed => model.status = OrderStatus::Completed,
        }
        Ok(())
    }
}

fn total(items: &[OrderItem]) -> f32 {
    items
        .iter()
        .map(|item| match item.packet_quantity {
            Some(quantity) => item.price * quantity as f32,
            None => item.price * item.quantity.unwrap_or_default() as f32,
        })
        .sum()
}
