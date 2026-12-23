use crate::order::{Order, OrderEvent};
use eventsource_core::{Aggregate, Projection, ProjectionType, StoredEvent};
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize, Default)]
pub struct OrderProjection;

impl Projection for OrderProjection {
    type Model = Order;
    type Event = OrderEvent;

    fn name(&self) -> &str {
        "order"
    }

    fn key(&self, event: &StoredEvent) -> String {
        event.stream_id.to_string()
    }

    fn projection_type(&self) -> ProjectionType {
        ProjectionType::Asynchronous
    }

    fn apply(&self, model: &mut Order, event: &OrderEvent) -> anyhow::Result<()> {
        model.apply(event).map_err(|e| anyhow::anyhow!(e))
    }
}
