use crate::error::OrderError;
use crate::order::domain::order::{
    ChangeRequest, ChangeRequestStatus, DeliveryStatus, Order, OrderDelivery, OrderEvent,
    OrderItem, OrderStatus, PaymentRecord, PaymentStatus, SupplierType,
};
use chrono::{DateTime, Utc};
use eventsource_core::{Aggregate, Error, EventAggregate};

impl Aggregate for Order {
    type Event = OrderEvent;
    type Error = OrderError;

    fn apply(&mut self, event: &Self::Event) -> Result<(), OrderError> {
        match event {
            OrderEvent::OrderPlaced {
                order_number,
                supplier_id,
                supplier_type,
                customer_id,
                created_by,
                items,
            } => {
                self.order_number = order_number.to_owned();
                self.supplier_id = supplier_id.to_owned();
                self.supplier_type = supplier_type.to_owned();
                self.customer_id = customer_id.to_owned();
                self.created_by = created_by.to_owned();
                self.items = items.to_owned();

                let total_amount = order_total(items);

                self.total_amount = total_amount;
                self.due_amount = total_amount;
                self.paid_amount = 0f32;
                self.total_discount = 0f32;
                self.status = OrderStatus::Created;
                self.change_request = None;
            }
            OrderEvent::OrderApproved => self.status = OrderStatus::Approved,
            OrderEvent::OrderRejected {
                rejected_by,
                rejected_at,
                rejection_reason,
            } => {
                self.status = OrderStatus::Rejected;
                self.rejection_reason = Some(rejection_reason.to_owned());
                self.rejected_at = Some(rejected_at.to_owned());
                self.rejected_by = Some(rejected_by.to_owned());
            }
            OrderEvent::ChangeRequested {
                added_items,
                removed_items,
                requested_by,
                requested_at,
            } => {
                self.change_request = Some(ChangeRequest {
                    add_items: added_items.to_owned(),
                    remove_items: removed_items.to_owned(),
                    performed_by: requested_by.clone(),
                    performed_at: requested_at.to_owned(),
                    status: ChangeRequestStatus::Pending,
                });
                self.status = OrderStatus::ChangeRequested;
            }
            OrderEvent::ChangeRequestApproved {
                approved_by,
                approved_at,
            } => {
                if let Some(change_request) = &mut self.change_request {
                    if !matches!(change_request.status, ChangeRequestStatus::Pending) {
                        return Err(OrderError::NoPendingChangeRequest);
                    }
                    for item in &change_request.remove_items {
                        if let Some(index) = self
                            .items
                            .iter()
                            .position(|value| item.product_id == value.product_id)
                        {
                            self.items.remove(index);
                        }
                    }

                    for item in &change_request.add_items {
                        self.items.push(item.to_owned());
                    }
                    change_request.performed_by = approved_by.to_owned();
                    change_request.performed_at = approved_at.to_owned();
                    change_request.status = ChangeRequestStatus::Approved;

                    self.total_amount = order_total(&self.items);
                    self.due_amount = (self.total_amount - self.paid_amount).max(0.0);
                    self.status = OrderStatus::ChangeRequestApproved;
                } else {
                    return Err(OrderError::NoPendingChangeRequest);
                }
            }
            OrderEvent::ChangeRequestRejected {
                rejected_by,
                rejected_at,
            } => {
                if let Some(change_request) = &mut self.change_request {
                    if !matches!(change_request.status, ChangeRequestStatus::Pending) {
                        return Err(OrderError::NoPendingChangeRequest);
                    }
                    change_request.status = ChangeRequestStatus::Rejected;
                    change_request.performed_by = rejected_by.to_owned();
                    change_request.performed_at = rejected_at.to_owned();

                    self.status = OrderStatus::ChangeRequestRejected;
                } else {
                    return Err(OrderError::NoPendingChangeRequest);
                }
            }
            OrderEvent::Invoiced { .. } => self.status = OrderStatus::Invoiced,
            OrderEvent::SentForDelivery {
                delivered_by,
                delivery_date,
            } => {
                self.status = OrderStatus::SentForDelivery;
                self.delivery_info = Some(OrderDelivery {
                    delivery_date: delivery_date.to_owned(),
                    deliver_by: delivered_by.to_owned(),
                    status: DeliveryStatus::Pending,
                    received_at: None,
                    received_by: None,
                })
            }
            OrderEvent::ReadyToReceive => self.status = OrderStatus::ReadyToReceive,
            OrderEvent::Received {
                received_by,
                received_at,
            } => {
                self.status = OrderStatus::Received;
                if let Some(delivery_info) = &mut self.delivery_info {
                    delivery_info.status = DeliveryStatus::Delivered;
                    delivery_info.received_by = Some(received_by.to_owned());
                    delivery_info.received_at = Some(received_at.to_owned());
                }
            }
            OrderEvent::PaymentRequested {
                payment_id,
                amount,
                requested_by,
                requested_at,
                ..
            } => {
                if !amount.is_finite() || *amount <= 0.0 {
                    return Err(OrderError::InvalidPaymentAmount { amount: *amount });
                }
                self.status = OrderStatus::PaymentDue;
                self.payment_records.push(PaymentRecord {
                    payment_id: payment_id.to_owned(),
                    amount: amount.to_owned(),
                    requested_at: requested_at.to_owned(),
                    requested_by: requested_by.to_owned(),
                    payment_date: None,
                    payment_amount: None,
                    status: PaymentStatus::Pending,
                });
            }
            OrderEvent::PaymentReceived {
                payment_id,
                amount,
                received_at,
            } => {
                if !amount.is_finite() || *amount <= 0.0 {
                    return Err(OrderError::InvalidPaymentAmount { amount: *amount });
                }
                let record = self
                    .payment_records
                    .iter_mut()
                    .find(|p| {
                        p.status == PaymentStatus::Pending
                            && (payment_id.is_empty() || p.payment_id == *payment_id)
                    })
                    .ok_or(OrderError::NoPendingPayment)?;
                if *amount > record.amount {
                    return Err(OrderError::PaymentExceedsRequestedAmount {
                        requested_amount: record.amount,
                        amount: *amount,
                    });
                }
                if *amount > self.due_amount {
                    return Err(OrderError::ReceiveExceedsDueAmount {
                        due_amount: self.due_amount,
                        request_amount: *amount,
                    });
                }
                record.payment_amount = Some(*amount);
                record.payment_date = Some(received_at.to_owned());
                record.status = PaymentStatus::Paid;
                self.paid_amount += *amount;
                self.due_amount = (self.due_amount - *amount).max(0.0);
            }
            OrderEvent::PaymentRejected { payment_id } => {
                let record = self
                    .payment_records
                    .iter_mut()
                    .find(|record| {
                        record.status == PaymentStatus::Pending && record.payment_id == *payment_id
                    })
                    .ok_or(OrderError::NoPendingPayment)?;
                record.status = PaymentStatus::Rejected;
            }
            OrderEvent::Paid => self.status = OrderStatus::Paid,
            OrderEvent::Completed => self.status = OrderStatus::Completed,
        }
        Ok(())
    }

    fn event_type(&self) -> &str {
        "orderEvent"
    }

    fn category(&self) -> &str {
        "order"
    }
}

pub trait OrderBehavior {
    fn place_order(
        order_number: impl Into<String>,
        supplier_id: impl Into<String>,
        supplier_type: SupplierType,
        customer_id: impl Into<String>,
        created_by: impl Into<String>,
        items: Vec<OrderItem>,
    ) -> Result<Self, Error>
    where
        Self: Sized;

    fn change_request(
        &mut self,
        requested_by: impl Into<String>,
        added_items: Vec<OrderItem>,
        removed_items: Vec<OrderItem>,
    ) -> Result<(), OrderError>;

    fn approve_change_request(&mut self, approved_by: impl Into<String>) -> Result<(), OrderError>;

    fn reject_change_request(&mut self, rejected_by: impl Into<String>) -> Result<(), OrderError>;

    fn approve_order(&mut self) -> Result<(), OrderError>;

    fn reject_order(
        &mut self,
        rejected_by: impl Into<String>,
        rejection_reason: impl Into<String>,
    ) -> Result<(), OrderError>;

    fn sent_for_delivery(
        &mut self,
        deliver_by: impl Into<String>,
        delivery_date: impl Into<DateTime<Utc>>,
    ) -> Result<(), OrderError>;

    fn receive_order(
        &mut self,
        receive_by: impl Into<String>,
        received_at: impl Into<DateTime<Utc>>,
    ) -> Result<(), OrderError>;

    fn request_payment(
        &mut self,
        amount: f32,
        requested_by: impl Into<String>,
    ) -> Result<String, OrderError>;

    fn receive_payment(&mut self, payment_id: &str, amount: f32) -> Result<(), OrderError>;

    fn reject_payment(&mut self, payment_id: &str) -> Result<(), OrderError>;
}

impl OrderBehavior for OrderAggregate {
    fn place_order(
        order_number: impl Into<String>,
        supplier_id: impl Into<String>,
        supplier_type: SupplierType,
        customer_id: impl Into<String>,
        created_by: impl Into<String>,
        items: Vec<OrderItem>,
    ) -> Result<Self, Error> {
        let order_number = order_number.into();
        if order_number.trim().is_empty() {
            return Err(Error::Invalid("order number must not be empty".to_string()));
        }
        let supplier_id = supplier_id.into();
        let customer_id = customer_id.into();
        let created_by = created_by.into();
        if supplier_id.trim().is_empty() {
            return Err(Error::Invalid("supplier id must not be empty".to_string()));
        }
        if customer_id.trim().is_empty() {
            return Err(Error::Invalid("customer id must not be empty".to_string()));
        }
        if created_by.trim().is_empty() {
            return Err(Error::Invalid("created by must not be empty".to_string()));
        }
        validate_items(&items).map_err(|e| Error::Invalid(e.to_string()))?;
        let mut order_aggregate = OrderAggregate::new(order_number.clone(), Order::default());

        order_aggregate
            .apply(&OrderEvent::OrderPlaced {
                order_number: order_number.clone(),
                supplier_id,
                supplier_type,
                customer_id,
                created_by,
                items,
            })
            .map_err(|e| Error::InternalError(e.to_string()))?;

        Ok(order_aggregate)
    }

    fn change_request(
        &mut self,
        requested_by: impl Into<String>,
        added_items: Vec<OrderItem>,
        removed_items: Vec<OrderItem>,
    ) -> Result<(), OrderError> {
        if self
            .aggregate_model()
            .change_request
            .as_ref()
            .is_some_and(|request| matches!(request.status, ChangeRequestStatus::Pending))
        {
            return Err(OrderError::AlreadyActiveChangeRequest);
        }
        if added_items.is_empty() && removed_items.is_empty() {
            return Err(OrderError::NoItems);
        }
        for item in &added_items {
            validate_item(item)?;
        }
        for item in &removed_items {
            if !self
                .aggregate_model()
                .items
                .iter()
                .any(|current| current.product_id == item.product_id)
            {
                return Err(OrderError::ItemNotFound {
                    product_id: item.product_id.clone(),
                });
            }
        }
        self.apply(&OrderEvent::ChangeRequested {
            added_items,
            removed_items,
            requested_by: requested_by.into(),
            requested_at: Utc::now(),
        })
    }

    fn approve_change_request(&mut self, approved_by: impl Into<String>) -> Result<(), OrderError> {
        if !self
            .aggregate_model()
            .change_request
            .as_ref()
            .is_some_and(|request| matches!(request.status, ChangeRequestStatus::Pending))
        {
            return Err(OrderError::NoChangeRequestApproval);
        }
        self.apply(&OrderEvent::ChangeRequestApproved {
            approved_by: approved_by.into(),
            approved_at: Utc::now(),
        })
    }

    fn reject_change_request(&mut self, rejected_by: impl Into<String>) -> Result<(), OrderError> {
        if !self
            .aggregate_model()
            .change_request
            .as_ref()
            .is_some_and(|request| matches!(request.status, ChangeRequestStatus::Pending))
        {
            return Err(OrderError::NoChangeRequestApproval);
        }
        self.apply(&OrderEvent::ChangeRequestRejected {
            rejected_by: rejected_by.into(),
            rejected_at: Utc::now(),
        })
    }

    fn approve_order(&mut self) -> Result<(), OrderError> {
        self.apply(&OrderEvent::OrderApproved)
    }

    fn reject_order(
        &mut self,
        rejected_by: impl Into<String>,
        rejection_reason: impl Into<String>,
    ) -> Result<(), OrderError> {
        self.apply(&OrderEvent::OrderRejected {
            rejected_by: rejected_by.into(),
            rejected_at: Utc::now(),
            rejection_reason: rejection_reason.into(),
        })
    }

    fn sent_for_delivery(
        &mut self,
        deliver_by: impl Into<String>,
        delivery_date: impl Into<DateTime<Utc>>,
    ) -> Result<(), OrderError> {
        self.apply(&OrderEvent::SentForDelivery {
            delivery_date: delivery_date.into(),
            delivered_by: deliver_by.into(),
        })
    }

    fn receive_order(
        &mut self,
        receive_by: impl Into<String>,
        received_at: impl Into<DateTime<Utc>>,
    ) -> Result<(), OrderError> {
        self.apply(&OrderEvent::Received {
            received_by: receive_by.into(),
            received_at: received_at.into(),
        })
    }

    fn request_payment(
        &mut self,
        amount: f32,
        requested_by: impl Into<String>,
    ) -> Result<String, OrderError> {
        let model = self.aggregate_model();

        if !amount.is_finite() || amount <= 0.0 {
            return Err(OrderError::InvalidPaymentAmount { amount });
        }
        if model.due_amount <= 0.0 {
            return Err(OrderError::RequestExceedsDueAmount {
                due_amount: model.due_amount,
                request_amount: amount,
            });
        }
        if model
            .payment_records
            .iter()
            .any(|p| p.status == PaymentStatus::Pending)
        {
            return Err(OrderError::PendingPayment);
        }
        if model.due_amount < amount {
            return Err(OrderError::RequestExceedsDueAmount {
                due_amount: model.due_amount,
                request_amount: amount,
            });
        }
        let payment_id = format!("{}:{}", self.id(), self.version() + 1);
        self.apply(&OrderEvent::PaymentRequested {
            payment_id: payment_id.clone(),
            amount,
            requested_by: requested_by.into(),
            requested_at: Utc::now(),
        })?;
        Ok(payment_id)
    }

    fn receive_payment(&mut self, payment_id: &str, amount: f32) -> Result<(), OrderError> {
        let model = self.aggregate_model();

        let pending = model
            .payment_records
            .iter()
            .find(|p| p.status == PaymentStatus::Pending && p.payment_id == payment_id)
            .ok_or(OrderError::NoPendingPayment)?;

        if !amount.is_finite() || amount <= 0.0 {
            return Err(OrderError::InvalidPaymentAmount { amount });
        }
        if amount > pending.amount {
            return Err(OrderError::PaymentExceedsRequestedAmount {
                requested_amount: pending.amount,
                amount,
            });
        }
        if model.due_amount < amount {
            return Err(OrderError::ReceiveExceedsDueAmount {
                due_amount: model.due_amount,
                request_amount: amount,
            });
        }

        self.apply(&OrderEvent::PaymentReceived {
            payment_id: payment_id.to_owned(),
            amount,
            received_at: Utc::now(),
        })?;
        if self.aggregate_model().due_amount <= f32::EPSILON {
            self.apply(&OrderEvent::Paid)?;
        }
        Ok(())
    }

    fn reject_payment(&mut self, payment_id: &str) -> Result<(), OrderError> {
        if !self.aggregate_model().payment_records.iter().any(|record| {
            record.payment_id == payment_id && record.status == PaymentStatus::Pending
        }) {
            return Err(OrderError::NoPendingPayment);
        }
        self.apply(&OrderEvent::PaymentRejected {
            payment_id: payment_id.to_string(),
        })
    }
}

pub type OrderAggregate = EventAggregate<Order>;

fn order_total(items: &[OrderItem]) -> f32 {
    items
        .iter()
        .map(|item| match item.packet_quantity {
            Some(quantity) => item.price * quantity as f32,
            None => item.price * item.quantity.unwrap_or_default() as f32,
        })
        .sum()
}

fn validate_items(items: &[OrderItem]) -> Result<(), OrderError> {
    if items.is_empty() {
        return Err(OrderError::NoItems);
    }
    for item in items {
        validate_item(item)?;
    }
    Ok(())
}

fn validate_item(item: &OrderItem) -> Result<(), OrderError> {
    let quantity = item.packet_quantity.or(item.quantity);
    if item.product_id.trim().is_empty()
        || !item.price.is_finite()
        || item.price <= 0.0
        || quantity.is_none_or(|value| value <= 0)
    {
        return Err(OrderError::InvalidItem {
            product_id: item.product_id.clone(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(product_id: &str, quantity: i16, price: f32) -> OrderItem {
        OrderItem {
            product_id: product_id.to_string(),
            quantity: Some(quantity),
            packet_quantity: None,
            price,
        }
    }

    fn order() -> OrderAggregate {
        OrderAggregate::place_order(
            "order-1",
            "supplier-1",
            SupplierType::Pharmaceutical,
            "customer-1",
            "operator-1",
            vec![item("product-1", 2, 10.0)],
        )
        .unwrap()
    }

    #[test]
    fn validates_order_items_before_emitting_an_event() {
        let result = OrderAggregate::place_order(
            "order-1",
            "supplier-1",
            SupplierType::Pharmaceutical,
            "customer-1",
            "operator-1",
            vec![item("product-1", 0, 10.0)],
        );

        assert!(matches!(result, Err(Error::Invalid(_))));
    }

    #[test]
    fn change_request_is_approved_and_recalculates_the_balance() {
        let mut order = order();
        order
            .change_request("operator-2", vec![item("product-2", 1, 5.0)], vec![])
            .unwrap();
        order.approve_change_request("operator-3").unwrap();

        assert_eq!(order.aggregate_model().items.len(), 2);
        assert_eq!(order.aggregate_model().total_amount, 25.0);
        assert_eq!(order.aggregate_model().due_amount, 25.0);
    }

    #[test]
    fn payment_request_has_an_id_and_confirmation_cannot_overpay_it() {
        let mut order = order();
        let payment_id = order.request_payment(10.0, "operator-2").unwrap();
        assert_eq!(payment_id, "order-1:2");
        assert!(matches!(
            order.receive_payment(&payment_id, 10.01),
            Err(OrderError::PaymentExceedsRequestedAmount { .. })
        ));
        order.receive_payment(&payment_id, 10.0).unwrap();

        assert_eq!(order.aggregate_model().paid_amount, 10.0);
        assert_eq!(order.aggregate_model().due_amount, 10.0);
    }

    #[test]
    fn rejecting_a_payment_clears_its_pending_order_record() {
        let mut order = order();
        let payment_id = order.request_payment(10.0, "operator-2").unwrap();
        order.reject_payment(&payment_id).unwrap();

        assert_eq!(
            order.aggregate_model().payment_records[0].status,
            PaymentStatus::Rejected
        );
        assert!(matches!(
            order.reject_payment(&payment_id),
            Err(OrderError::NoPendingPayment)
        ));
    }

    #[test]
    fn fully_paid_order_emits_paid_transition_once() {
        let mut order = order();
        let payment_id = order.request_payment(20.0, "operator-2").unwrap();
        order.receive_payment(&payment_id, 20.0).unwrap();

        assert!(matches!(order.aggregate_model().status, OrderStatus::Paid));
        assert_eq!(order.version(), 4);
    }
}
