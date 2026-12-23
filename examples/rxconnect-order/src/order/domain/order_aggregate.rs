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

                let total_amount = items
                    .iter()
                    .map(|i| match i.packet_quantity {
                        Some(v) => i.price * v as f32,
                        _ => i.price * i.quantity.map_or(0.0, |q| q as f32),
                    })
                    .sum();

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
                    for item in &change_request.remove_items {
                        if let Some(index) = self
                            .items
                            .iter()
                            .position(|value| item.product_id == value.product_id)
                        {
                            self.items.swap_remove(index);
                        }
                    }

                    for item in &change_request.add_items {
                        self.items.push(item.to_owned());
                    }
                    change_request.performed_by = approved_by.to_owned();
                    change_request.performed_at = approved_at.to_owned();
                    change_request.status = ChangeRequestStatus::Approved;

                    self.status = OrderStatus::ChangeRequestApproved;
                }
            }
            OrderEvent::ChangeRequestRejected {
                rejected_by,
                rejected_at,
            } => {
                if let Some(change_request) = &mut self.change_request {
                    change_request.status = ChangeRequestStatus::Rejected;
                    change_request.performed_by = rejected_by.to_owned();
                    change_request.performed_at = rejected_at.to_owned();

                    self.status = OrderStatus::ChangeRequestRejected;
                }
            }
            OrderEvent::Invoiced { invoiced_date } => self.status = OrderStatus::Invoiced,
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
                amount,
                requested_by,
                requested_at,
                ..
            } => {
                self.status = OrderStatus::PaymentDue;
                self.payment_records.push(PaymentRecord {
                    amount: amount.to_owned(),
                    requested_at: requested_at.to_owned(),
                    requested_by: requested_by.to_owned(),
                    payment_date: None,
                    payment_amount: None,
                    status: PaymentStatus::Pending,
                });
            }
            OrderEvent::PaymentReceived {
                amount,
                received_at,
            } => {
                if let Some(record) = self
                    .payment_records
                    .iter_mut()
                    .find(|p| p.status == PaymentStatus::Pending)
                {
                    record.payment_amount = Some(amount.to_owned());
                    record.payment_date = Some(received_at.to_owned());
                    record.status = PaymentStatus::Paid;
                }
                self.paid_amount += amount.to_owned();
                self.due_amount -= amount.to_owned();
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
    ) -> Result<(), OrderError>;

    fn receive_payment(&mut self, amount: f32) -> Result<(), OrderError>;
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
        let mut order_aggregate = OrderAggregate::new(order_number.clone(), Order::default());

        order_aggregate
            .apply(&OrderEvent::OrderPlaced {
                order_number: order_number.clone(),
                supplier_id: supplier_id.into(),
                supplier_type,
                customer_id: customer_id.into(),
                created_by: created_by.into(),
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
        if self.aggregate_model().change_request.is_some() {
            return Err(OrderError::AlreadyActiveChangeRequest);
        }
        self.apply(&OrderEvent::ChangeRequested {
            added_items,
            removed_items,
            requested_by: requested_by.into(),
            requested_at: Utc::now(),
        })
    }

    fn approve_change_request(&mut self, approved_by: impl Into<String>) -> Result<(), OrderError> {
        if self.aggregate_model().change_request.is_some() {
            return Err(OrderError::NoChangeRequestApproval);
        }
        self.apply(&OrderEvent::ChangeRequestApproved {
            approved_by: approved_by.into(),
            approved_at: Default::default(),
        })
    }

    fn reject_change_request(&mut self, rejected_by: impl Into<String>) -> Result<(), OrderError> {
        if self.aggregate_model().change_request.is_some() {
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
    ) -> Result<(), OrderError> {
        let model = self.aggregate_model_mut();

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
        self.apply(&OrderEvent::PaymentRequested {
            amount,
            requested_by: requested_by.into(),
            requested_at: Utc::now(),
        })
    }

    fn receive_payment(&mut self, amount: f32) -> Result<(), OrderError> {
        let model = self.aggregate_model();

        if !model
            .payment_records
            .iter()
            .any(|p| p.status == PaymentStatus::Pending)
        {
            return Err(OrderError::NoPendingPayment);
        }

        if model.due_amount < amount {
            return Err(OrderError::ReceiveExceedsDueAmount {
                due_amount: model.due_amount,
                request_amount: amount,
            });
        }

        self.apply(&OrderEvent::PaymentReceived {
            amount,
            received_at: Utc::now(),
        })
    }
}

pub type OrderAggregate = EventAggregate<Order>;
