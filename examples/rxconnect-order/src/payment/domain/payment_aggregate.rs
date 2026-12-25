use crate::payment::{Payment, PaymentEvent, PaymentStatus};
use chrono::Utc;
use eventsource_core::{Aggregate, EventAggregate};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum PaymentError {
    #[error("payment id, order id, and requested by are required")]
    MissingPaymentDetails,
    #[error("payment amount must be finite and greater than zero")]
    InvalidAmount,
    #[error("payment is not pending")]
    NotPending,
    #[error("received amount {received} exceeds requested amount {requested}")]
    AmountExceedsRequest { requested: f32, received: f32 },
}

impl Aggregate for Payment {
    type Event = PaymentEvent;
    type Error = PaymentError;

    fn apply(&mut self, event: &Self::Event) -> Result<(), Self::Error> {
        match event {
            PaymentEvent::PaymentRequested {
                payment_id,
                order_id,
                amount,
                requested_by,
                requested_at,
            } => {
                self.payment_id = payment_id.clone();
                self.order_id = order_id.clone();
                self.amount = *amount;
                self.requested_by = requested_by.clone();
                self.requested_at = Some(*requested_at);
                self.status = PaymentStatus::Pending;
            }
            PaymentEvent::PaymentReceived {
                amount,
                received_at,
            } => {
                self.received_amount = Some(*amount);
                self.received_at = Some(*received_at);
                self.status = PaymentStatus::Paid;
            }
            PaymentEvent::PaymentRejected { .. } => self.status = PaymentStatus::Rejected,
        }
        Ok(())
    }

    fn event_type(&self) -> &str {
        "paymentEvent"
    }

    fn category(&self) -> &str {
        "payment"
    }
}

pub type PaymentAggregate = EventAggregate<Payment>;

pub trait PaymentBehavior {
    fn request(
        payment_id: impl Into<String>,
        order_id: impl Into<String>,
        amount: f32,
        requested_by: impl Into<String>,
    ) -> Result<Self, PaymentError>
    where
        Self: Sized;

    fn receive(&mut self, amount: f32) -> Result<(), PaymentError>;

    fn reject(&mut self, reason: impl Into<String>) -> Result<(), PaymentError>;
}

impl PaymentBehavior for PaymentAggregate {
    fn request(
        payment_id: impl Into<String>,
        order_id: impl Into<String>,
        amount: f32,
        requested_by: impl Into<String>,
    ) -> Result<Self, PaymentError> {
        let payment_id = payment_id.into();
        let order_id = order_id.into();
        let requested_by = requested_by.into();
        if payment_id.trim().is_empty()
            || order_id.trim().is_empty()
            || requested_by.trim().is_empty()
        {
            return Err(PaymentError::MissingPaymentDetails);
        }
        if !amount.is_finite() || amount <= 0.0 {
            return Err(PaymentError::InvalidAmount);
        }

        let mut payment = Self::new(payment_id.clone(), Payment::default());
        payment.apply(&PaymentEvent::PaymentRequested {
            payment_id,
            order_id,
            amount,
            requested_by,
            requested_at: Utc::now(),
        })?;
        Ok(payment)
    }

    fn receive(&mut self, amount: f32) -> Result<(), PaymentError> {
        let model = self.aggregate_model();
        if model.status != PaymentStatus::Pending {
            return Err(PaymentError::NotPending);
        }
        if !amount.is_finite() || amount <= 0.0 {
            return Err(PaymentError::InvalidAmount);
        }
        if amount > model.amount {
            return Err(PaymentError::AmountExceedsRequest {
                requested: model.amount,
                received: amount,
            });
        }
        self.apply(&PaymentEvent::PaymentReceived {
            amount,
            received_at: Utc::now(),
        })
    }

    fn reject(&mut self, reason: impl Into<String>) -> Result<(), PaymentError> {
        if self.aggregate_model().status != PaymentStatus::Pending {
            return Err(PaymentError::NotPending);
        }
        let reason = reason.into();
        if reason.trim().is_empty() {
            return Err(PaymentError::MissingPaymentDetails);
        }
        self.apply(&PaymentEvent::PaymentRejected {
            reason,
            rejected_at: Utc::now(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payment_is_replayed_and_cannot_be_received_twice() {
        let mut payment =
            PaymentAggregate::request("payment-1", "order-1", 12.0, "operator-1").unwrap();
        payment.receive(12.0).unwrap();

        assert_eq!(payment.aggregate_model().status, PaymentStatus::Paid);
        assert_eq!(payment.aggregate_model().received_amount, Some(12.0));
        assert!(matches!(
            payment.receive(1.0),
            Err(PaymentError::NotPending)
        ));
    }

    #[test]
    fn rejects_non_finite_or_excess_payment_amounts() {
        assert!(matches!(
            PaymentAggregate::request("payment-1", "order-1", f32::NAN, "operator-1"),
            Err(PaymentError::InvalidAmount)
        ));

        let mut payment =
            PaymentAggregate::request("payment-1", "order-1", 12.0, "operator-1").unwrap();
        assert!(matches!(
            payment.receive(13.0),
            Err(PaymentError::AmountExceedsRequest { .. })
        ));
    }
}
