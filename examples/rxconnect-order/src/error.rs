use thiserror::Error;

#[derive(Debug, Error)]
pub enum OrderError {
    #[error("a payment is already pending for this order")]
    PendingPayment,

    #[error("there is no pending payment for this order")]
    NoPendingPayment,

    #[error("an order change request is already pending")]
    AlreadyActiveChangeRequest,

    #[error("there is no pending order change request to approve or reject")]
    NoChangeRequestApproval,

    #[error("payment request {request_amount} exceeds the order balance due {due_amount}")]
    RequestExceedsDueAmount {
        due_amount: f32,
        request_amount: f32,
    },

    #[error("payment amount {request_amount} exceeds the order balance due {due_amount}")]
    ReceiveExceedsDueAmount {
        due_amount: f32,
        request_amount: f32,
    },

    #[error("payment amount {amount} must be finite and greater than zero")]
    InvalidPaymentAmount { amount: f32 },

    #[error("payment amount {amount} exceeds the pending payment request {requested_amount}")]
    PaymentExceedsRequestedAmount { requested_amount: f32, amount: f32 },

    #[error("order must contain at least one item")]
    NoItems,

    #[error("item '{product_id}' has an invalid price or quantity")]
    InvalidItem { product_id: String },

    #[error("item '{product_id}' does not exist on the order")]
    ItemNotFound { product_id: String },

    #[error("the order does not have a pending change request")]
    NoPendingChangeRequest,
}
