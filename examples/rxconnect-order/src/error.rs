use thiserror::Error;

#[derive(Debug, Error)]
pub enum OrderError {
    #[error("already pending payment")]
    PendingPayment,

    #[error("no pending payment")]
    NoPendingPayment,

    #[error("Already have change request")]
    AlreadyActiveChangeRequest,

    #[error("No change request active to approve/reject")]
    NoChangeRequestApproval,

    #[error("request '{request_amount}' more than order due '{due_amount}'")]
    RequestExceedsDueAmount {
        due_amount: f32,
        request_amount: f32,
    },

    #[error("receive '{request_amount}' more than order due '{due_amount}'")]
    ReceiveExceedsDueAmount {
        due_amount: f32,
        request_amount: f32,
    },
}
