use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize, Debug, Default)]
pub enum SupplierType {
    #[default]
    Pharmaceutical,
    Pharmacy,
}

#[derive(Clone, Serialize, Deserialize, Debug, Default)]
pub enum OrderStatus {
    #[default]
    Created,
    Updated,
    Invoiced,
    Paid,
    Completed,
    Approved,
    Rejected,
    ChangeRequested,
    ChangeRequestApproved,
    ChangeRequestRejected,
    SentForDelivery,
    ReadyToReceive,
    Received,
    PaymentDue,
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct OrderItem {
    #[serde(rename = "productId")]
    pub product_id: String,
    pub quantity: Option<i16>,
    #[serde(rename = "packetQuantity")]
    pub packet_quantity: Option<i16>,
    pub price: f32,
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub enum ChangeRequestStatus {
    Pending,
    Approved,
    Rejected,
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct ChangeRequest {
    #[serde(rename = "addItems")]
    pub add_items: Vec<OrderItem>,
    #[serde(rename = "removeItems")]
    pub remove_items: Vec<OrderItem>,
    #[serde(rename = "performedBy")]
    pub performed_by: String,
    #[serde(rename = "performedAt")]
    pub performed_at: DateTime<Utc>,
    pub status: ChangeRequestStatus,
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub enum DeliveryStatus {
    Delivered,
    Pending,
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct OrderDelivery {
    #[serde(rename = "deliveryDate")]
    pub delivery_date: DateTime<Utc>,
    #[serde(rename = "deliverBy")]
    pub deliver_by: String,
    pub status: DeliveryStatus,
    #[serde(rename = "receivedAt")]
    pub received_at: Option<DateTime<Utc>>,
    #[serde(rename = "receivedBy")]
    pub received_by: Option<String>,
}

#[derive(Clone, Serialize, Deserialize, Debug, PartialEq)]
pub enum PaymentStatus {
    Pending,
    Paid,
    Rejected,
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct PaymentRecord {
    #[serde(default, rename = "paymentId")]
    pub payment_id: String,
    pub amount: f32,
    #[serde(rename = "requestedAt")]
    pub requested_at: DateTime<Utc>,
    #[serde(rename = "requestedBy")]
    pub requested_by: String,
    #[serde(rename = "paymentDate")]
    pub payment_date: Option<DateTime<Utc>>,
    #[serde(rename = "paymentAmount")]
    pub payment_amount: Option<f32>,
    pub status: PaymentStatus,
}

#[derive(Clone, Serialize, Deserialize, Debug, Default)]
pub struct Order {
    #[serde(rename = "orderNumber")]
    pub order_number: String,
    #[serde(rename = "supplierId")]
    pub supplier_id: String,
    #[serde(rename = "supplierType")]
    pub supplier_type: SupplierType,
    #[serde(rename = "customerId")]
    pub customer_id: String,
    #[serde(rename = "createdBy")]
    pub created_by: String,
    pub status: OrderStatus,
    #[serde(rename = "rejectionReason")]
    pub rejection_reason: Option<String>,
    #[serde(rename = "rejectedBy")]
    pub rejected_by: Option<String>,
    #[serde(rename = "rejectedAt")]
    pub rejected_at: Option<DateTime<Utc>>,
    pub items: Vec<OrderItem>,
    #[serde(rename = "totalAmount")]
    pub total_amount: f32,
    #[serde(rename = "totalDiscount")]
    pub total_discount: f32,
    #[serde(rename = "paidAmount")]
    pub paid_amount: f32,
    #[serde(rename = "dueAmount")]
    pub due_amount: f32,
    #[serde(rename = "changeRequest")]
    pub change_request: Option<ChangeRequest>,
    #[serde(rename = "deliveryInfo")]
    pub delivery_info: Option<OrderDelivery>,
    #[serde(rename = "paymentRecords")]
    pub payment_records: Vec<PaymentRecord>,
}

#[derive(Clone, Serialize, Deserialize, Debug)]
#[serde(tag = "type", content = "data")]
pub enum OrderEvent {
    OrderPlaced {
        order_number: String,
        supplier_id: String,
        supplier_type: SupplierType,
        customer_id: String,
        created_by: String,
        items: Vec<OrderItem>,
    },
    OrderApproved,
    OrderRejected {
        rejected_by: String,
        rejected_at: DateTime<Utc>,
        rejection_reason: String,
    },
    ChangeRequested {
        added_items: Vec<OrderItem>,
        removed_items: Vec<OrderItem>,
        requested_by: String,
        requested_at: DateTime<Utc>,
    },
    ChangeRequestApproved {
        approved_by: String,
        approved_at: DateTime<Utc>,
    },
    ChangeRequestRejected {
        rejected_by: String,
        rejected_at: DateTime<Utc>,
    },
    Invoiced {
        invoiced_date: DateTime<Utc>,
    },
    SentForDelivery {
        delivery_date: DateTime<Utc>,
        delivered_by: String,
    },
    ReadyToReceive,
    Received {
        received_by: String,
        received_at: DateTime<Utc>,
    },
    PaymentRequested {
        #[serde(default)]
        payment_id: String,
        amount: f32,
        requested_by: String,
        requested_at: DateTime<Utc>,
    },
    PaymentReceived {
        #[serde(default)]
        payment_id: String,
        amount: f32,
        received_at: DateTime<Utc>,
    },
    PaymentRejected {
        payment_id: String,
    },
    Paid,
    Completed,
}
