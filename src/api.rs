use axum::{
    extract::{State, Json, Path},
    routing::{get, post, delete},
    Router,
    http::StatusCode,
};
use serde::{Deserialize, Serialize};
use crate::models::{Order, OrderType, Side, EngineEvent, OrderId, Trade};
use crate::engine::SharedMarkets;
use crate::broker::EventProducer;
use std::sync::Arc;
use tokio::sync::Mutex;
use utoipa::{ToSchema, OpenApi};
use utoipa_swagger_ui::SwaggerUi;

#[derive(Deserialize, ToSchema)]
pub struct SubmitOrderRequest {
    pub symbol: String,
    pub order_type: OrderType,
    pub side: Side,
    pub price: u64,
    pub quantity: u64,
    pub trigger_price: Option<u64>,
}

#[derive(Serialize, ToSchema)]
pub struct SubmitOrderResponse {
    pub order_id: u64,
    pub message: String,
}

#[derive(Serialize, ToSchema)]
pub struct BookLevel {
    pub price: u64,
    pub quantity: u64,
    pub order_count: usize,
}

#[derive(Serialize, ToSchema)]
pub struct OrderBookSnapshot {
    pub bids: Vec<BookLevel>,
    pub asks: Vec<BookLevel>,
    pub stop_orders: Vec<Order>,
}

#[derive(OpenApi)]
#[openapi(
    paths(
        submit_order,
        cancel_order_handler,
        get_book
    ),
    components(
        schemas(SubmitOrderRequest, SubmitOrderResponse, BookLevel, OrderBookSnapshot, Order, OrderType, Side, EngineEvent, OrderId, Trade)
    ),
    tags(
        (name = "Matching Engine", description = "High-performance Trade Engine API")
    )
)]
pub struct ApiDoc;

pub type ApiState = (Arc<dyn EventProducer>, SharedMarkets, Arc<Mutex<u64>>);

pub fn router() -> Router<ApiState> {
    Router::new()
        .merge(SwaggerUi::new("/swagger-ui").url("/api-docs/openapi.json", ApiDoc::openapi()))
        .route("/orders", post(submit_order))
        .route("/orders/{symbol}/{order_id}", delete(cancel_order_handler))
        .route("/book/{symbol}", get(get_book))
}

#[utoipa::path(
    post,
    path = "/orders",
    request_body = SubmitOrderRequest,
    responses(
        (status = 202, description = "Order placed successfully", body = SubmitOrderResponse),
        (status = 500, description = "Internal server error")
    )
)]
async fn submit_order(
    State(state): State<ApiState>,
    Json(payload): Json<SubmitOrderRequest>,
) -> Result<(StatusCode, Json<SubmitOrderResponse>), StatusCode> {
    let (producer, _, next_order_id) = state;
    let mut current_id = next_order_id.lock().await;
    let order_id = *current_id;
    *current_id += 1;

    let order = Order {
        id: order_id,
        symbol: payload.symbol,
        order_type: payload.order_type,
        side: payload.side,
        price: match payload.order_type {
            OrderType::Market | OrderType::StopLoss | OrderType::TakeProfit => 0,
            _ => payload.price
        },
        quantity: payload.quantity,
        trigger_price: payload.trigger_price,
    };

    if let Err(e) = producer.publish(EngineEvent::Place(order)).await {
        eprintln!("Failed to publish to broker: {}", e);
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }
    
    Ok((
        StatusCode::ACCEPTED, 
        Json(SubmitOrderResponse { 
            order_id, 
            message: "Order placed on the High-Frequency Message Broker successfully".to_string() 
        })
    ))
}

#[utoipa::path(
    delete,
    path = "/orders/{symbol}/{order_id}",
    params(
        ("symbol" = String, Path, description = "Market Symbol"),
        ("order_id" = u64, Path, description = "Order ID to cancel")
    ),
    responses(
        (status = 202, description = "Cancellation request accepted"),
        (status = 500, description = "Internal server error")
    )
)]
async fn cancel_order_handler(
    State(state): State<ApiState>,
    Path((symbol, order_id)): Path<(String, u64)>,
) -> StatusCode {
    let (producer, _, _) = state;
    if producer.publish(EngineEvent::Cancel(symbol, order_id)).await.is_err() {
        return StatusCode::INTERNAL_SERVER_ERROR;
    }
    StatusCode::ACCEPTED
}

#[utoipa::path(
    get,
    path = "/book/{symbol}",
    params(
        ("symbol" = String, Path, description = "Market Symbol")
    ),
    responses(
        (status = 200, description = "Order book snapshot", body = OrderBookSnapshot),
        (status = 404, description = "Market not found")
    )
)]
async fn get_book(
    State(state): State<ApiState>,
    Path(symbol): Path<String>,
) -> Result<Json<OrderBookSnapshot>, StatusCode> {
    let (_, markets, _) = state;
    let read_guard = markets.read().await;
    
    let book = match read_guard.get(&symbol) {
        Some(b) => b,
        None => return Err(StatusCode::NOT_FOUND),
    };

    let mut bids = Vec::new();
    for (price, queue) in book.get_bids().iter().rev() {
        let total_qty: u64 = queue.iter().map(|o| o.quantity).sum();
        bids.push(BookLevel {
            price: *price,
            quantity: total_qty,
            order_count: queue.len(),
        });
    }

    let mut asks = Vec::new();
    for (price, queue) in book.get_asks().iter() {
        let total_qty: u64 = queue.iter().map(|o| o.quantity).sum();
        asks.push(BookLevel {
            price: *price,
            quantity: total_qty,
            order_count: queue.len(),
        });
    }
    let stop_orders = book.get_stop_orders().clone();
    
    Ok(Json(OrderBookSnapshot { bids, asks, stop_orders }))
}
