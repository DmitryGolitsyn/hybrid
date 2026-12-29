//! Typed events in one process. No payment or other external writes.
use hybrid_runtime::prelude::*;
use std::io;
#[derive(Clone)]
struct OrderId(u64);
#[derive(Clone)]
struct OrderCreated(OrderId);
#[derive(Clone)]
struct StockReserved(OrderId);
#[derive(Clone)]
struct ShipmentPlanned(OrderId);
async fn reserve(order: OrderCreated) -> io::Result<Flow> {
    Ok(Flow::emit(StockReserved(order.0)))
}
async fn plan(event: StockReserved) -> io::Result<Flow> {
    Ok(Flow::emit(ShipmentPlanned(event.0)))
}
async fn notify(ShipmentPlanned(OrderId(id)): ShipmentPlanned) -> io::Result<Flow> {
    println!("Shipment planned for order {id}");
    Ok(Flow::done())
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let mut app = App::new();
    app.on::<OrderCreated>(reserve);
    app.on::<StockReserved>(plan);
    app.on::<ShipmentPlanned>(notify);
    app.emit(OrderCreated(OrderId(42))).await
}
