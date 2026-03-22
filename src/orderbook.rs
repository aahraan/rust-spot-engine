use crate::models::{Order, OrderType, Side, Trade};
use std::collections::{BTreeMap, VecDeque};
use serde::{Serialize, Deserialize};

#[derive(Serialize, Deserialize)]
pub struct OrderBook {
    // Price -> Queue of Orders
    bids: BTreeMap<u64, VecDeque<Order>>, // Buy orders
    asks: BTreeMap<u64, VecDeque<Order>>, // Sell orders
    stop_orders: Vec<Order>,
    last_traded_price: Option<u64>,
}

impl OrderBook {
    pub fn new() -> Self {
        OrderBook {
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            stop_orders: Vec::new(),
            last_traded_price: None,
        }
    }

    pub fn get_bids(&self) -> &BTreeMap<u64, VecDeque<Order>> {
        &self.bids
    }

    pub fn get_asks(&self) -> &BTreeMap<u64, VecDeque<Order>> {
        &self.asks
    }

    pub fn get_stop_orders(&self) -> &Vec<Order> {
        &self.stop_orders
    }

    pub fn max_order_id(&self) -> u64 {
        let mut max_id = 0;
        for queue in self.bids.values() {
            for order in queue {
                if order.id > max_id { max_id = order.id; }
            }
        }
        for queue in self.asks.values() {
            for order in queue {
                if order.id > max_id { max_id = order.id; }
            }
        }
        for order in &self.stop_orders {
            if order.id > max_id { max_id = order.id; }
        }
        max_id
    }

    pub fn cancel_order(&mut self, order_id: u64) -> Result<(), &'static str> {
        // Search bids
        for (_, queue) in self.bids.iter_mut() {
            if let Some(pos) = queue.iter().position(|o| o.id == order_id) {
                queue.remove(pos);
                return Ok(());
            }
        }

        // Search asks
        for (_, queue) in self.asks.iter_mut() {
            if let Some(pos) = queue.iter().position(|o| o.id == order_id) {
                queue.remove(pos);
                return Ok(());
            }
        }

        // Search stop_orders
        if let Some(pos) = self.stop_orders.iter().position(|o| o.id == order_id) {
            self.stop_orders.remove(pos);
            return Ok(());
        }

        Err("Order not found")
    }

    fn extract_triggered_orders(&mut self) -> Vec<Order> {
        let mut triggered = Vec::new();
        if let Some(price) = self.last_traded_price {
            let mut remaining_stops = Vec::new();
            for order in self.stop_orders.drain(..) {
                if let Some(trigger_price) = order.trigger_price {
                    let is_triggered = match (order.order_type, order.side) {
                        // Stop Loss triggers: Buy when price >= trigger, Sell when price <= trigger
                        (OrderType::StopLoss | OrderType::StopLossLimit, Side::Buy) => price >= trigger_price,
                        (OrderType::StopLoss | OrderType::StopLossLimit, Side::Sell) => price <= trigger_price,
                        // Take Profit triggers: Buy when price <= trigger, Sell when price >= trigger
                        (OrderType::TakeProfit | OrderType::TakeProfitLimit, Side::Buy) => price <= trigger_price,
                        (OrderType::TakeProfit | OrderType::TakeProfitLimit, Side::Sell) => price >= trigger_price,
                        _ => false,
                    };
                    if is_triggered {
                        triggered.push(order);
                    } else {
                        remaining_stops.push(order);
                    }
                } else {
                    remaining_stops.push(order); // Should not happen, but safe
                }
            }
            self.stop_orders = remaining_stops;
        }
        triggered
    }

    pub fn process_order(&mut self, order: Order) -> Vec<Trade> {
        // Handle stop orders immediately by pushing them to the queue
        if matches!(
            order.order_type,
            OrderType::StopLoss | OrderType::StopLossLimit | OrderType::TakeProfit | OrderType::TakeProfitLimit
        ) {
            self.stop_orders.push(order);
            // Immediately check if it triggers against the current last_traded_price
            let triggered = self.extract_triggered_orders();
            let mut all_trades = Vec::new();
            for mut trigger in triggered {
                trigger.order_type = match trigger.order_type {
                    OrderType::StopLoss | OrderType::TakeProfit => OrderType::Market,
                    OrderType::StopLossLimit | OrderType::TakeProfitLimit => OrderType::Limit,
                    other => other,
                };
                all_trades.extend(self.process_order(trigger));
            }
            return all_trades;
        }

        let mut trades = Vec::new();
        let mut remaining_quantity = order.quantity;

        // Match against existing orders
        match order.side {
            Side::Buy => {
                let mut prices_to_remove = Vec::new();
                for (&price, queue) in self.asks.iter_mut() {
                    // For Market orders or Limit orders willing to pay this much
                    if order.order_type == OrderType::Market || order.price >= price {
                        while let Some(mut resting_order) = queue.pop_front() {
                            let match_quantity = std::cmp::min(remaining_quantity, resting_order.quantity);
                            trades.push(Trade {
                                maker_order_id: resting_order.id,
                                taker_order_id: order.id,
                                price,
                                quantity: match_quantity,
                            });
                            remaining_quantity -= match_quantity;
                            resting_order.quantity -= match_quantity;

                            if resting_order.quantity > 0 {
                                queue.push_front(resting_order); // Put it back if partially filled
                                break;
                            }

                            if remaining_quantity == 0 {
                                break;
                            }
                        }
                        if queue.is_empty() {
                            prices_to_remove.push(price);
                        }
                    } else {
                        break; // Ask price is higher than our limit buy price
                    }
                    if remaining_quantity == 0 {
                        break;
                    }
                }
                for price in prices_to_remove {
                    self.asks.remove(&price);
                }
            }
            Side::Sell => {
                let mut prices_to_remove = Vec::new();
                for (&price, queue) in self.bids.iter_mut().rev() { // rev() for highest bids first
                    if order.order_type == OrderType::Market || order.price <= price {
                        while let Some(mut resting_order) = queue.pop_front() {
                            let match_quantity = std::cmp::min(remaining_quantity, resting_order.quantity);
                            trades.push(Trade {
                                maker_order_id: resting_order.id,
                                taker_order_id: order.id,
                                price,
                                quantity: match_quantity,
                            });
                            remaining_quantity -= match_quantity;
                            resting_order.quantity -= match_quantity;

                            if resting_order.quantity > 0 {
                                queue.push_front(resting_order);
                                break;
                            }

                            if remaining_quantity == 0 {
                                break;
                            }
                        }
                        if queue.is_empty() {
                            prices_to_remove.push(price);
                        }
                    } else {
                        break; // Bid price is lower than our limit sell price
                    }
                    if remaining_quantity == 0 {
                        break;
                    }
                }
                for price in prices_to_remove {
                    self.bids.remove(&price);
                }
            }
        }

        // Add remaining order to book
        if remaining_quantity > 0 && order.order_type == OrderType::Limit {
            let mut resting_order = order;
            resting_order.quantity = remaining_quantity;
            match resting_order.side {
                Side::Buy => {
                    self.bids
                        .entry(resting_order.price)
                        .or_insert_with(VecDeque::new)
                        .push_back(resting_order);
                }
                Side::Sell => {
                    self.asks
                        .entry(resting_order.price)
                        .or_insert_with(VecDeque::new)
                        .push_back(resting_order);
                }
            }
        }

        if let Some(last_trade) = trades.last() {
            self.last_traded_price = Some(last_trade.price);
        }

        let triggered = self.extract_triggered_orders();
        for mut trigger in triggered {
            trigger.order_type = match trigger.order_type {
                OrderType::StopLoss | OrderType::TakeProfit => OrderType::Market,
                OrderType::StopLossLimit | OrderType::TakeProfitLimit => OrderType::Limit,
                other => other,
            };
            trades.extend(self.process_order(trigger));
        }

        trades
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_exact_match() {
        let mut ob = OrderBook::new();
        ob.process_order(Order { id: 1, order_type: OrderType::Limit, side: Side::Sell, price: 100, quantity: 10, trigger_price: None });
        
        let trades = ob.process_order(Order { id: 2, order_type: OrderType::Limit, side: Side::Buy, price: 100, quantity: 10, trigger_price: None });
        assert_eq!(trades.len(), 1);
        assert_eq!(trades[0].quantity, 10);
        assert_eq!(trades[0].price, 100);
        assert_eq!(ob.asks.len(), 0);
        assert_eq!(ob.bids.len(), 0);
        assert_eq!(ob.last_traded_price, Some(100));
    }

    #[test]
    fn test_partial_fill_resting_larger() {
        let mut ob = OrderBook::new();
        ob.process_order(Order { id: 1, order_type: OrderType::Limit, side: Side::Sell, price: 100, quantity: 20, trigger_price: None });
        
        let trades = ob.process_order(Order { id: 2, order_type: OrderType::Limit, side: Side::Buy, price: 100, quantity: 5, trigger_price: None });
        assert_eq!(trades.len(), 1);
        assert_eq!(trades[0].quantity, 5);
        
        assert_eq!(ob.asks.len(), 1);
        assert_eq!(ob.asks[&100][0].quantity, 15);
    }

    #[test]
    fn test_partial_fill_incoming_larger() {
        let mut ob = OrderBook::new();
        ob.process_order(Order { id: 1, order_type: OrderType::Limit, side: Side::Sell, price: 100, quantity: 5, trigger_price: None });
        
        let trades = ob.process_order(Order { id: 2, order_type: OrderType::Limit, side: Side::Buy, price: 100, quantity: 15, trigger_price: None });
        assert_eq!(trades.len(), 1);
        assert_eq!(trades[0].quantity, 5);
        
        assert_eq!(ob.asks.len(), 0);
        assert_eq!(ob.bids.len(), 1);
        assert_eq!(ob.bids[&100][0].quantity, 10);
    }
    
    #[test]
    fn test_market_order() {
        let mut ob = OrderBook::new();
        ob.process_order(Order { id: 1, order_type: OrderType::Limit, side: Side::Sell, price: 100, quantity: 10, trigger_price: None });
        ob.process_order(Order { id: 2, order_type: OrderType::Limit, side: Side::Sell, price: 110, quantity: 10, trigger_price: None });
        
        // Buy 15 at market
        let trades = ob.process_order(Order { id: 3, order_type: OrderType::Market, side: Side::Buy, price: 0, quantity: 15, trigger_price: None });
        
        assert_eq!(trades.len(), 2);
        assert_eq!(trades[0].price, 100);
        assert_eq!(trades[0].quantity, 10);
        assert_eq!(trades[1].price, 110);
        assert_eq!(trades[1].quantity, 5);
        
        assert_eq!(ob.asks.len(), 1);
        assert_eq!(ob.asks[&110][0].quantity, 5);
    }

    #[test]
    fn test_cancel_order() {
        let mut ob = OrderBook::new();
        ob.process_order(Order { id: 1, order_type: OrderType::Limit, side: Side::Buy, price: 100, quantity: 10, trigger_price: None });
        ob.process_order(Order { id: 2, order_type: OrderType::Limit, side: Side::Sell, price: 110, quantity: 5, trigger_price: None });

        assert!(ob.cancel_order(1).is_ok());
        assert_eq!(ob.bids[&100].len(), 0);

        assert!(ob.cancel_order(999).is_err());
    }

    #[test]
    fn test_stop_loss_trigger() {
        let mut ob = OrderBook::new();
        // Resting buy orders
        ob.process_order(Order { id: 1, order_type: OrderType::Limit, side: Side::Buy, price: 90, quantity: 10, trigger_price: None });
        
        // Add Stop Loss Sell when price drops to 95
        let sl_trades = ob.process_order(Order { id: 2, order_type: OrderType::StopLoss, side: Side::Sell, price: 0, quantity: 10, trigger_price: Some(95) });
        assert_eq!(sl_trades.len(), 0);
        assert_eq!(ob.stop_orders.len(), 1);

        // Trade occurs at 90 (below 95), which triggers the StopLoss Sell to become Market Sell
        let trigger_trades = ob.process_order(Order { id: 3, order_type: OrderType::Limit, side: Side::Sell, price: 90, quantity: 5, trigger_price: None });
        
        // The limit order creates 1 trade (id 3 matching id 1), putting price at 90.
        // The Stop Loss triggers, matching the remaining 5 of id 1.
        assert_eq!(trigger_trades.len(), 2); // 1 from normal match, 1 from triggered StopLoss
        assert_eq!(trigger_trades[0].maker_order_id, 1);
        assert_eq!(trigger_trades[0].taker_order_id, 3);
        assert_eq!(trigger_trades[1].maker_order_id, 1);
        assert_eq!(trigger_trades[1].taker_order_id, 2); // The SL order is the taker
        assert_eq!(ob.stop_orders.len(), 0);
    }
}
