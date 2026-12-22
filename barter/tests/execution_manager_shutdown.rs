use std::sync::Arc;
use std::time::Duration;

use barter::execution::manager::ExecutionManager;
use barter::execution::request::ExecutionRequest;
use barter::system::config::InstrumentConfig;
use barter_execution::AccountEventKind;
use barter_execution::balance::AssetBalance;
use barter_execution::client::ExecutionClient;
use barter_execution::error::{
    ConnectivityError, OrderError, UnindexedClientError, UnindexedOrderError,
};
use barter_execution::indexer::AccountEventIndexer;
use barter_execution::map::ExecutionInstrumentMap;
use barter_execution::order::id::{ClientOrderId, OrderId, StrategyId};
use barter_execution::order::request::{
    OrderRequestCancel, OrderRequestOpen, RequestCancel, RequestOpen, UnindexedOrderResponseCancel,
};
use barter_execution::order::state::{
    ActiveOrderState, Cancelled, InactiveOrderState, Open, OrderState,
};
use barter_execution::order::{Offset, Order, OrderKey, OrderKind, TimeInForce};
use barter_execution::trade::Trade;
use barter_execution::{UnindexedAccountEvent, UnindexedAccountSnapshot};
use barter_instrument::asset::{Asset, QuoteAsset, name::AssetNameExchange};
use barter_instrument::exchange::{ExchangeId, ExchangeIndex};
use barter_instrument::index::IndexedInstruments;
use barter_instrument::instrument::kind::InstrumentKind;
use barter_instrument::instrument::kind::future::FutureContract;
use barter_instrument::instrument::name::InstrumentNameExchange;
use barter_instrument::instrument::quote::InstrumentQuoteAsset;
use barter_instrument::instrument::{Instrument, InstrumentIndex};
use barter_instrument::{Keyed, Side, Underlying};
use barter_integration::channel::{Tx, mpsc_unbounded};
use chrono::{DateTime, TimeZone, Utc};
use futures::stream::BoxStream;
use rust_decimal::Decimal;
use tokio::sync::Notify;

#[derive(Debug, Clone)]
struct SlowOpenFastCancelClient {
    open_delay: Duration,
    cancel_delay: Duration,
    cancel_done: Arc<Notify>,
}

impl ExecutionClient for SlowOpenFastCancelClient {
    const EXCHANGE: ExchangeId = ExchangeId::Mock;
    type Config = ();
    type AccountStream = BoxStream<'static, UnindexedAccountEvent>;

    fn new(_: Self::Config) -> Self {
        Self {
            open_delay: Duration::from_millis(300),
            cancel_delay: Duration::ZERO,
            cancel_done: Arc::new(Notify::new()),
        }
    }

    async fn account_snapshot(
        &self,
        _: &[AssetNameExchange],
        _: &[InstrumentNameExchange],
    ) -> Result<UnindexedAccountSnapshot, UnindexedClientError> {
        Ok(UnindexedAccountSnapshot {
            exchange: ExchangeId::Mock,
            balances: Vec::new(),
            instruments: Vec::new(),
        })
    }

    async fn account_stream(
        &self,
        _: &[AssetNameExchange],
        _: &[InstrumentNameExchange],
    ) -> Result<Self::AccountStream, UnindexedClientError> {
        Ok(Box::pin(futures::stream::empty()))
    }

    async fn cancel_order(
        &self,
        request: OrderRequestCancel<ExchangeId, &InstrumentNameExchange>,
    ) -> Option<UnindexedOrderResponseCancel> {
        if !self.cancel_delay.is_zero() {
            tokio::time::sleep(self.cancel_delay).await;
        }
        self.cancel_done.notify_one();
        Some(UnindexedOrderResponseCancel {
            key: OrderKey {
                exchange: request.key.exchange,
                instrument: request.key.instrument.clone(),
                strategy: request.key.strategy,
                cid: request.key.cid,
            },
            state: Ok(Cancelled {
                id: OrderId::new("cancelled-1"),
                time_exchange: Utc::now(),
            }),
        })
    }

    async fn open_order(
        &self,
        request: OrderRequestOpen<ExchangeId, &InstrumentNameExchange>,
    ) -> Option<Order<ExchangeId, InstrumentNameExchange, Result<Open, UnindexedOrderError>>> {
        tokio::time::sleep(self.open_delay).await;
        Some(Order {
            key: OrderKey {
                exchange: request.key.exchange,
                instrument: request.key.instrument.clone(),
                strategy: request.key.strategy,
                cid: request.key.cid,
            },
            side: request.state.side,
            price: request.state.price,
            quantity: request.state.quantity,
            kind: request.state.kind,
            time_in_force: request.state.time_in_force,
            state: Ok(Open {
                id: OrderId::new("open-1"),
                time_exchange: Utc::now(),
                filled_quantity: Decimal::ZERO,
            }),
        })
    }

    async fn fetch_balances(
        &self,
        _: &[AssetNameExchange],
    ) -> Result<Vec<AssetBalance<AssetNameExchange>>, UnindexedClientError> {
        Ok(Vec::new())
    }

    async fn fetch_open_orders(
        &self,
        _: &[InstrumentNameExchange],
    ) -> Result<Vec<Order<ExchangeId, InstrumentNameExchange, Open>>, UnindexedClientError> {
        Ok(Vec::new())
    }

    async fn fetch_trades(
        &self,
        _: DateTime<Utc>,
    ) -> Result<Vec<Trade<QuoteAsset, InstrumentNameExchange>>, UnindexedClientError> {
        Ok(Vec::new())
    }
}

#[tokio::test]
async fn shutdown_drains_cancels_concurrently_with_slow_opens() {
    let instrument_config = InstrumentConfig {
        exchange: ExchangeId::Mock,
        name_exchange: InstrumentNameExchange::from("rb2610"),
        underlying: Underlying {
            base: AssetNameExchange::from("rb"),
            quote: AssetNameExchange::from("cny"),
        },
        quote: InstrumentQuoteAsset::UnderlyingQuote,
        kind: InstrumentKind::Future(FutureContract {
            contract_size: Decimal::from(10),
            settlement_asset: AssetNameExchange::from("cny"),
            expiry: Utc.with_ymd_and_hms(2026, 10, 15, 7, 0, 0).unwrap(),
        }),
        spec: None,
    };
    let instrument: Instrument<ExchangeId, Asset> = instrument_config.into();
    let instruments = IndexedInstruments::new(vec![instrument]);
    let map = Arc::new(ExecutionInstrumentMap::new(
        Keyed::new(ExchangeIndex(0), ExchangeId::Mock),
        &instruments,
    ));
    let indexer = AccountEventIndexer::new(map);

    let (req_tx, req_rx) = mpsc_unbounded();
    let (resp_tx, mut resp_rx) = mpsc_unbounded();
    let client = Arc::new(SlowOpenFastCancelClient {
        open_delay: Duration::from_millis(300),
        cancel_delay: Duration::ZERO,
        cancel_done: Arc::new(Notify::new()),
    });

    req_tx
        .send(ExecutionRequest::Open(OrderRequestOpen {
            key: OrderKey {
                exchange: ExchangeIndex(0),
                instrument: InstrumentIndex(0),
                strategy: StrategyId::unknown(),
                cid: ClientOrderId::new("open-cid"),
            },
            state: RequestOpen {
                side: Side::Buy,
                price: Decimal::from(3500),
                quantity: Decimal::ONE,
                kind: OrderKind::Limit,
                time_in_force: TimeInForce::GoodUntilEndOfDay,
                offset: Offset::Open,
            },
        }))
        .unwrap();
    req_tx
        .send(ExecutionRequest::Cancel(OrderRequestCancel {
            key: OrderKey {
                exchange: ExchangeIndex(0),
                instrument: InstrumentIndex(0),
                strategy: StrategyId::unknown(),
                cid: ClientOrderId::new("cancel-cid"),
            },
            state: RequestCancel::new(Some(OrderId::new("open-cid"))),
        }))
        .unwrap();
    req_tx.send(ExecutionRequest::Shutdown).unwrap();

    let manager = ExecutionManager::new(
        req_rx.into_stream(),
        Duration::from_millis(120),
        resp_tx,
        client,
        indexer,
    );
    manager.run().await;

    let mut saw_cancel_ok = false;
    let mut saw_open_timeout = false;
    while let Some(event) = resp_rx.rx.recv().await {
        let barter_execution::AccountEvent { kind, .. } = match event {
            barter::execution::AccountStreamEvent::Item(item) => item,
            barter::execution::AccountStreamEvent::Reconnecting(_) => continue,
        };
        match kind {
            AccountEventKind::OrderCancelled(resp) => {
                assert!(
                    resp.state.is_ok(),
                    "cancel must not time out behind slow open: {:?}",
                    resp.state
                );
                saw_cancel_ok = true;
            }
            AccountEventKind::OrderSnapshot(snapshot) => {
                assert!(matches!(
                    snapshot.value().state,
                    OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Connectivity(
                        ConnectivityError::Timeout
                    )))
                ));
                saw_open_timeout = true;
            }
            _ => {}
        }
    }
    assert!(
        saw_cancel_ok,
        "expected successful cancel response during shutdown"
    );
    assert!(
        saw_open_timeout,
        "expected timed-out open response during shutdown"
    );
}

fn test_indexer() -> AccountEventIndexer {
    let instrument_config = InstrumentConfig {
        exchange: ExchangeId::Mock,
        name_exchange: InstrumentNameExchange::from("rb2610"),
        underlying: Underlying {
            base: AssetNameExchange::from("rb"),
            quote: AssetNameExchange::from("cny"),
        },
        quote: InstrumentQuoteAsset::UnderlyingQuote,
        kind: InstrumentKind::Future(FutureContract {
            contract_size: Decimal::from(10),
            settlement_asset: AssetNameExchange::from("cny"),
            expiry: Utc.with_ymd_and_hms(2026, 10, 15, 7, 0, 0).unwrap(),
        }),
        spec: None,
    };
    let instrument: Instrument<ExchangeId, Asset> = instrument_config.into();
    let instruments = IndexedInstruments::new(vec![instrument]);
    let map = Arc::new(ExecutionInstrumentMap::new(
        Keyed::new(ExchangeIndex(0), ExchangeId::Mock),
        &instruments,
    ));
    AccountEventIndexer::new(map)
}

#[tokio::test]
async fn shutdown_drains_fast_open_concurrently_with_slow_cancel() {
    let indexer = test_indexer();
    let (req_tx, req_rx) = mpsc_unbounded();
    let (resp_tx, mut resp_rx) = mpsc_unbounded();
    let client = Arc::new(SlowOpenFastCancelClient {
        open_delay: Duration::ZERO,
        cancel_delay: Duration::from_millis(300),
        cancel_done: Arc::new(Notify::new()),
    });

    req_tx
        .send(ExecutionRequest::Cancel(OrderRequestCancel {
            key: OrderKey {
                exchange: ExchangeIndex(0),
                instrument: InstrumentIndex(0),
                strategy: StrategyId::unknown(),
                cid: ClientOrderId::new("cancel-cid"),
            },
            state: RequestCancel::new(Some(OrderId::new("open-cid"))),
        }))
        .unwrap();
    req_tx
        .send(ExecutionRequest::Open(OrderRequestOpen {
            key: OrderKey {
                exchange: ExchangeIndex(0),
                instrument: InstrumentIndex(0),
                strategy: StrategyId::unknown(),
                cid: ClientOrderId::new("open-cid"),
            },
            state: RequestOpen {
                side: Side::Buy,
                price: Decimal::from(3500),
                quantity: Decimal::ONE,
                kind: OrderKind::Limit,
                time_in_force: TimeInForce::GoodUntilEndOfDay,
                offset: Offset::Open,
            },
        }))
        .unwrap();
    req_tx.send(ExecutionRequest::Shutdown).unwrap();

    let manager = ExecutionManager::new(
        req_rx.into_stream(),
        Duration::from_millis(120),
        resp_tx,
        client,
        indexer,
    );
    manager.run().await;

    let mut saw_open_ok = false;
    let mut saw_cancel_timeout = false;
    while let Some(event) = resp_rx.rx.recv().await {
        let barter_execution::AccountEvent { kind, .. } = match event {
            barter::execution::AccountStreamEvent::Item(item) => item,
            barter::execution::AccountStreamEvent::Reconnecting(_) => continue,
        };
        match kind {
            AccountEventKind::OrderSnapshot(snapshot) => {
                assert!(
                    matches!(
                        snapshot.value().state,
                        OrderState::Active(ActiveOrderState::Open(_))
                    ),
                    "fast open must not time out behind slow cancel: {:?}",
                    snapshot.value().state
                );
                saw_open_ok = true;
            }
            AccountEventKind::OrderCancelled(resp) => {
                assert!(matches!(
                    resp.state,
                    Err(OrderError::Connectivity(ConnectivityError::Timeout))
                ));
                saw_cancel_timeout = true;
            }
            _ => {}
        }
    }
    assert!(
        saw_open_ok,
        "expected successful open response during shutdown"
    );
    assert!(
        saw_cancel_timeout,
        "expected timed-out cancel response during shutdown"
    );
}

#[tokio::test]
async fn shutdown_completes_when_response_receiver_is_dropped() {
    let indexer = test_indexer();
    let (req_tx, req_rx) = mpsc_unbounded();
    let (resp_tx, resp_rx) = mpsc_unbounded();
    let cancel_done = Arc::new(Notify::new());
    let client = Arc::new(SlowOpenFastCancelClient {
        open_delay: Duration::from_millis(30),
        cancel_delay: Duration::from_millis(20),
        cancel_done: Arc::clone(&cancel_done),
    });

    req_tx
        .send(ExecutionRequest::Open(OrderRequestOpen {
            key: OrderKey {
                exchange: ExchangeIndex(0),
                instrument: InstrumentIndex(0),
                strategy: StrategyId::unknown(),
                cid: ClientOrderId::new("open-cid"),
            },
            state: RequestOpen {
                side: Side::Buy,
                price: Decimal::from(3500),
                quantity: Decimal::ONE,
                kind: OrderKind::Limit,
                time_in_force: TimeInForce::GoodUntilEndOfDay,
                offset: Offset::Open,
            },
        }))
        .unwrap();
    req_tx
        .send(ExecutionRequest::Cancel(OrderRequestCancel {
            key: OrderKey {
                exchange: ExchangeIndex(0),
                instrument: InstrumentIndex(0),
                strategy: StrategyId::unknown(),
                cid: ClientOrderId::new("cancel-cid"),
            },
            state: RequestCancel::new(Some(OrderId::new("open-cid"))),
        }))
        .unwrap();
    drop(resp_rx);
    req_tx.send(ExecutionRequest::Shutdown).unwrap();

    let manager = ExecutionManager::new(
        req_rx.into_stream(),
        Duration::from_millis(200),
        resp_tx,
        client,
        indexer,
    );
    tokio::time::timeout(Duration::from_secs(2), manager.run())
        .await
        .expect("shutdown must drain and exit cleanly even when response_rx is closed");
}
