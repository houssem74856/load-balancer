use arc_swap::ArcSwap;
use http_body_util::combinators::BoxBody;
use hyper::body::Bytes;
use hyper::client::conn::http1::SendRequest;
use hyper_util::rt::TokioIo;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::TcpStream;
use tracing::{Instrument, debug, info_span, instrument, warn};

pub struct PooledConnection {
    sender: SendRequest<BoxBody<Bytes, hyper::Error>>,
    last_used: Instant,
}

pub struct ConnectionPools {
    pub pools: ArcSwap<Arc<HashMap<String, Arc<Mutex<Vec<PooledConnection>>>>>>,
    max_idle_per_host: usize,
    idle_timeout: Duration,
}

impl ConnectionPools {
    pub fn new(
        max_idle_per_host: usize,
        idle_timeout: Duration,
        backends_addresses: Vec<&str>,
    ) -> Self {
        let mut pools = HashMap::new();

        for addr in backends_addresses {
            pools.insert(addr.to_string(), Arc::new(Mutex::new(Vec::new())));
        }

        ConnectionPools {
            pools: ArcSwap::from_pointee(Arc::new(pools)),
            max_idle_per_host,
            idle_timeout,
        }
    }

    #[instrument(skip_all, fields(backend = %backend_addr))]
    pub async fn get_connection(
        &self,
        backend_addr: &str,
    ) -> Result<SendRequest<BoxBody<Bytes, hyper::Error>>, Box<dyn std::error::Error + Send + Sync>>
    {
        let pools_guard = self.pools.load();
        let connections_mutex = pools_guard.get(backend_addr).ok_or_else(
            || -> Box<dyn std::error::Error + Send + Sync> {
                format!("no connection pool for backend '{}'", backend_addr).into()
            },
        )?;
        /*note:
        problem: was holding mutex accross an async call (sender.ready().await) which would block other requests from accessing the vec.
        solution: drop right after poping a connection then testing if it is ready separately if it isn't then reacuire the lock again,
        */
        let mut option_pooled_connection = {
            let mut connections = connections_mutex.lock().unwrap();
            let before = connections.len();
            connections.retain(|c| c.last_used.elapsed() < self.idle_timeout);
            let evicted = before - connections.len();
            if evicted > 0 {
                debug!(evicted, "evicted idle connections from pool");
            }
            connections.pop()
        };

        while let Some(mut pooled) = option_pooled_connection {
            match pooled.sender.ready().await {
                Ok(_) => {
                    debug!("reusing pooled connection");
                    return Ok(pooled.sender);
                }
                Err(e) => {
                    debug!(error = %e, "pooled connection not ready, discarding");
                }
            }

            option_pooled_connection = {
                let mut connections = connections_mutex.lock().unwrap();
                connections.pop()
            };
        }

        let stream = tokio::time::timeout(Duration::from_secs(3), TcpStream::connect(backend_addr))
            .await??;
        let io = TokioIo::new(stream);
        let (sender, conn) = hyper::client::conn::http1::handshake(io).await?;
        debug!("opened new connection");

        /*this task lives as long as the pooled connection, and the connection is reused by many
        requests, so using the per request span is wrong, instead we use a per backend one*/
        let conn_span = info_span!("backend_connection", backend = %backend_addr);
        tokio::task::spawn(
            async move {
                if let Err(err) = conn.await {
                    warn!(error = ?err, "backend connection failed");
                }
            }
            .instrument(conn_span),
        );

        Ok(sender)
    }

    pub fn return_connection(
        &self,
        backend_addr: &String,
        sender: SendRequest<BoxBody<Bytes, hyper::Error>>,
    ) {
        if let Some(connections_mutex) = self.pools.load().get(backend_addr) {
            let mut connections = connections_mutex.lock().unwrap();

            if connections.len() < self.max_idle_per_host {
                connections.push(PooledConnection {
                    sender,
                    last_used: Instant::now(),
                });
                debug!(backend = %backend_addr, idle = connections.len(), "returned connection to pool");
            } else {
                debug!(backend = %backend_addr, max = self.max_idle_per_host, "pool full, dropping connection");
            }
        }
    }

    pub fn empty_backend_connections(&self, backend_addr: &String) {
        if let Some(connections_mutex) = self.pools.load().get(backend_addr) {
            let mut connections = connections_mutex.lock().unwrap();
            let dropped = connections.len();
            connections.clear();
            debug!(backend = %backend_addr, dropped, "emptied connection pool");
        }
    }

    pub fn idle_count(&self, backend_addr: &str) -> usize {
        self.pools
            .load()
            .get(backend_addr)
            .map_or(0, |c| c.lock().unwrap().len())
    }
}
