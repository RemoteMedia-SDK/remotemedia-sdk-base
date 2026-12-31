//! Python TelephonyServer implementation
//!
//! Implements a native SIP/RTP telephony gateway wrapper in PyO3 that runs
//! async loops and links calls dynamically to RemoteMedia pipelines.

use super::config::TelephonyServerConfig;
use pyo3::prelude::*;
use pyo3::types::PyAny;
use pyo3_async_runtimes::tokio::future_into_py;
use remotemedia_core::manifest::{self, Manifest};
use remotemedia_core::transport::PipelineExecutor;
use remotemedia_telephony::{SipServer, TelephonyTransportConfig};
#[cfg(feature = "grpc")]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tracing::info;

/// How long callers' phones may take to confirm the goodbye at shutdown.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(3);

/// Native SIP/RTP Telephony Server for Python
///
/// Binds a SIP signaling UDP socket, accepts inbound calls from Twilio/SBCs,
/// and dynamically runs pipeline execution instances per call session.
#[pyclass]
pub struct TelephonyServer {
    gateway: Arc<Gateway>,
}

/// What the server runs, usable without the GIL.
struct Gateway {
    config: TelephonyTransportConfig,
    /// Port of the gRPC control plane, if it is to run.
    #[cfg_attr(not(feature = "grpc"), allow(dead_code))]
    control_plane_port: Option<u16>,
    manifest: Arc<Manifest>,
    executor: Arc<PipelineExecutor>,
    running: Mutex<Option<Running>>,
}

/// A started server.
struct Running {
    sip: SipServer,
    #[cfg(feature = "grpc")]
    control_plane: Option<(Arc<AtomicBool>, tokio::task::JoinHandle<()>)>,
}

fn runtime_error(what: &str, error: impl std::fmt::Display) -> PyErr {
    pyo3::exceptions::PyRuntimeError::new_err(format!("{what}: {error}"))
}

impl Gateway {
    /// Start answering calls. Nothing happens if it already does.
    async fn start(&self) -> PyResult<()> {
        let mut running = self.running.lock().await;
        if running.is_some() {
            return Ok(());
        }
        let sip = SipServer::bind(self.config.clone(), Arc::clone(&self.executor))
            .await
            .map_err(|e| runtime_error("Failed to start the SIP server", e))?;
        info!(
            "Telephony Python Gateway listening on SIP UDP {}",
            sip.local_addr()
        );
        #[cfg(feature = "grpc")]
        let control_plane = self
            .control_plane_port
            .map(|port| self.start_control_plane(port))
            .transpose()?;

        let answering = sip.clone();
        let manifest = Arc::clone(&self.manifest);
        tokio::spawn(async move { answering.answer_all(manifest).await });
        *running = Some(Running {
            sip,
            #[cfg(feature = "grpc")]
            control_plane,
        });
        Ok(())
    }

    #[cfg(feature = "grpc")]
    fn start_control_plane(
        &self,
        port: u16,
    ) -> PyResult<(Arc<AtomicBool>, tokio::task::JoinHandle<()>)> {
        let config = remotemedia_grpc::ServiceConfig {
            bind_address: format!("0.0.0.0:{port}"),
            ..Default::default()
        };
        let server = remotemedia_grpc::GrpcServer::new(config, Arc::clone(&self.executor))
            .map_err(|e| runtime_error("Failed to construct gRPC server", e))?;
        info!("Starting gRPC Control Plane on 0.0.0.0:{port}");
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = Arc::clone(&stop);
        let handle = tokio::spawn(async move {
            if let Err(e) = server.serve_with_shutdown_flag(stopped).await {
                tracing::error!("gRPC server error: {}", e);
            }
        });
        Ok((stop, handle))
    }

    /// Hang up every call and stop.
    async fn stop(&self) {
        let Some(running) = self.running.lock().await.take() else {
            return;
        };
        running.sip.shutdown(SHUTDOWN_GRACE).await;
        #[cfg(feature = "grpc")]
        if let Some((stop, handle)) = running.control_plane {
            stop.store(true, Ordering::SeqCst);
            let _ = handle.await;
            info!("gRPC Control Plane stopped.");
        }
    }
}

#[pymethods]
impl TelephonyServer {
    /// Create a new Telephony gateway server
    ///
    /// Args:
    ///     config: TelephonyServerConfig instance
    ///
    /// Returns:
    ///     TelephonyServer instance
    #[staticmethod]
    fn create(py: Python<'_>, config: TelephonyServerConfig) -> PyResult<Py<TelephonyServer>> {
        let manifest = manifest::parse(&config.manifest_json).map_err(|e| {
            pyo3::exceptions::PyValueError::new_err(format!("Invalid manifest: {}", e))
        })?;
        manifest::validate(&manifest).map_err(|e| {
            pyo3::exceptions::PyValueError::new_err(format!("Manifest validation failed: {}", e))
        })?;
        let executor = PipelineExecutor::new()
            .map_err(|e| runtime_error("Failed to build PipelineExecutor", e))?;
        let gateway = Gateway {
            config: config.to_core_config()?,
            control_plane_port: config.control_plane_port,
            manifest: Arc::new(manifest),
            executor: Arc::new(executor),
            running: Mutex::new(None),
        };
        Py::new(
            py,
            TelephonyServer {
                gateway: Arc::new(gateway),
            },
        )
    }

    /// Start the telephony signaling and media gateway loops
    fn start<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let gateway = Arc::clone(&self.gateway);
        future_into_py(py, async move { gateway.start().await })
    }

    /// Shutdown the server and tear down all active call legs gracefully
    fn shutdown<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let gateway = Arc::clone(&self.gateway);
        future_into_py(py, async move {
            gateway.stop().await;
            Ok(())
        })
    }

    /// Context manager support: async with server
    fn __aenter__<'py>(slf: Py<Self>, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let gateway = Arc::clone(&slf.borrow(py).gateway);
        future_into_py(py, async move {
            gateway.start().await?;
            Ok(slf)
        })
    }

    /// Context manager support: cleanup on exit
    #[pyo3(signature = (_exc_type=None, _exc_val=None, _exc_tb=None))]
    fn __aexit__<'py>(
        &self,
        py: Python<'py>,
        _exc_type: Option<Bound<'py, PyAny>>,
        _exc_val: Option<Bound<'py, PyAny>>,
        _exc_tb: Option<Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let gateway = Arc::clone(&self.gateway);
        future_into_py(py, async move {
            gateway.stop().await;
            Ok(false) // Don't suppress exceptions
        })
    }
}
