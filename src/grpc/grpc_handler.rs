use std::sync::Arc;

use async_trait::async_trait;
use h2::server;
use http::{Response, StatusCode};

use crate::async_stream::AsyncStream;
use crate::client_proxy_selector::ClientProxySelector;
use crate::grpc::GrpcH2cTransport;
use crate::option_util::NoneOrOne;
use crate::tcp_handler::{TcpServerHandler, TcpServerSetupResult};

#[derive(Debug, Clone)]
pub struct GrpcServerTarget {
    pub service_name: String,
    pub handler: Arc<dyn TcpServerHandler>,
    pub override_proxy_provider: NoneOrOne<Arc<ClientProxySelector>>,
}

#[derive(Debug)]
pub struct GrpcTcpServerHandler {
    server_targets: Vec<GrpcServerTarget>,
}

impl GrpcTcpServerHandler {
    pub fn new(server_targets: Vec<GrpcServerTarget>) -> Self {
        Self { server_targets }
    }
}

#[async_trait]
impl TcpServerHandler for GrpcTcpServerHandler {
    async fn setup_server_stream(
        &self,
        server_stream: Box<dyn AsyncStream>,
    ) -> std::io::Result<TcpServerSetupResult> {
        let mut h2_conn = server::Builder::new()
            .max_header_list_size(2 * 1024)
            .handshake(server_stream)
            .await
            .map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "Not an HTTP/2 connection",
                )
            })?;

        let (request, mut respond) = match h2_conn.accept().await {
            Some(Ok(v)) => v,
            Some(Err(e)) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    format!("gRPC connection error: {}", e),
                ));
            }
            None => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "gRPC connection closed before first stream",
                ));
            }
        };

        if request.method() != http::Method::POST {
            let response = Response::builder()
                .status(StatusCode::METHOD_NOT_ALLOWED)
                .body(())
                .unwrap();
            let _ = respond.send_response(response, true);
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "gRPC requires POST method",
            ));
        }

        let request_path = request.uri().path().to_string();

        // 匹配 service_name
        // 路径格式应该是 /{service_name}/Tun
        let mut matched_target: Option<&GrpcServerTarget> = None;
        for target in self.server_targets.iter() {
            let expected_path = format!("/{}/Tun", target.service_name);
            if request_path.ends_with(&expected_path) {
                matched_target = Some(target);
                break;
            }
        }

        let target = matched_target.ok_or_else(|| {
            let response = Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(())
                .unwrap();
            let _ = respond.send_response(response, true);
            std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("No matching gRPC service for path: {}", request_path),
            )
        })?;

        // 发送响应
        let response = Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "application/grpc")
            .body(())
            .unwrap();

        let send_stream = respond.send_response(response, false).map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::Other,
                format!("Failed to send gRPC response: {}", e),
            )
        })?;

        let recv_stream = request.into_body();

        let transport = GrpcH2cTransport::new(recv_stream, send_stream);

        let server_targets = self.server_targets.clone();
        tokio::spawn(async move {
            loop {
                match h2_conn.accept().await {
                    Some(Ok((request, mut respond))) => {
                        if request.method() != http::Method::POST {
                            let response = Response::builder()
                                .status(StatusCode::METHOD_NOT_ALLOWED)
                                .body(())
                                .unwrap();
                            let _ = respond.send_response(response, true);
                            continue;
                        }

                        let path = request.uri().path().to_string();
                        let mut matched = false;

                        for target in server_targets.iter() {
                            let expected_path = format!("/{}/Tun", target.service_name);
                            if path.ends_with(&expected_path) {
                                matched = true;
                                let response = Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "application/grpc")
                                    .body(())
                                    .unwrap();

                                if let Ok(send_stream) = respond.send_response(response, false) {
                                    let recv_stream = request.into_body();
                                    let transport = GrpcH2cTransport::new(recv_stream, send_stream);
                                    
                                    let target_handler = target.handler.clone();
                                    let _ = target_handler
                                        .setup_server_stream(Box::new(transport))
                                        .await;
                                }
                                break;
                            }
                        }

                        if !matched {
                            let response = Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(())
                                .unwrap();
                            let _ = respond.send_response(response, true);
                        }
                    }
                    Some(Err(_)) | None => break,
                }
            }
        });

        let mut target_setup_result = target
            .handler
            .setup_server_stream(Box::new(transport))
            .await?;

        if target_setup_result.override_proxy_provider_unspecified()
            && !target.override_proxy_provider.is_unspecified()
        {
            target_setup_result.set_override_proxy_provider(target.override_proxy_provider.clone());
        }

        target_setup_result.set_need_initial_flush(true);

        Ok(target_setup_result)
    }
}
