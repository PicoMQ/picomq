use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use kafka_protocol::messages::{ApiKey, RequestHeader};
use kafka_protocol::protocol::{StrBytes, encode_request_header_into_buffer};
use picomq_server::PicoNode;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, aws_lc_rs};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, SignatureScheme};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use crate::KafkaError;
use crate::dispatch::RequestContext;
use crate::frame::{read_frame, write_frame};

const PROBE_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_ANSWER_BYTES: usize = 64 * 1024;

/// Asks an address whether it reaches this node.
///
/// No Kafka answer names the node that gave it. So the request names the
/// node it is for, as its client id, and the node that receives a request
/// naming itself records that it arrived. The handler of `ApiVersions` has
/// to call `record`, or the address never counts as reaching the node.
pub struct Probe {
    address: String,
    client_id: String,
    request: Bytes,
    tls: [bool; 2],
    connector: Option<TlsConnector>,
    arrived: AtomicBool,
}

impl Probe {
    /// `tls` is whether the node's own listener speaks TLS. A load balancer
    /// at the address may add TLS or take it away, so the other way is
    /// tried as well.
    pub fn new(node: &PicoNode, address: &str, tls: bool) -> Self {
        let proposer = node.metadata().proposer();
        let client_id = format!("picomq-node-{}-{}", proposer.node_id, proposer.node_epoch);

        Self {
            address: address.to_owned(),
            request: request(&client_id),
            client_id,
            tls: [tls, !tls],
            connector: connector(),
            arrived: AtomicBool::new(false),
        }
    }

    pub async fn answers(&self) -> bool {
        for tls in self.tls {
            let _ = tokio::time::timeout(PROBE_TIMEOUT, self.ask(tls)).await;

            if self.arrived.load(Ordering::Relaxed) {
                return true;
            }
        }
        false
    }

    pub(crate) fn record(&self, req: &RequestContext) {
        if req.client_id.as_deref() == Some(self.client_id.as_str()) {
            self.arrived.store(true, Ordering::Relaxed);
        }
    }

    async fn ask(&self, tls: bool) -> Result<(), KafkaError> {
        let socket = TcpStream::connect(&self.address).await?;
        if !tls {
            return exchange(socket, &self.request).await;
        }

        let invalid = |reason: &str| std::io::Error::new(std::io::ErrorKind::InvalidInput, reason);
        let connector = self
            .connector
            .as_ref()
            .ok_or_else(|| invalid("no tls client"))?;
        let name = ServerName::try_from(host(&self.address).to_owned())
            .map_err(|_| invalid("the address has no host name"))?;
        let stream = connector.connect(name, socket).await?;

        exchange(stream, &self.request).await
    }
}

async fn exchange(
    mut stream: impl AsyncRead + AsyncWrite + Unpin,
    request: &[u8],
) -> Result<(), KafkaError> {
    write_frame(&mut stream, request, PROBE_TIMEOUT).await?;
    read_frame(&mut stream, MAX_ANSWER_BYTES, PROBE_TIMEOUT).await?;
    Ok(())
}

fn request(client_id: &str) -> Bytes {
    let header = RequestHeader::default()
        .with_request_api_key(ApiKey::ApiVersions as i16)
        .with_request_api_version(0)
        .with_client_id(Some(StrBytes::from_string(client_id.to_owned())));
    let mut frame = BytesMut::new();
    encode_request_header_into_buffer(&mut frame, &header)
        .expect("a request header with a short client id encodes");

    frame.freeze()
}

fn host(address: &str) -> &str {
    let host = address.rsplit_once(':').map_or(address, |(host, _)| host);

    host.trim_start_matches('[').trim_end_matches(']')
}

// The certificate is not verified. The request carries no credential and
// nothing in the answer is believed: the address counts only when the
// request arrives at this node. Verifying would make a node with a private
// certificate wait out the limit at each start unless it was also told to
// trust itself.
fn connector() -> Option<TlsConnector> {
    let provider = Arc::new(aws_lc_rs::default_provider());
    let config = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .ok()?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(NoVerifier(provider)))
        .with_no_client_auth();

    Some(TlsConnector::from(Arc::new(config)))
}

#[derive(Debug)]
struct NoVerifier(Arc<CryptoProvider>);

impl ServerCertVerifier for NoVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _certificate: &CertificateDer<'_>,
        _signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _certificate: &CertificateDer<'_>,
        _signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_host_of_an_address_has_no_port_and_no_brackets() {
        assert_eq!(host("kafka.example:9092"), "kafka.example");
        assert_eq!(host("10.0.0.7:9092"), "10.0.0.7");
        assert_eq!(host("[::1]:9092"), "::1");
        assert_eq!(host("kafka.example"), "kafka.example");
    }
}
