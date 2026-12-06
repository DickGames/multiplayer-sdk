//! Authenticated worker lanes. Each endpoint runs one fixed role. The peer
//! cannot select a command, arguments, environment, or executable. Use a
//! dedicated client CA whose certificates authorize this computation.
use std::{
    fs::File,
    io::{self, BufReader},
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    process::Command,
    sync::{Mutex, Semaphore, oneshot},
    time::{sleep, timeout},
};
use tokio_rustls::{
    TlsAcceptor, TlsConnector,
    rustls::{
        self, ClientConfig, RootCertStore, ServerConfig,
        pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject},
        server::WebPkiClientVerifier,
    },
};

pub struct Identity {
    roots: RootCertStore,
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
}
impl Identity {
    /// PEM files. Trust only the supplied roots, never the public system store.
    pub fn load(ca: &Path, certificate: &Path, key: &Path) -> anyhow::Result<Self> {
        let mut roots = RootCertStore::empty();
        for cert in CertificateDer::pem_reader_iter(BufReader::new(File::open(ca)?)) {
            roots.add(cert?)?
        }
        anyhow::ensure!(!roots.is_empty(), "empty peer trust store");
        let chain = CertificateDer::pem_reader_iter(BufReader::new(File::open(certificate)?))
            .collect::<Result<Vec<_>, _>>()?;
        let key = PrivateKeyDer::from_pem_file(key)?;
        Ok(Self { roots, chain, key })
    }
    pub fn connector(self) -> anyhow::Result<Connector> {
        let config = ClientConfig::builder_with_provider(provider())
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_root_certificates(self.roots)
            .with_client_auth_cert(self.chain, self.key)?;
        Ok(Connector(TlsConnector::from(Arc::new(config))))
    }
    fn acceptor(self) -> anyhow::Result<TlsAcceptor> {
        let verifier =
            WebPkiClientVerifier::builder_with_provider(Arc::new(self.roots), provider())
                .build()?;
        let config = ServerConfig::builder_with_provider(provider())
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_client_cert_verifier(verifier)
            .with_single_cert(self.chain, self.key)?;
        Ok(TlsAcceptor::from(Arc::new(config)))
    }
}
fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}
#[derive(Clone)]
pub struct Connector(TlsConnector);
pub(crate) type Socket = tokio_rustls::client::TlsStream<TcpStream>;
fn greeting(build: [u8; 32], role: &str) -> io::Result<Vec<u8>> {
    let n = u8::try_from(role.len()).map_err(|_| io::ErrorKind::InvalidInput)?;
    let mut bytes = b"DG-LANE\x01".to_vec();
    bytes.extend(build);
    bytes.push(n);
    bytes.extend(role.as_bytes());
    Ok(bytes)
}
pub(crate) struct Lane {
    endpoint: String,
    name: ServerName<'static>,
    connector: Connector,
    hello: Arc<Vec<u8>>,
    pending: Mutex<Option<oneshot::Receiver<Socket>>>,
}
impl Lane {
    pub(crate) fn new(
        endpoint: String,
        connector: Connector,
        build: [u8; 32],
        role: &str,
    ) -> anyhow::Result<Self> {
        let (host, port) = endpoint
            .rsplit_once(':')
            .ok_or_else(|| anyhow::anyhow!("expected host:port"))?;
        anyhow::ensure!(port.parse::<u16>()? > 0, "invalid port");
        let host = host
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .unwrap_or(host);
        let name = ServerName::try_from(host.to_owned())?;
        Ok(Self {
            endpoint,
            name,
            connector,
            hello: Arc::new(greeting(build, role)?),
            pending: Mutex::new(None),
        })
    }
    // A short publication deadline may expire during DNS or TLS. Keep one
    // connection attempt alive across retries. Dropping the pool cancels it.
    pub(crate) async fn connect(&self) -> io::Result<Socket> {
        let mut pending = self.pending.lock().await;
        if let Some(rx) = pending.as_mut() {
            // Once a caller has exhausted its budget, keep subsequent game
            // ticks local while the same background handshake is pending.
            return match rx.try_recv() {
                Ok(socket) => {
                    *pending = None;
                    Ok(socket)
                }
                Err(oneshot::error::TryRecvError::Empty) => Err(io::ErrorKind::WouldBlock.into()),
                Err(oneshot::error::TryRecvError::Closed) => {
                    *pending = None;
                    Err(io::ErrorKind::ConnectionAborted.into())
                }
            };
        }
        let (tx, rx) = oneshot::channel();
        tokio::spawn(dial(
            tx,
            self.endpoint.clone(),
            self.name.clone(),
            self.connector.0.clone(),
            self.hello.clone(),
        ));
        let rx = pending.insert(rx);
        let result = rx.await;
        *pending = None;
        result.map_err(|_| io::ErrorKind::ConnectionAborted.into())
    }
}

async fn dial(
    mut tx: oneshot::Sender<Socket>,
    addr: String,
    name: ServerName<'static>,
    tls: TlsConnector,
    hello: Arc<Vec<u8>>,
) {
    let mut backoff = 100;
    loop {
        let attempt = async {
            let tcp = TcpStream::connect(&addr).await?;
            tcp.set_nodelay(true)?;
            let mut socket = tls.connect(name.clone(), tcp).await?;
            socket.write_all(&hello).await?;
            socket.flush().await?;
            if socket.read_u8().await? != 1 {
                return Err(io::ErrorKind::InvalidData.into());
            }
            Ok::<_, io::Error>(socket)
        };
        let result = tokio::select! {
            _=tx.closed()=>return,
            result=timeout(Duration::from_secs(5),attempt)=>result,
        };
        match result {
            Ok(Ok(socket)) => {
                let _ = tx.send(socket);
                return;
            }
            Ok(Err(e)) if backoff == 100 => eprintln!("worker link unavailable ({})", e.kind()),
            Err(_) if backoff == 100 => eprintln!("worker handshake timed out"),
            _ => {}
        }
        tokio::select! {_=tx.closed()=>return,_=sleep(Duration::from_millis(backoff))=>{}}
        backoff = (backoff * 2).min(2000);
    }
}

async fn relay_frame(
    reader: &mut (impl tokio::io::AsyncRead + Unpin),
    writer: &mut (impl tokio::io::AsyncWrite + Unpin),
    bytes: &mut Vec<u8>,
) -> io::Result<()> {
    let size = reader.read_u32().await? as usize;
    crate::workers::length(size)?;
    bytes.resize(size, 0);
    reader.read_exact(bytes).await?;
    writer.write_u32(size as u32).await?;
    writer.write_all(bytes).await?;
    writer.flush().await
}

/// Serve a fixed executable and role over mutually authenticated TLS.
/// The 32-byte build identity must match before either side sends game data.
pub async fn serve(
    listener: TcpListener,
    identity: Identity,
    build: [u8; 32],
    program: PathBuf,
    role: &str,
    max_lanes: usize,
) -> anyhow::Result<()> {
    anyhow::ensure!(max_lanes > 0 && max_lanes <= 1024, "invalid lane limit");
    let tls = identity.acceptor()?;
    let expected = Arc::new(greeting(build, role)?);
    let slots = Arc::new(Semaphore::new(max_lanes));
    loop {
        let (tcp, _) = listener.accept().await?;
        let Ok(permit) = slots.clone().try_acquire_owned() else {
            continue;
        };
        let (tls, expected, program, role) = (
            tls.clone(),
            expected.clone(),
            program.clone(),
            role.to_owned(),
        );
        tokio::spawn(async move {
            let _permit = permit;
            tcp.set_nodelay(true)?;
            let mut socket = timeout(Duration::from_secs(5), async {
                let mut socket = tls.accept(tcp).await?;
                let mut hello = vec![0; expected.len()];
                socket.read_exact(&mut hello).await?;
                if hello != *expected {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                Ok::<_, io::Error>(socket)
            })
            .await??;
            let mut child = Command::new(program)
                .arg(role)
                .env_clear()
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .kill_on_drop(true)
                .spawn()?;
            socket.write_u8(1).await?;
            socket.flush().await?;
            let mut input = child.stdin.take().unwrap();
            let mut output = child.stdout.take().unwrap();
            let mut bytes = Vec::new();
            // Bound the lifetime of an abandoned connection even if the
            // network disappears without FIN. No partial request is reused.
            loop {
                tokio::select! {
                    _=child.wait()=>return Ok::<(),io::Error>(()),
                    sent=timeout(Duration::from_secs(60),relay_frame(&mut socket,&mut input,&mut bytes))=>sent??,
                }
                timeout(
                    Duration::from_secs(5),
                    relay_frame(&mut output, &mut socket, &mut bytes),
                )
                .await??;
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn greeting_binds_build_role_and_protocol() {
        assert_ne!(
            greeting([1; 32], "a").unwrap(),
            greeting([2; 32], "a").unwrap()
        );
        assert_ne!(
            greeting([1; 32], "a").unwrap(),
            greeting([1; 32], "b").unwrap()
        );
        assert!(greeting([0; 32], &"x".repeat(256)).is_err());
    }
}
