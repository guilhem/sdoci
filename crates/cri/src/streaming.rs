use crate::{mapping::require, pb, service::Adapter};
use anyhow::{Result, bail, ensure};
use axum::{
    Router,
    body::{Body, Bytes},
    extract::{
        FromRequestParts, Path, State,
        ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade, close_code},
    },
    http::{HeaderMap, Request, StatusCode},
    response::{IntoResponse, Response},
    routing::any,
};
use futures_util::{SinkExt, StreamExt};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::UnixStream,
};
use tonic::Status;

#[derive(Clone)]
pub struct Sessions {
    addr: SocketAddr,
    tokens: Arc<Mutex<HashMap<uuid::Uuid, (Instant, Operation)>>>,
}
impl Sessions {
    pub fn new(addr: SocketAddr) -> Self {
        Self {
            addr,
            tokens: Default::default(),
        }
    }
    pub fn issue(&self, op: Operation) -> Result<String, Status> {
        let mut tokens = self.tokens.lock().unwrap();
        let now = Instant::now();
        tokens.retain(|_, (t, _)| *t > now);
        if tokens.len() >= 256 {
            return Err(Status::resource_exhausted("too many pending sessions"));
        }
        let id = uuid::Uuid::new_v4();
        tokens.insert(id, (now + Duration::from_secs(60), op));
        Ok(format!("http://{}/stream/{id}", self.addr))
    }
    fn take(&self, id: uuid::Uuid) -> Option<Operation> {
        self.tokens
            .lock()
            .unwrap()
            .remove(&id)
            .filter(|(t, _)| *t > Instant::now())
            .map(|(_, op)| op)
    }
}
#[derive(Clone)]
pub struct Command {
    pub id: String,
    pub argv: Option<Vec<String>>,
    pub stdin: bool,
    pub stdout: bool,
    pub stderr: bool,
    pub tty: bool,
}
pub enum Operation {
    Command(Command),
    Ports(String, Vec<u16>),
}
impl Operation {
    pub fn exec(r: pb::ExecRequest) -> Result<Self, Status> {
        Self::command(
            r.container_id,
            Some(r.cmd),
            r.stdin,
            r.stdout,
            r.stderr,
            r.tty,
        )
    }
    pub fn attach(r: pb::AttachRequest) -> Result<Self, Status> {
        Self::command(r.container_id, None, r.stdin, r.stdout, r.stderr, r.tty)
    }
    fn command(
        id: String,
        argv: Option<Vec<String>>,
        stdin: bool,
        stdout: bool,
        stderr: bool,
        tty: bool,
    ) -> Result<Self, Status> {
        require(
            (stdin || stdout || stderr) && !(tty && stderr),
            "invalid stream flags",
        )?;
        Ok(Self::Command(Command {
            id,
            argv,
            stdin,
            stdout,
            stderr,
            tty,
        }))
    }
    pub fn ports(r: pb::PortForwardRequest) -> Result<Self, Status> {
        let ports = r
            .port
            .into_iter()
            .map(|p| {
                u16::try_from(p)
                    .ok()
                    .filter(|v| *v > 0)
                    .ok_or_else(|| Status::invalid_argument("invalid port"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self::Ports(r.pod_sandbox_id, ports))
    }
}
impl Command {
    pub async fn connect(&self, a: &Adapter) -> Result<UnixStream> {
        let c = self.clone();
        let socket = a
            .call(move |rt| {
                match c.argv {
                    Some(argv) => rt.exec_stream(&c.id, &argv, c.tty, c.stdin),
                    None => rt.attach_stream(&c.id, c.tty, c.stdin),
                }
                .map_err(crate::service::err)
            })
            .await?;
        socket.set_nonblocking(true)?;
        Ok(UnixStream::from_std(socket)?)
    }
}
pub async fn read_frame(r: &mut (impl AsyncRead + Unpin)) -> Result<(u8, Vec<u8>)> {
    let channel = r.read_u8().await?;
    let n = r.read_u32().await? as usize;
    ensure!(n <= 4 * 1024 * 1024, "stream frame too large");
    let mut buf = vec![0; n];
    r.read_exact(&mut buf).await?;
    Ok((channel, buf))
}
pub async fn write_frame(w: &mut (impl AsyncWrite + Unpin), ch: u8, b: &[u8]) -> Result<()> {
    ensure!(b.len() <= 4 * 1024 * 1024, "stream frame too large");
    w.write_u8(ch).await?;
    w.write_u32(b.len() as u32).await?;
    w.write_all(b).await?;
    Ok(())
}
pub fn resize(b: &[u8]) -> Result<[u8; 4]> {
    let j: serde_json::Value = serde_json::from_slice(b)?;
    let v = |k| -> Result<u16> {
        Ok(u16::try_from(
            j.get(k)
                .and_then(serde_json::Value::as_u64)
                .ok_or_else(|| anyhow::anyhow!("invalid terminal size"))?,
        )?)
    };
    let [w1, w2] = v("Width")?.to_be_bytes();
    let [h1, h2] = v("Height")?.to_be_bytes();
    Ok([w1, w2, h1, h2])
}
pub fn exit_status(data: &[u8]) -> Result<Vec<u8>> {
    let code = i32::from_be_bytes(data.try_into()?);
    let msg = if code == 0 {
        serde_json::json!({"status":"Success"})
    } else {
        serde_json::json!({"status":"Failure","message":format!("command terminated with exit code {code}"),"reason":"NonZeroExitCode","details":{"causes":[{"reason":"ExitCode","message":code.to_string()}]}})
    };
    Ok(serde_json::to_vec(&msg)?)
}
pub fn failed(message: &str) -> Vec<u8> {
    serde_json::json!({"status":"Failure","reason":"InternalError","message":message,"code":500})
        .to_string()
        .into_bytes()
}
pub fn router(a: Adapter) -> Router {
    Router::new()
        .route("/stream/{token}", any(upgrade))
        .with_state(a)
}
fn negotiated(h: &HeaderMap, k: &str, allowed: &[&'static str]) -> Option<&'static str> {
    allowed.iter().copied().find(|v| {
        h.get_all(k)
            .iter()
            .filter_map(|h| h.to_str().ok())
            .flat_map(|h| h.split(','))
            .any(|p| p.trim() == *v)
    })
}
async fn upgrade(
    State(a): State<Adapter>,
    Path(token): Path<uuid::Uuid>,
    mut req: Request<Body>,
) -> Response {
    let Some(op) = a.sessions.take(token) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if req
        .headers()
        .get("upgrade")
        .is_some_and(|h| h.as_bytes().eq_ignore_ascii_case(b"SPDY/3.1"))
    {
        let allowed: &[&str] = match op {
            Operation::Command(_) => &["v4.channel.k8s.io"],
            Operation::Ports(..) => &["portforward.k8s.io"],
        };
        let Some(proto) = negotiated(req.headers(), "x-stream-protocol-version", allowed) else {
            return StatusCode::FORBIDDEN.into_response();
        };
        let upgraded = hyper::upgrade::on(&mut req);
        tokio::spawn(async move {
            if let Ok(io) = upgraded.await {
                let io = hyper_util::rt::TokioIo::new(io);
                if let Err(e) = crate::spdy::serve(a, op, io).await {
                    eprintln!("CRI SPDY session ended: {e}")
                }
            }
        });
        return Response::builder()
            .status(101)
            .header("connection", "Upgrade")
            .header("upgrade", "SPDY/3.1")
            .header("x-stream-protocol-version", proto)
            .body(Body::empty())
            .unwrap();
    }
    let supported = match op {
        Operation::Command(_) => &["v5.channel.k8s.io", "v4.channel.k8s.io"][..],
        Operation::Ports(..) => &["SPDY/3.1+portforward.k8s.io"][..],
    };
    let Some(proto) = negotiated(req.headers(), "sec-websocket-protocol", supported) else {
        return StatusCode::UPGRADE_REQUIRED.into_response();
    };
    let (mut parts, _) = req.into_parts();
    let Ok(ws) = WebSocketUpgrade::from_request_parts(&mut parts, &()).await else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    ws.protocols([proto])
        .max_message_size(4 * 1024 * 1024 + 1)
        .on_upgrade(move |ws| async move {
            let res = match op {
                Operation::Command(c) => ws_command(a, c, ws).await,
                op => ws_tunnel(a, op, ws).await,
            };
            if let Err(e) = res {
                eprintln!("CRI WebSocket session ended: {e}")
            };
        })
}
fn normal_close() -> Message {
    Message::Close(Some(CloseFrame {
        code: close_code::NORMAL,
        reason: "".into(),
    }))
}
async fn ws_command(a: Adapter, c: Command, mut ws: WebSocket) -> Result<()> {
    let socket = match c.connect(&a).await {
        Ok(s) => s,
        Err(e) => {
            let mut bytes = vec![3];
            bytes.extend(failed(&e.to_string()));
            ws.send(Message::Binary(bytes.into())).await?;
            ws.send(normal_close()).await?;
            return Ok(());
        }
    };
    let (mut wr, mut rd) = ws.split();
    let (mut r, mut w) = socket.into_split();
    let out = async {
        loop {
            let (ch, data) = read_frame(&mut r).await?;
            match ch {
                1 if c.stdout => {}
                2 if c.stderr => {}
                1 | 2 => continue,
                3 => {
                    let mut b = vec![3];
                    b.extend(exit_status(&data)?);
                    wr.send(Message::Binary(b.into())).await?;
                    // client-go treats an empty close payload (1005) as a transport error.
                    wr.send(normal_close()).await?;
                    return Ok::<(), anyhow::Error>(());
                }
                _ => bail!("unexpected broker output"),
            };
            let mut b = vec![ch];
            b.extend(data);
            wr.send(Message::Binary(b.into())).await?;
        }
    };
    let input = async {
        while let Some(m) = rd.next().await {
            match m? {
                Message::Binary(b) => match b.split_first() {
                    Some((0, data)) if c.stdin && !data.is_empty() => {
                        write_frame(&mut w, 0, data).await?
                    }
                    Some((4, data)) if c.tty => write_frame(&mut w, 4, &resize(data)?).await?,
                    Some((255, [0])) if c.stdin => write_frame(&mut w, 0, &[]).await?,
                    _ => {}
                },
                Message::Close(_) => break,
                _ => {}
            }
        }
        Ok::<(), anyhow::Error>(())
    };
    tokio::select! {r=out=>r,r=input=>r}
}
async fn ws_tunnel(a: Adapter, op: Operation, ws: WebSocket) -> Result<()> {
    let (server, transport) = tokio::io::duplex(65536);
    let (mut write, mut read) = ws.split();
    let (mut r, mut w) = tokio::io::split(transport);
    let upstream = async {
        while let Some(m) = read.next().await {
            match m? {
                Message::Binary(b) => w.write_all(&b).await?,
                Message::Close(_) => break,
                _ => {}
            }
        }
        Ok::<(), anyhow::Error>(())
    };
    let downstream = async {
        let mut buf = [0u8; 16384];
        loop {
            let n = r.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            write
                .send(Message::Binary(Bytes::copy_from_slice(&buf[..n])))
                .await?
        }
        Ok::<(), anyhow::Error>(())
    };
    tokio::select! {r=upstream=>r,r=downstream=>r,r=crate::spdy::serve(a,op,server)=>r}
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokens_are_single_use_and_expire() {
        let sessions = Sessions::new("127.0.0.1:10000".parse().unwrap());
        let operation = || Operation::Ports("sandbox".into(), vec![80]);
        let url = sessions.issue(operation()).unwrap();
        let id = uuid::Uuid::parse_str(url.rsplit('/').next().unwrap()).unwrap();
        assert!(matches!(sessions.take(id), Some(Operation::Ports(_, _))));
        assert!(sessions.take(id).is_none());
        sessions
            .tokens
            .lock()
            .unwrap()
            .insert(id, (Instant::now(), operation()));
        assert!(sessions.take(id).is_none());
    }
    #[test]
    fn converts_terminal_sizes_and_propagates_nonzero_exits() {
        assert_eq!(
            resize(br#"{"Width":300,"Height":580}"#).unwrap(),
            [1, 44, 2, 68]
        );
        assert!(resize(br#"{"Width":65536,"Height":10}"#).is_err());
        let msg: serde_json::Value =
            serde_json::from_slice(&exit_status(&42_i32.to_be_bytes()).unwrap()).unwrap();
        assert_eq!(msg["details"]["causes"][0]["message"], "42");
    }
}
