// Kubernetes v1.36 terminates WebSockets at the kubelet and speaks SPDY to the CRI endpoint.
use crate::{
    service::Adapter,
    streaming::{self, Command, Operation},
};
use anyhow::{Context, Result, bail, ensure};
use axum::{body::Bytes, http::HeaderMap};
use spdystream_rs::{Frame, frame::*, framer::Framer};
use std::{collections::HashMap, time::Duration};
use tokio::{
    io::{self, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::UnixStream,
    sync::mpsc,
    task::JoinSet,
};

type Io = io::DuplexStream;
struct Open {
    headers: HeaderMap,
    io: Io,
}
pub async fn serve<I: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
    adapter: Adapter,
    op: Operation,
    io: I,
) -> Result<()> {
    let finishing = matches!(op, Operation::Command(_));
    multiplex(io, finishing, move |streams| async move {
        match op {
            Operation::Command(c) => remotecommand(&c, c.connect(&adapter), streams).await,
            Operation::Ports(id, ports) => forward(adapter, id, ports, streams).await,
        }
    })
    .await
}

async fn multiplex<I, F, R>(io: I, finishing: bool, operation: F) -> Result<()>
where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    F: FnOnce(mpsc::Receiver<Open>) -> R,
    R: Future<Output = Result<()>>,
{
    let (reader, writer) = io::split(io);
    let (tx, mut rx) = mpsc::channel::<Frame>(32);
    let (opened, streams) = mpsc::channel::<Open>(32);
    let mut tasks = JoinSet::new();
    tasks.spawn(async move {
        let mut framer = Framer::new(writer, io::empty());
        while let Some(f) = rx.recv().await {
            framer.write_frame(&f).await?
        }
        Ok::<(), anyhow::Error>(())
    });
    let send = tx.clone();
    tasks.spawn(async move {
        let mut f = Framer::new(io::sink(), reader);
        let mut inputs: HashMap<u32, io::WriteHalf<Io>> = HashMap::new();
        let mut pumps = JoinSet::new();
        let mut last = 0;
        loop {
            let frame = f.read_frame().await?;
            while let Some(j) = pumps.try_join_next() {
                j??
            }
            match frame {
                Frame::SynStream(s) => {
                    ensure!(
                        s.stream_id > last
                            && s.stream_id % 2 == 1
                            && inputs.len() < 64
                            && pumps.len() < 128,
                        "invalid or excessive streams"
                    );
                    last = s.stream_id;
                    let (app, wire) = io::duplex(65536);
                    let (mut r, mut w) = io::split(wire);
                    if s.flags & FLAG_FIN == 0 {
                        inputs.insert(s.stream_id, w);
                    } else {
                        w.shutdown().await?;
                    }
                    send.send(Frame::SynReply(SynReplyFrame {
                        stream_id: s.stream_id,
                        headers: HeaderMap::new(),
                        flags: 0,
                    }))
                    .await?;
                    opened
                        .send(Open {
                            headers: s.headers,
                            io: app,
                        })
                        .await?;
                    let sink = send.clone();
                    pumps.spawn(async move {
                        let mut buf = [0u8; 16384];
                        loop {
                            let n = r.read(&mut buf).await?;
                            let frame = Frame::Data(DataFrame {
                                stream_id: s.stream_id,
                                flags: if n == 0 { FLAG_FIN } else { 0 },
                                data: Bytes::copy_from_slice(&buf[..n]),
                            });
                            sink.send(frame).await?;
                            if n == 0 {
                                return Ok::<(), anyhow::Error>(());
                            }
                        }
                    });
                }
                Frame::Data(f) => {
                    if let Some(w) = inputs.get_mut(&f.stream_id) {
                        if !f.data.is_empty() {
                            w.write_all(&f.data).await?
                        }
                        if f.flags & FLAG_FIN != 0 {
                            w.shutdown().await?;
                            inputs.remove(&f.stream_id);
                        }
                    }
                }
                Frame::RstStream(f) => {
                    if let Some(mut w) = inputs.remove(&f.stream_id) {
                        w.shutdown().await?;
                    }
                }
                Frame::Ping(p) if p.id % 2 == 1 => send.send(Frame::Ping(p)).await?,
                Frame::GoAway(_) => break,
                _ => {}
            }
        }
        Ok(())
    });
    tokio::select! {
        j = tasks.join_next() => { if let Some(r) = j { r?? } return Ok(()) },
        r = operation(streams) => r?,
    }
    // The client closes after reading all FINs. Keep the writer and its queues alive
    // while the final output and error frames drain to the client.
    if finishing {
        let _ = tokio::time::timeout(Duration::from_secs(5), tasks.join_next()).await;
    }
    Ok(())
}
async fn remotecommand<S: AsyncRead + AsyncWrite + Unpin>(
    c: &Command,
    socket: impl Future<Output = Result<S>>,
    mut streams: mpsc::Receiver<Open>,
) -> Result<()> {
    let mut expected = vec!["error"];
    if c.stdin {
        expected.push("stdin")
    }
    if c.stdout {
        expected.push("stdout")
    }
    if c.stderr {
        expected.push("stderr")
    }
    if c.tty {
        expected.push("resize")
    }
    let mut map = HashMap::new();
    tokio::time::timeout(Duration::from_secs(30), async {
        while map.len() < expected.len() {
            let s = streams.recv().await.context("missing stream")?;
            let t = s
                .headers
                .get("streamtype")
                .context("streamType missing")?
                .to_str()?
                .to_owned();
            ensure!(
                expected.contains(&t.as_str()) && !map.contains_key(&t),
                "unexpected or duplicate stream type"
            );
            map.insert(t, s.io);
        }
        Ok::<(), anyhow::Error>(())
    })
    .await??;
    let mut err = map.remove("error").unwrap();
    let socket = match socket.await {
        Ok(s) => s,
        Err(e) => {
            err.write_all(&streaming::failed(&e.to_string())).await?;
            return Ok(());
        }
    };
    let (mut reader, writer) = io::split(socket);
    let writer = tokio::sync::Mutex::new(writer);
    let mut stdin = map.remove("stdin");
    let mut resize = map.remove("resize");
    let send_stdin = async {
        if let Some(s) = stdin.as_mut() {
            let mut b = [0; 16384];
            loop {
                let n = s.read(&mut b).await?;
                streaming::write_frame(&mut *writer.lock().await, 0, &b[..n]).await?;
                if n == 0 {
                    break;
                }
            }
        }
        Ok::<(), anyhow::Error>(())
    };
    let send_resize = async {
        if let Some(s) = resize.as_mut() {
            // client-go writes one JSON object per TerminalSize. Decode incremental
            // JSON so a frame split in the middle of a size does not corrupt the next.
            let mut pending = Vec::new();
            let mut buf = [0; 256];
            loop {
                let n = s.read(&mut buf).await?;
                if n == 0 {
                    break;
                }
                pending.extend(&buf[..n]);
                ensure!(pending.len() < 16384, "resize frame too large");
                loop {
                    let mut d = serde_json::Deserializer::from_slice(&pending)
                        .into_iter::<serde_json::Value>();
                    match d.next() {
                        Some(Ok(value)) => {
                            let consumed = d.byte_offset();
                            let bytes = streaming::resize(&serde_json::to_vec(&value)?)?;
                            streaming::write_frame(&mut *writer.lock().await, 4, &bytes).await?;
                            pending.drain(..consumed);
                        }
                        Some(Err(e)) if !e.is_eof() => return Err(e.into()),
                        _ => break,
                    }
                }
            }
        }
        Ok::<(), anyhow::Error>(())
    };
    let output = async {
        loop {
            let (ch, b) = streaming::read_frame(&mut reader).await?;
            match ch {
                1 | 2 => {
                    if let Some(s) = map.get_mut(if ch == 1 { "stdout" } else { "stderr" }) {
                        s.write_all(&b).await?
                    }
                }
                3 => {
                    if i32::from_be_bytes(b.as_slice().try_into()?) != 0 {
                        err.write_all(&streaming::exit_status(&b)?).await?
                    }
                    break;
                }
                _ => bail!("unexpected broker channel"),
            }
        }
        Ok::<(), anyhow::Error>(())
    };
    let inputs = async {
        tokio::try_join!(send_stdin, send_resize)?;
        std::future::pending::<Result<()>>().await
    };
    tokio::select! {r=inputs=>r,r=output=>r}
}
async fn forward(
    a: Adapter,
    sandbox: String,
    ports: Vec<u16>,
    mut streams: mpsc::Receiver<Open>,
) -> Result<()> {
    let mut pending = HashMap::<String, (u16, Option<Io>, Option<Io>)>::new();
    let mut tasks = JoinSet::new();
    loop {
        tokio::select! {
            Some(result)=tasks.join_next(),if !tasks.is_empty()=>{result??}
            stream=streams.recv()=>{let Some(s)=stream else {return Ok(())};
                ensure!(pending.len()<64 && tasks.len()<128,"too many port forwards");
                let header=|k|s.headers.get(k).and_then(|h|h.to_str().ok()).context("missing port-forward header");
                let port:u16=header("port")?.parse()?;ensure!(port!=0&&(ports.is_empty()||ports.contains(&port)),"port not requested");
                let request=header("requestid")?.to_string();let kind=header("streamtype")?.to_string();
                let pair=pending.entry(request.clone()).or_insert((port,None,None));ensure!(pair.0==port,"request changed port");
                let slot=match kind.as_str(){"error"=>&mut pair.1,"data"=>&mut pair.2,_=>bail!("invalid port-forward stream")};
                ensure!(slot.is_none(),"duplicate port-forward stream");*slot=Some(s.io);
                if pair.1.is_some()&&pair.2.is_some(){
                    let (_,err,data)=pending.remove(&request).unwrap();let mut error=err.unwrap();let mut data=data.unwrap();
                    let a=a.clone();let id=sandbox.clone();tasks.spawn(async move{
                        let r=async{let s=a.call(move|rt|rt.port_stream(&id,port).map_err(crate::service::err)).await?;
                            s.set_nonblocking(true)?;let mut s=UnixStream::from_std(s)?;io::copy_bidirectional(&mut data,&mut s).await?;Ok::<(),anyhow::Error>(())}.await;
                        if let Err(e)=r{error.write_all(e.to_string().as_bytes()).await?}Ok::<(),anyhow::Error>(())
                    });
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn interoperates_with_compressed_moby_exec_and_drains_output() {
        tokio::time::timeout(Duration::from_secs(8), async {
            // github.com/moby/spdystream v0.5.1 generated these four SYN_STREAM
            // frames, followed by stdin DATA with FIN, using its default compressor.
            let request = include_bytes!("../tests/fixtures/moby-exec-v4.spdy");
            let (mut client, transport) = io::duplex(65536);
            let (server, mut workload) = io::duplex(65536);
            let body = vec![b'x'; 150_000];
            let expected = body.clone();
            let broker = tokio::spawn(async move {
                assert_eq!(
                    streaming::read_frame(&mut workload).await.unwrap(),
                    (0, b"client input".to_vec())
                );
                assert_eq!(
                    streaming::read_frame(&mut workload).await.unwrap(),
                    (0, vec![])
                );
                streaming::write_frame(&mut workload, 1, &body)
                    .await
                    .unwrap();
                streaming::write_frame(&mut workload, 2, b"stderr")
                    .await
                    .unwrap();
                streaming::write_frame(&mut workload, 3, &42_i32.to_be_bytes())
                    .await
                    .unwrap();
            });
            let session = tokio::spawn(multiplex(transport, true, move |streams| async move {
                let command = Command {
                    id: "probe".into(),
                    argv: Some(vec!["echo".into()]),
                    stdin: true,
                    stdout: true,
                    stderr: true,
                    tty: false,
                };
                remotecommand(&command, async { Ok(server) }, streams).await
            }));
            client.write_all(request).await.unwrap();
            let mut framer = Framer::new(io::sink(), client);
            let mut replies = Vec::new();
            let mut data: HashMap<u32, Vec<u8>> = HashMap::new();
            let mut finished = Vec::new();
            while finished.len() < 4 {
                match match framer.read_frame().await {
                    Ok(f) => f,
                    Err(e) => panic!("client {e:?}; server {:?}", session.await),
                } {
                    Frame::SynReply(f) => replies.push(f.stream_id),
                    Frame::Data(f) => {
                        data.entry(f.stream_id)
                            .or_default()
                            .extend_from_slice(&f.data);
                        if f.flags & FLAG_FIN != 0 {
                            finished.push(f.stream_id);
                        }
                    }
                    _ => panic!("unexpected frame"),
                }
            }
            assert_eq!(replies, [1, 3, 5, 7]);
            assert_eq!(data[&5], expected);
            assert_eq!(data[&7], b"stderr");
            let status: serde_json::Value = serde_json::from_slice(&data[&1]).unwrap();
            assert_eq!(status["details"]["causes"][0]["message"], "42");
            drop(framer);
            broker.await.unwrap();
            session.await.unwrap().unwrap();
        })
        .await
        .unwrap()
    }
}
