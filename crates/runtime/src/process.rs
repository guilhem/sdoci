use crate::*;
use std::{
    io::{Read, Write},
    net::Shutdown,
    os::{
        fd::{FromRawFd, OwnedFd},
        unix::{
            net::{UnixListener, UnixStream},
            process::{CommandExt, ExitStatusExt},
        },
    },
    process::{Child, Command, ExitStatus, Stdio},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicI32, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

const MAX_FRAME: usize = 256 * 1024;
const MAX_CAPTURE: usize = 16 * 1024 * 1024;
pub(crate) const CREDENTIAL_CAPS: u64 = (1 << 6) | (1 << 7) | (1 << 8);

#[derive(Serialize, Deserialize)]
pub(crate) struct Launch {
    pub command: Vec<String>,
    pub env: HashMap<String, String>,
    pub working_dir: String,
    pub stdin: bool,
    #[serde(default)]
    pub stdin_once: bool,
    pub tty: bool,
    pub credentials: Credentials,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Credentials {
    pub uid: u32,
    pub gid: u32,
    pub groups: Vec<u32>,
    pub permitted: u64,
    pub ambient: u64,
    pub host_userns: u64,
}

impl Credentials {
    fn apply(&self) -> Result<()> {
        ensure!(
            fs::metadata("/proc/self/ns/user")?.ino() != self.host_userns,
            "process broker requires a private user namespace"
        );
        ensure!(
            self.uid != u32::MAX && self.gid != u32::MAX && !self.groups.contains(&u32::MAX),
            "invalid runtime credentials"
        );
        check(unsafe { libc::setgroups(self.groups.len(), self.groups.as_ptr()) })?;
        for bit in [6, 7, 8] {
            if self.permitted & (1 << bit) == 0 {
                check(unsafe { libc::prctl(libc::PR_CAPBSET_DROP, bit, 0, 0, 0) })?;
            }
        }
        if self.uid != 0 && self.ambient != 0 {
            check(unsafe { libc::prctl(libc::PR_SET_KEEPCAPS, 1, 0, 0, 0) })?;
        }
        check(unsafe { libc::setresgid(self.gid, self.gid, self.gid) })?;
        check(unsafe { libc::setresuid(self.uid, self.uid, self.uid) })?;
        let permitted = if self.uid == 0 {
            self.permitted
        } else {
            self.ambient
        };
        #[repr(C)]
        struct CapHeader {
            version: u32,
            pid: i32,
        }
        #[repr(C)]
        struct CapData {
            effective: u32,
            permitted: u32,
            inheritable: u32,
        }
        let header = CapHeader {
            version: 0x20080522,
            pid: 0,
        };
        let data = [0, 32].map(|shift| CapData {
            effective: (permitted >> shift) as u32,
            permitted: (permitted >> shift) as u32,
            inheritable: (self.ambient >> shift) as u32,
        });
        if unsafe { libc::syscall(libc::SYS_capset, &header, data.as_ptr()) } < 0 {
            return Err(io::Error::last_os_error()).context("limit container capabilities");
        }
        for bit in 0..64 {
            if self.ambient & (1 << bit) != 0 {
                check(unsafe {
                    libc::prctl(libc::PR_CAP_AMBIENT, libc::PR_CAP_AMBIENT_RAISE, bit, 0, 0)
                })?;
            }
        }
        check(unsafe { libc::prctl(libc::PR_SET_DUMPABLE, 0, 0, 0, 0) })?;
        Ok(())
    }
}

fn check(code: i32) -> io::Result<()> {
    if code < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
enum Request {
    Exec {
        argv: Vec<String>,
        tty: bool,
        stdin: bool,
    },
    Attach {
        tty: bool,
        stdin: bool,
    },
    ReopenLog,
}

impl Runtime {
    pub fn exec_stream(
        &self,
        id: &str,
        argv: &[String],
        tty: bool,
        stdin: bool,
    ) -> Result<UnixStream> {
        ensure!(
            !argv.is_empty() && !argv[0].is_empty(),
            "an executable is required"
        );
        self.session(
            id,
            Request::Exec {
                argv: argv.to_vec(),
                tty,
                stdin,
            },
        )
    }

    pub fn attach_stream(&self, id: &str, tty: bool, stdin: bool) -> Result<UnixStream> {
        self.session(id, Request::Attach { tty, stdin })
    }

    fn session(&self, id: &str, request: Request) -> Result<UnixStream> {
        ensure!(
            self.container_status(id)?
                .is_some_and(|c| c.state == State::Running),
            "container is not running"
        );
        let mut stream = UnixStream::connect(self.socket(id))
            .context("connect to in-container process broker")?;
        send(&mut stream, 5, &serde_json::to_vec(&request)?)?;
        Ok(stream)
    }

    pub fn exec_sync(&self, id: &str, argv: &[String], timeout: Duration) -> Result<ExecOutput> {
        let mut stream = self.exec_stream(id, argv, false, false)?;
        let mut result = ExecOutput {
            stdout: vec![],
            stderr: vec![],
            exit_code: 0,
        };
        let deadline = (!timeout.is_zero()).then(|| Instant::now() + timeout);
        loop {
            if let Some(deadline) = deadline {
                let left = deadline.saturating_duration_since(Instant::now());
                ensure!(!left.is_zero(), "exec timed out");
                stream.set_read_timeout(Some(left))?;
            }
            let (channel, data) = receive(&mut stream)?;
            match channel {
                1 | 2 => {
                    let output = if channel == 1 {
                        &mut result.stdout
                    } else {
                        &mut result.stderr
                    };
                    ensure!(
                        output.len() + data.len() <= MAX_CAPTURE,
                        "exec output limit exceeded"
                    );
                    output.extend(data);
                }
                3 if data.len() == 4 => {
                    result.exit_code = i32::from_be_bytes(data.try_into().unwrap());
                    return Ok(result);
                }
                _ => bail!("invalid exec response"),
            }
        }
    }

    pub fn reopen_log(&self, id: &str) -> Result<()> {
        let state = self.container_status(id)?.context("container is missing")?;
        ensure!(state.state == State::Running, "container is not running");
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(state.spec.log_path)?;
        let mut client = self.session(id, Request::ReopenLog)?;
        transfer_fd(&client, file.as_raw_fd())?;
        client.set_read_timeout(Some(Duration::from_secs(5)))?;
        ensure!(
            receive(&mut client)? == (3, 0i32.to_be_bytes().to_vec()),
            "log reopen was not acknowledged"
        );
        Ok(())
    }
}

fn send(w: &mut impl Write, channel: u8, data: &[u8]) -> io::Result<()> {
    if data.len() > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame too large",
        ));
    }
    let mut header = [channel; 5];
    header[1..].copy_from_slice(&(data.len() as u32).to_be_bytes());
    w.write_all(&header)?;
    w.write_all(data)
}

fn receive(r: &mut impl Read) -> io::Result<(u8, Vec<u8>)> {
    let mut header = [0u8; 5];
    r.read_exact(&mut header)?;
    let length = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
    if length > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame too large",
        ));
    }
    let mut data = vec![0u8; length];
    r.read_exact(&mut data)?;
    Ok((header[0], data))
}

static CHILD: AtomicI32 = AtomicI32::new(0);

extern "C" fn forward(signal: libc::c_int) {
    let child = CHILD.load(Ordering::Relaxed);
    if child > 0 {
        unsafe {
            libc::kill(-child, signal);
        }
    }
}

/// Entry point for the static process broker launched as the unit's namespace init.
pub fn launch() -> Result<i32> {
    ensure!(
        std::process::id() == 1,
        "process broker requires a private PID namespace"
    );
    for fd in 0..=2 {
        ensure!(
            unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) } == 0,
            "set close-on-exec"
        );
    }
    let listener = unsafe { UnixListener::from_raw_fd(0) };
    let log = Arc::new(Mutex::new(unsafe { File::from_raw_fd(1) }));
    let config = std::env::args_os()
        .nth(1)
        .context("missing launch configuration")?;
    let spec: Arc<Launch> = Arc::new(serde_json::from_reader(File::open(config)?)?);
    spec.credentials
        .apply()
        .context("drop to image credentials")?;
    for signal in [
        libc::SIGTERM,
        libc::SIGINT,
        libc::SIGHUP,
        libc::SIGQUIT,
        libc::SIGUSR1,
        libc::SIGUSR2,
    ] {
        unsafe {
            libc::signal(signal, forward as *const () as libc::sighandler_t);
        }
    }
    let mut cmd = command(&spec, &spec.command)?;
    let clients = Arc::new(Mutex::new(Vec::new()));
    let reaper = Arc::new(Reaper::default());
    let (pid, app_status, writers, input, resize) = if spec.tty {
        let (master, slave) = pty()?;
        configure_pty(&mut cmd);
        let slave = File::from(slave);
        let (app, status) = reaper.spawn(
            cmd.stdin(Stdio::from(slave.try_clone()?))
                .stdout(Stdio::from(slave.try_clone()?))
                .stderr(Stdio::from(slave)),
        )?;
        drop(cmd);
        let master = File::from(master);
        let writers = vec![log_pipe(
            master.try_clone()?,
            Arc::clone(&log),
            Arc::clone(&clients),
            1,
        )];
        let input = spec
            .stdin
            .then(|| master.try_clone())
            .transpose()?
            .map(|file| Box::new(file) as Input);
        (app.id() as i32, status, writers, input, Some(master))
    } else {
        let (mut app, status) = reaper.spawn(
            cmd.process_group(0)
                .stdin(if spec.stdin {
                    Stdio::piped()
                } else {
                    Stdio::null()
                })
                .stdout(Stdio::piped())
                .stderr(Stdio::piped()),
        )?;
        let writers = vec![
            log_pipe(
                app.stdout.take().context("application stdout")?,
                Arc::clone(&log),
                Arc::clone(&clients),
                1,
            ),
            log_pipe(
                app.stderr.take().context("application stderr")?,
                Arc::clone(&log),
                Arc::clone(&clients),
                2,
            ),
        ];
        let input = app.stdin.take().map(|pipe| Box::new(pipe) as Input);
        (app.id() as i32, status, writers, input, None)
    };
    CHILD.store(pid, Ordering::Relaxed);
    let waiter = Arc::clone(&reaper);
    thread::spawn(move || waiter.run());
    let attach = Arc::new(Attach {
        clients: Arc::clone(&clients),
        input: Mutex::new(input),
        resize,
        stdin_once: spec.stdin_once,
        stdin_claimed: std::sync::atomic::AtomicBool::new(false),
    });
    thread::spawn(move || {
        for client in listener.incoming() {
            let Ok(client) = client else { break };
            let spec = Arc::clone(&spec);
            let log = Arc::clone(&log);
            let attach = Arc::clone(&attach);
            let reaper = Arc::clone(&reaper);
            thread::spawn(move || {
                let _ = serve(client, &spec, &log, attach, &reaper);
            });
        }
    });
    let status = app_status.exit.recv()??;
    CHILD.store(0, Ordering::Relaxed);
    unsafe {
        libc::kill(-1, libc::SIGKILL);
    }
    for writer in writers {
        let _ = writer.join();
    }
    let code = exit_code(status);
    let active_clients = std::mem::take(&mut *clients.lock().unwrap());
    let deadline = Instant::now() + Duration::from_secs(1);
    for client in active_clients {
        if client
            .queue
            .try_send((3, code.to_be_bytes().to_vec()))
            .is_ok()
        {
            let _ = client
                .done
                .recv_timeout(deadline.saturating_duration_since(Instant::now()));
        }
    }
    Ok(code)
}

fn command(spec: &Launch, argv: &[String]) -> Result<Command> {
    let Some(executable) = argv.first().filter(|arg| !arg.is_empty()) else {
        bail!("empty command");
    };
    let mut cmd = Command::new(executable);
    cmd.args(&argv[1..])
        .env_clear()
        .envs(&spec.env)
        .current_dir(&spec.working_dir);
    Ok(cmd)
}

fn exit_code(status: std::process::ExitStatus) -> i32 {
    status
        .code()
        .unwrap_or_else(|| 128 + status.signal().unwrap_or(0))
}

fn serve(
    mut client: UnixStream,
    spec: &Launch,
    log: &Mutex<File>,
    attached: Arc<Attach>,
    reaper: &Arc<Reaper>,
) -> Result<()> {
    let (tag, request) = receive(&mut client)?;
    ensure!(tag == 5, "missing request header");
    match serde_json::from_slice(&request)? {
        Request::Exec { argv, tty, stdin } => {
            if let Err(error) = exec(&client, spec, &argv, tty, stdin, reaper) {
                send(&mut client, 2, error.to_string().as_bytes())?;
                send(&mut client, 3, &126i32.to_be_bytes())?;
            }
        }
        Request::ReopenLog => {
            let file = File::from(receive_fd(&client)?);
            *log.lock().unwrap() = file;
            send(&mut client, 3, &0i32.to_be_bytes())?;
        }
        Request::Attach { tty, stdin } => {
            ensure!(
                tty == spec.tty,
                "attach TTY differs from the running application"
            );
            ensure!(
                !stdin || spec.stdin,
                "the application was started without stdin"
            );
            attach(client, attached, stdin)?;
        }
    }
    Ok(())
}

fn exec(
    client: &UnixStream,
    spec: &Launch,
    argv: &[String],
    tty: bool,
    stdin: bool,
    reaper: &Arc<Reaper>,
) -> Result<()> {
    let mut cmd = command(spec, argv)?;
    client.set_write_timeout(Some(Duration::from_secs(15)))?;
    let output = Arc::new(Mutex::new(client.try_clone()?));
    let (pid, status, input, resize, writers) = if tty {
        let (master, slave) = pty()?;
        configure_pty(&mut cmd);
        let slave = File::from(slave);
        let (child, status) = reaper.spawn(
            cmd.stdin(Stdio::from(slave.try_clone()?))
                .stdout(Stdio::from(slave.try_clone()?))
                .stderr(Stdio::from(slave)),
        )?;
        drop(cmd);
        let master = File::from(master);
        let writers = vec![stream_pipe(master.try_clone()?, Arc::clone(&output), 1)];
        (
            child.id() as i32,
            status,
            Some(Box::new(master.try_clone()?) as Box<dyn Write + Send>),
            Some(master),
            writers,
        )
    } else {
        let (mut child, status) = reaper.spawn(
            cmd.process_group(0)
                .stdin(if stdin { Stdio::piped() } else { Stdio::null() })
                .stdout(Stdio::piped())
                .stderr(Stdio::piped()),
        )?;
        let writers = vec![
            stream_pipe(child.stdout.take().unwrap(), Arc::clone(&output), 1),
            stream_pipe(child.stderr.take().unwrap(), Arc::clone(&output), 2),
        ];
        let input = child
            .stdin
            .take()
            .map(|input| Box::new(input) as Box<dyn Write + Send>);
        (child.id() as i32, status, input, None, writers)
    };
    let mut reader = client.try_clone()?;
    let reaper = Arc::clone(reaper);
    let identity = Arc::clone(&status.identity);
    let input_thread = thread::spawn(move || {
        let mut input = input;
        while let Ok((channel, data)) = receive(&mut reader) {
            match channel {
                0 if data.is_empty() => {
                    if tty {
                        if let Some(stdin) = &mut input {
                            let _ = stdin.write_all(&[4]);
                        }
                    } else {
                        input.take();
                    }
                }
                0 if stdin => {
                    if let Some(stdin) = &mut input {
                        let _ = stdin.write_all(&data);
                    }
                }
                4 if data.len() == 4 => {
                    if let Some(master) = &resize {
                        resize_terminal(master, &data);
                    }
                }
                _ => {}
            }
        }
        reaper.terminate(pid, &identity);
    });
    let status = status.exit.recv()??;
    for writer in writers {
        let _ = writer.join();
    }
    send(
        &mut *output.lock().unwrap(),
        3,
        &exit_code(status).to_be_bytes(),
    )?;
    let _ = client.shutdown(Shutdown::Both);
    let _ = input_thread.join();
    Ok(())
}

fn stream_pipe(
    mut input: impl Read + Send + 'static,
    output: Arc<Mutex<UnixStream>>,
    channel: u8,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let mut buffer = [0u8; 8192];
        while let Ok(n @ 1..) = input.read(&mut buffer) {
            let mut output = output.lock().unwrap();
            if send(&mut *output, channel, &buffer[..n]).is_err() {
                let _ = output.shutdown(Shutdown::Both);
                break;
            }
        }
    })
}

fn pty() -> io::Result<(OwnedFd, OwnedFd)> {
    let (mut master, mut slave) = (-1, -1);
    let rc = unsafe {
        libc::openpty(
            &mut master,
            &mut slave,
            std::ptr::null_mut(),
            std::ptr::null(),
            std::ptr::null(),
        )
    };
    if rc < 0 {
        return Err(io::Error::last_os_error());
    }
    let (master, slave) = unsafe { (OwnedFd::from_raw_fd(master), OwnedFd::from_raw_fd(slave)) };
    for fd in [&master, &slave] {
        if unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) } < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok((master, slave))
}

fn log_pipe(
    mut input: impl Read + Send + 'static,
    log: Arc<Mutex<File>>,
    clients: Clients,
    channel: u8,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let mut pending = Vec::with_capacity(8192);
        let mut buffer = [0u8; 8192];
        let stream = if channel == 1 { "stdout" } else { "stderr" };
        let write_line = |data: &[u8], flag: &str| -> io::Result<()> {
            let mut line = format!("{} {stream} {flag} ", timestamp()).into_bytes();
            line.extend_from_slice(data);
            if !line.ends_with(b"\n") {
                line.push(b'\n');
            }
            log.lock().unwrap().write_all(&line)
        };
        while let Ok(n @ 1..) = input.read(&mut buffer) {
            let data = &buffer[..n];
            clients.lock().unwrap().retain(|client| {
                if client.queue.try_send((channel, data.to_vec())).is_ok() {
                    true
                } else {
                    let _ = client.connection.shutdown(Shutdown::Both);
                    false
                }
            });
            for segment in data.split_inclusive(|byte| *byte == b'\n') {
                pending.extend_from_slice(segment);
                if pending.last() == Some(&b'\n') || pending.len() >= 8192 {
                    let flag = if pending.last() == Some(&b'\n') {
                        "F"
                    } else {
                        "P"
                    };
                    if let Err(error) = write_line(&pending, flag) {
                        eprintln!("write CRI log: {error}");
                    }
                    pending.clear();
                }
            }
        }
        if !pending.is_empty() {
            let _ = write_line(&pending, "P");
        }
    })
}

fn timestamp() -> String {
    let nanos = now();
    let seconds = nanos / 1_000_000_000;
    let mut tm = unsafe { std::mem::zeroed::<libc::tm>() };
    unsafe {
        libc::gmtime_r(&seconds, &mut tm);
    }
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:09}Z",
        tm.tm_year + 1900,
        tm.tm_mon + 1,
        tm.tm_mday,
        tm.tm_hour,
        tm.tm_min,
        tm.tm_sec,
        nanos % 1_000_000_000
    )
}

#[cfg(test)]
mod test {
    use super::*;
    #[test]
    fn frames_roundtrip_and_enforce_bound() {
        let mut bytes = Vec::new();
        send(&mut bytes, 2, b"message").unwrap();
        assert_eq!(
            receive(&mut bytes.as_slice()).unwrap(),
            (2, b"message".to_vec())
        );
        assert!(receive(&mut &[1, 0xff, 0xff, 0xff, 0xff][..]).is_err());
    }
}

// Pass the replacement file as a descriptor. The broker never opens a host path.
fn transfer_fd(stream: &UnixStream, fd: i32) -> io::Result<()> {
    let mut marker = [0u8];
    let mut iov = libc::iovec {
        iov_base: marker.as_mut_ptr().cast(),
        iov_len: marker.len(),
    };
    let mut control = [0usize; 8];
    let mut msg = unsafe { std::mem::zeroed::<libc::msghdr>() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control.as_mut_ptr().cast();
    unsafe {
        msg.msg_controllen = libc::CMSG_SPACE(size_of::<i32>() as u32) as usize;
        let header = libc::CMSG_FIRSTHDR(&msg);
        (*header).cmsg_level = libc::SOL_SOCKET;
        (*header).cmsg_type = libc::SCM_RIGHTS;
        (*header).cmsg_len = libc::CMSG_LEN(size_of::<i32>() as u32) as usize;
        libc::CMSG_DATA(header).cast::<i32>().write_unaligned(fd);
        if libc::sendmsg(stream.as_raw_fd(), &msg, libc::MSG_NOSIGNAL) == 1 {
            return Ok(());
        }
    }
    Err(io::Error::last_os_error())
}

fn receive_fd(stream: &UnixStream) -> io::Result<OwnedFd> {
    let mut marker = [0u8];
    let mut iov = libc::iovec {
        iov_base: marker.as_mut_ptr().cast(),
        iov_len: marker.len(),
    };
    let mut control = [0usize; 8];
    let mut msg = unsafe { std::mem::zeroed::<libc::msghdr>() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control.as_mut_ptr().cast();
    msg.msg_controllen = size_of_val(&control);
    unsafe {
        let n = libc::recvmsg(stream.as_raw_fd(), &mut msg, libc::MSG_CMSG_CLOEXEC);
        if n < 0 {
            return Err(io::Error::last_os_error());
        }
        let mut header = libc::CMSG_FIRSTHDR(&msg);
        let mut descriptors = Vec::new();
        while !header.is_null() {
            let prefix = libc::CMSG_LEN(0) as usize;
            if (*header).cmsg_level == libc::SOL_SOCKET
                && (*header).cmsg_type == libc::SCM_RIGHTS
                && (*header).cmsg_len >= prefix
            {
                let count = ((*header).cmsg_len - prefix) / size_of::<i32>();
                let data = libc::CMSG_DATA(header).cast::<i32>();
                for i in 0..count {
                    descriptors.push(OwnedFd::from_raw_fd(data.add(i).read_unaligned()));
                }
            }
            header = libc::CMSG_NXTHDR(&msg, header);
        }
        if n == 1 && msg.msg_flags & libc::MSG_CTRUNC == 0 && descriptors.len() == 1 {
            return Ok(descriptors.pop().unwrap());
        }
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "expected one log descriptor",
    ))
}

type Input = Box<dyn Write + Send>;
type Clients = Arc<Mutex<Vec<AttachedClient>>>;

struct AttachedClient {
    id: u64,
    queue: mpsc::SyncSender<(u8, Vec<u8>)>,
    connection: UnixStream,
    done: mpsc::Receiver<()>,
}

struct Attach {
    clients: Clients,
    input: Mutex<Option<Input>>,
    resize: Option<File>,
    stdin_once: bool,
    stdin_claimed: std::sync::atomic::AtomicBool,
}

fn attach(mut client: UnixStream, app: Arc<Attach>, stdin: bool) -> Result<()> {
    let (sender, rx) = mpsc::sync_channel(32);
    let (done, complete) = mpsc::channel();
    static CLIENT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let client_id = CLIENT_ID.fetch_add(1, Ordering::Relaxed);
    let connection = client.try_clone()?;
    app.clients.lock().unwrap().push(AttachedClient {
        id: client_id,
        queue: sender.clone(),
        connection,
        done: complete,
    });
    let app_clients = Arc::clone(&app.clients);
    let mut reader = client.try_clone()?;
    thread::spawn(move || {
        let owns_stdin =
            stdin && (!app.stdin_once || !app.stdin_claimed.swap(true, Ordering::AcqRel));
        let close_stdin = owns_stdin && app.stdin_once;
        while let Ok((tag, bytes)) = receive(&mut reader) {
            if tag == 0 && owns_stdin {
                let mut input = app.input.lock().unwrap();
                if bytes.is_empty() {
                    if close_stdin {
                        input.take();
                    }
                } else if let Some(input) = input.as_mut() {
                    let _ = input.write_all(&bytes);
                }
            } else if tag == 4 && bytes.len() == 4 {
                if let Some(master) = &app.resize {
                    resize_terminal(master, &bytes);
                }
            }
        }
        if close_stdin {
            app.input.lock().unwrap().take();
        }
        if sender.try_send((3, 0i32.to_be_bytes().to_vec())).is_err() {
            let _ = reader.shutdown(Shutdown::Both);
        }
    });
    client.set_write_timeout(Some(Duration::from_secs(5)))?;
    for (channel, data) in rx {
        if send(&mut client, channel, &data).is_err() || channel == 3 {
            break;
        }
    }
    let _ = client.shutdown(Shutdown::Both);
    app_clients
        .lock()
        .unwrap()
        .retain(|entry| entry.id != client_id);
    let _ = done.send(());
    Ok(())
}

fn configure_pty(command: &mut Command) {
    command.env("TERM", "xterm");
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY, 0) < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
}

fn resize_terminal(master: &File, data: &[u8]) {
    let size = libc::winsize {
        ws_col: u16::from_be_bytes([data[0], data[1]]),
        ws_row: u16::from_be_bytes([data[2], data[3]]),
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    unsafe {
        libc::ioctl(master.as_raw_fd(), libc::TIOCSWINSZ, &size);
    }
}

// PID 1 adopts and reaps orphaned application descendants as well as the processes
// it started. The registry lock orders spawn, signal and reap for each PID.
#[derive(Default)]
struct Reaper {
    children: Mutex<HashMap<i32, PendingChild>>,
    changed: Condvar,
}

struct PendingChild {
    identity: Arc<()>,
    exit: mpsc::Sender<io::Result<ExitStatus>>,
}

struct ChildStatus {
    identity: Arc<()>,
    exit: mpsc::Receiver<io::Result<ExitStatus>>,
}

impl Reaper {
    fn spawn(&self, command: &mut Command) -> io::Result<(Child, ChildStatus)> {
        let mut children = self.children.lock().unwrap();
        let child = command.spawn()?;
        let (sender, status) = mpsc::channel();
        let identity = Arc::new(());
        children.insert(
            child.id() as i32,
            PendingChild {
                identity: Arc::clone(&identity),
                exit: sender,
            },
        );
        self.changed.notify_one();
        Ok((
            child,
            ChildStatus {
                identity,
                exit: status,
            },
        ))
    }

    fn terminate(&self, pid: i32, identity: &Arc<()>) {
        let children = self.children.lock().unwrap();
        if children
            .get(&pid)
            .is_some_and(|child| Arc::ptr_eq(&child.identity, identity))
        {
            unsafe {
                libc::kill(-pid, libc::SIGKILL);
            }
        }
    }

    fn run(&self) {
        loop {
            let mut info = unsafe { std::mem::zeroed::<libc::siginfo_t>() };
            if unsafe { libc::waitid(libc::P_ALL, 0, &mut info, libc::WEXITED | libc::WNOWAIT) } < 0
            {
                let error = io::Error::last_os_error();
                match error.raw_os_error() {
                    Some(libc::EINTR) => continue,
                    Some(libc::ECHILD) => {
                        drop(
                            self.changed
                                .wait_while(self.children.lock().unwrap(), |children| {
                                    children.is_empty()
                                }),
                        );
                        continue;
                    }
                    _ => {
                        for (_, child) in self.children.lock().unwrap().drain() {
                            let _ = child.exit.send(Err(io::Error::from_raw_os_error(
                                error.raw_os_error().unwrap_or(libc::EIO),
                            )));
                        }
                        return;
                    }
                }
            }
            let pid = unsafe { info.si_pid() };
            let mut children = self.children.lock().unwrap();
            let status = children.remove(&pid);
            if status.is_some() {
                let _ = CHILD.compare_exchange(pid, 0, Ordering::Relaxed, Ordering::Relaxed);
                // The unreaped child still owns its PID while we stop its process group.
                unsafe {
                    libc::kill(-pid, libc::SIGKILL);
                }
            }
            let mut result = 0;
            let waited = unsafe { libc::waitpid(pid, &mut result, libc::WNOHANG) };
            if let Some(status) = status {
                let result = if waited == pid {
                    Ok(ExitStatus::from_raw(result))
                } else {
                    Err(io::Error::last_os_error())
                };
                let _ = status.exit.send(result);
            }
        }
    }
}
