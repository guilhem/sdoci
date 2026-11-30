use anyhow::{Context, Result, bail};
use std::{
    env,
    fs::File,
    io::{Write, stderr, stdin, stdout},
    time::Duration,
};
use oci_systemd::{Auth, Config, Runtime};

fn main() {
    match run() {
        Ok(code) => std::process::exit(code),
        Err(error) => {
            eprintln!("{error:#}");
            std::process::exit(1);
        }
    }
}

fn run() -> Result<i32> {
    let mut args = env::args().skip(1);
    let operation = args.next().unwrap_or_else(|| "help".into());
    if operation == "help" {
        println!(
            "Usage: oci-systemd pull IMAGE [--auth-stdin] | sandbox JSON | create JSON | start ID | status ID | stats ID | exec ID COMMAND [ARGS...] | stop ID | remove ID | remove-sandbox ID | reopen-log ID"
        );
        return Ok(0);
    }
    let id = args
        .next()
        .context("an identifier or JSON file is required")?;
    let mut config = Config::default();
    if let Some(path) = env::var_os("SYSTEMD_RUNNER_CNI_BIN") {
        config.cni_bin = path.into();
    }
    if let Some(path) = env::var_os("SYSTEMD_RUNNER_LAUNCHER") {
        config.launcher = path.into();
    }
    if let Some(slice) = env::var_os("SYSTEMD_RUNNER_SLICE") {
        config.slice = slice
            .into_string()
            .map_err(|_| anyhow::anyhow!("invalid slice"))?;
    }
    let runtime = Runtime::open(config)?;
    match operation.as_str() {
        "pull" => {
            let auth: Option<Auth> = match args.next().as_deref() {
                None => None,
                Some("--auth-stdin") if args.next().is_none() => Some(
                    serde_json::from_reader(stdin().lock()).context("read registry credentials")?,
                ),
                _ => bail!("expected --auth-stdin"),
            };
            println!(
                "{}",
                serde_json::to_string(&runtime.pull(&id, auth.as_ref())?)?
            );
        }
        "sandbox" => println!(
            "{}",
            serde_json::to_string(&runtime.sandbox(serde_json::from_reader(File::open(&id)?)?)?)?
        ),
        "create" => println!(
            "{}",
            serde_json::to_string(&runtime.create(serde_json::from_reader(File::open(&id)?)?)?)?
        ),
        "status" => println!(
            "{}",
            serde_json::to_string(&runtime.container_status(&id)?)?
        ),
        "stats" => println!("{:?}", runtime.stats(&id)?),
        "start" => runtime.start(&id)?,
        "stop" => runtime.stop(&id, Duration::from_secs(5))?,
        "remove" => runtime.remove(&id)?,
        "remove-sandbox" => runtime.remove_sandbox(&id)?,
        "reopen-log" => runtime.reopen_log(&id)?,
        "exec" => {
            let output =
                runtime.exec_sync(&id, &args.collect::<Vec<_>>(), Duration::from_secs(20))?;
            stdout().write_all(&output.stdout)?;
            stderr().write_all(&output.stderr)?;
            return Ok(output.exit_code);
        }
        _ => bail!("unknown operation {operation}"),
    }
    Ok(0)
}
