fn main() {
    match sdoci::launch() {
        Ok(status) => std::process::exit(status),
        Err(error) => {
            eprintln!("{error:#}");
            std::process::exit(125);
        }
    }
}
