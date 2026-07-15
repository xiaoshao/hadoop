fn main() {
    if let Err(e) = fsimage_merge::cli::run() {
        eprintln!("{e:#}");
        std::process::exit(1);
    }
}
