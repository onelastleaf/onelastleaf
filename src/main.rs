use clap::Parser;
use onelastleaf::cli::Cli;

fn main() {
    let cli = Cli::parse();

    println!("Hello, {}", cli.name);
}
