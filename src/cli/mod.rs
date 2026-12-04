use clap::{Args, Parser, Subcommand};

#[derive(Debug, Parser)]
#[command(
    name = "oll",
    version,
    about = "Best document manager in the world",
    arg_required_else_help = true
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    Run(RunArgs),
}

#[derive(Debug, Args)]
pub struct RunArgs {}
