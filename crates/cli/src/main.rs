//! The `stratwright` binary: the command line with the built-in strategy
//! kinds.

fn main() {
    stratwright_cli::main_with(stratwright_cli::Registry::builtin());
}
