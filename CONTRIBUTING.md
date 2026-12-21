# 🤝 Contributing to stratwright

Thanks for helping. stratwright moves real orders when someone points it at
a real account, so the bar for changes is correctness first. This page says
how to get a change merged.

## Ground rules

- **Never commit secrets.** Keys come only from the environment (see
  `scripts/paper-env.sh`). `.env` files are git-ignored. CI fails on
  key-shaped strings, and GitHub push protection is on.
- **Paper only.** Test against paper accounts and mocks. Pull requests
  must not run, or ask reviewers to run, anything against a live account.
- **No proprietary strategies.** Reference strategies are public textbook
  ones. Don't contribute logic you aren't free to publish.

## The determinism contract

The engine runs the same strategy in backtests, on paper and live, and a
journal must replay to identical commands. So in `core`, `engine`, `sim`
and `strategies`:

- no wall clock (`SystemTime`, `Instant`, `jiff::Timestamp::now`): time
  comes from events;
- no `HashMap` or `HashSet`: use `BTreeMap`, `BTreeSet` or `IndexMap`;
- money is `Decimal`; market data is `f64`. The only bridge is
  `Price::from_f64` / `Qty::from_f64`;
- randomness comes only from the engine's seeded RNG.

Clippy configuration (`crates/*/clippy.toml`) and
`scripts/check-invariants.sh` enforce most of this. Explain anything they
can't catch in your PR.

## The local gate (what CI runs)

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features
cargo test --workspace --all-targets --all-features
cargo test -p stratwright-strategies --release     # lookahead + throughput floor
cargo +1.89 check --workspace --all-targets --all-features   # MSRV
cargo deny check
scripts/check-invariants.sh

# Python bindings
python -m venv .venv && . .venv/bin/activate
pip install "maturin>=1.7,<2" "pytest>=8" "polars>=1"
maturin develop -m crates/py/Cargo.toml && pytest -q crates/py/tests_py
```

## Making a change

1. **Open an issue first** for anything bigger than a fix, so the design
   can be agreed before code is written.
2. **Write the test first.** A bug fix comes with a test that fails without
   it. For order-path changes, show that the test catches the bug: break
   the code on purpose and watch the test fail. For a whole crate, the
   **Mutants** workflow does that on GitHub's runners: Actions → Mutants →
   Run workflow, or
   `gh workflow run mutants.yml -f package=stratwright-alpaca -f file=crates/alpaca/src/venue.rs`.
   The run's summary lists the changes no test noticed.
3. **Record decisions.** Architecture choices get an ADR in `docs/adr/`
   (copy `0000-template.md`).
4. **New venues** implement the `Venue` trait and must pass the venue kit
   (`crates/venue-tests`) against a mock of the venue.
5. **Update `CHANGELOG.md`** under `[Unreleased]`.
6. Open a pull request against `main`. All CI checks must be green to
   merge, and `main` takes changes only through pull requests.

## Style

- `rustfmt` defaults. MSRV is 1.89, and let-chains are fine.
- Comments say *why*, not *what*. Public items have doc comments.
- Error messages say what was refused and why.

## License of contributions

Unless you explicitly state otherwise, any contribution intentionally
submitted for inclusion in the work by you, as defined in the Apache-2.0
license, shall be dual licensed as MIT OR Apache-2.0, without any
additional terms or conditions.
