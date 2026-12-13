# Contributing to Patina

Read [AGENTS.md](AGENTS.md) for the project's invariants and conventions. A change is done when it works end to end. Follow it through every affected layer, update generated bindings and documentation where needed, and verify the behavior a user sees.

## Development setup

Use the Rust toolchain pinned in [rust-toolchain.toml](rust-toolchain.toml), Node from `.nvmrc`, and pnpm from `package.json`. Install `just` and `cargo-nextest`, then run `pnpm install` from the repository root.

For database tests, point `TEST_DATABASE_URL` at a fresh PostgreSQL 18 test database and export the test keys and settings from the `env` block in [CI](.github/workflows/ci.yml). See [AGENTS.md](AGENTS.md#commands) for database isolation rules.

## Checks

Run the relevant checks from the repository root, replacing `<crate>` with a package name such as `patina-runtime`:

```sh
just check
just test -p <crate>
pnpm lint
pnpm typecheck
pnpm check:openapi
```

Format Markdown with Prettier.

## License

Contributions are licensed under Apache-2.0, the same license as Patina (inbound = outbound). See section 5 of the [license](LICENSE).
