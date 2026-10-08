
# Rules for AI Agents
1. **No Obvious Comments:** NEVER add obvious or trivial comments to the code, SQL files, or documentation. Comments should strictly be used to explain complex business logic, edge cases, or non-obvious technical decisions.
2. **Postgres First:** The database is PostgreSQL. Use features native to Postgres (like `NUMERIC` types for big integers, `UUID`, etc.) when working with SQL or schemas.
3. **Keep SQL clean:** Do not write comments like `-- Create table X` before a `CREATE TABLE X` statement.
4. **Data Isolation:** Migrations (schema only) go into `crates/rustody-db/migrations`, and data fixtures go into `crates/rustody-db/fixtures`.
5. **Base units only:** Financial amounts should always be represented and stored in base atomic units (e.g., wei, satoshis). Formatting should be done exclusively at the presentation layer using the `decimals` field of the `assets` table.
6. **API Segregation:** Administrative operations (like tenant creation) belong in `manager-api` (avoiding the word "admin" in external-facing components). Client operations belong in `tenant-api`. Swagger UI must be disabled in production (`APP_ENV=prod`).
7. **Zero-Trust Secrets (Vault):** Address generation and transaction signing are delegated to a Hashicorp Vault Custom Secrets Engine (Go plugin). The Rust backend (Rustody) must never hold private keys or Seeds in memory. 
8. **Hardened Derivation Only:** All address derivation is Hardened. Vault manages one Seed per tenant. EVM networks share the same `coin_type=60` path so a tenant gets the same address across Ethereum, BSC, Arbitrum, etc. Bitcoin and other non-EVM chains use their respective `coin_type`.
9. **No Unit Tests:** Do not write, run, or maintain unit tests at this stage of the project.
10. **Synchronize Schema/Fixtures and Documentation:** Whenever you make changes that alter the base schema or fixtures, you must update the corresponding sections of `README.md` to reflect these changes.

## Code Navigation & Workspace Rules

- **Rust MCP Server is ACTIVE:** This workspace is strictly integrated with a Rust MCP (Model Context Protocol) Server.
- **RESTRICTION:** DO NOT use raw shell commands like `grep`, `cat`, `find`, or `rg` to search the codebase, read files, or look for definitions.
- **MANDATORY ACTION:** You MUST ALWAYS use the MCP Server tools for any code intelligence tasks. Use MCP to read files, find references, inspect structs/traits, and navigate the AST. Rely on the semantic context provided by MCP rather than raw text matching.
