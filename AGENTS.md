# Rules for AI Agents

1. **No Obvious Comments:** NEVER add obvious or trivial comments to the code, SQL files, or documentation. Comments should strictly be used to explain complex business logic, edge cases, or non-obvious technical decisions.
2. **Postgres First:** The database is PostgreSQL. Use features native to Postgres (like `NUMERIC` types for big integers, `UUID`, etc.) when working with SQL or schemas.
3. **Keep SQL clean:** Do not write comments like `-- Create table X` before a `CREATE TABLE X` statement.
4. **Data Isolation:** Migrations (schema only) go into `crates/rustody-db/migrations`, and data fixtures go into `crates/rustody-db/fixtures`.
5. **Base units only:** Financial amounts should always be represented and stored in base atomic units (e.g., wei, satoshis). Formatting should be done exclusively at the presentation layer using the `decimals` field of the `assets` table.
