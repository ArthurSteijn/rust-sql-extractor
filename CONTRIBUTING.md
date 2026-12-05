# Contributing to rust-sql-extractor

First off, thank you for considering contributing to `rust-sql-extractor`! It's people like you that make the open-source community such a great place to learn, inspire, and create.

## 🚀 Getting Started

### Prerequisites
- **Rust:** You'll need Rust 1.75+ installed via [rustup](https://rustup.rs/).
- **Database:** A Microsoft SQL Server (MSSQL) database for running integration tests.

### Local Setup
1. Fork the repository on GitHub and clone your fork locally:
   ```bash
   git clone https://github.com/YOUR_USERNAME/rust-sql-extractor.git
   cd rust-sql-extractor
   ```
2. Create your `.env` file for tests. You can copy the provided example:
   ```bash
   cp .env.example .env
   ```
3. Update the `MSSQL_CONN` variable in your `.env` file with a valid connection string to your test SQL Server instance.

## 🛠️ Development Workflow

### 1. Create a Branch
Create a new branch for your feature or bug fix:
```bash
git checkout -b feature/my-awesome-feature
# or
git checkout -b fix/issue-number
```

### 2. Make Your Changes
Make sure your code adheres to standard Rust idioms. We use standard Rust tooling for linting and formatting.

### 3. Format and Lint
Before committing, ensure your code is properly formatted and passes all lint checks:
```bash
# Format your code
cargo fmt --all

# Run the linter
cargo clippy --all-targets --all-features -- -D warnings
```

### 4. Running Tests
We have two types of tests: unit tests and integration tests.

**Unit Tests** (does not require a database connection):
```bash
cargo test
```

**Integration Tests** (requires `MSSQL_CONN` in your `.env` or environment variables):
```bash
# Run tests connecting to the database and saving delta files
cargo test --features mssql,delta -- --nocapture
```
*Note: Some integration tests require additional Azure or Fabric tokens (`ONELAKE_URL`, `ONELAKE_BEARER_TOKEN`, etc.). See the test files for more details if you are working on OneLake integrations.*

## 📤 Submitting a Pull Request

1. Commit your changes with clear, descriptive commit messages.
2. Push your branch to your fork:
   ```bash
   git push origin feature/my-awesome-feature
   ```
3. Open a Pull Request against the `main` branch of this repository.
4. Fill out the provided Pull Request Template, making sure to describe the problem you're solving and how you tested your solution.
5. A maintainer will review your PR and may request changes before merging.

## 🐛 Found a Bug or Have a Feature Request?
Please use the GitHub Issue Tracker to report bugs or suggest new features. Ensure you fill out the issue template with as much detail as possible to help us reproduce the problem or understand your use case.
