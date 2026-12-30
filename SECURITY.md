# Security Policy

## Reporting a vulnerability

**Please do not report security vulnerabilities through public GitHub issues.**

Instead, report them privately:

- Use **[GitHub Security Advisories](https://github.com/ubgo/workflow/security/advisories/new)** (preferred), or
- Email **khanakia@gmail.com** with the details.

Please include:

- A description of the vulnerability and its impact.
- Steps to reproduce (proof-of-concept if possible).
- The version, where runs are kept (memory, files, SQLite or Postgres) and the environment.

We will acknowledge your report within a few days and keep you updated on remediation. We ask that you give us a reasonable window to release a fix before any public disclosure, and we're happy to credit you in the advisory.

## Supported versions

| Version | Supported |
|---|---|
| the newest `v0.3.x` | ✅ |
| the newest `v0.2.x` | only faults that lose work or do it twice |
| older | ❌ |

Each module is tagged on its own, so "newest" means the newest tag of the module you use.

## Scope

In scope:

- An input, a result, a signal or a schedule's input that reaches SQL text instead of a bound parameter.
- A run that two workers hold at the same time and both write.
- A value that is saved in the clear although the host was given an encrypting codec, or a value whose type is marked with `WorkflowSecret` that is saved at all.
- An answer of the `admin` handler to a caller that your `Auth` did not let in.

Out of scope: what your own actions do with their input, and the safety of the database server and its passwords.
