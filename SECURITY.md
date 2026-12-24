# Security policy

## Reporting a vulnerability

Please **do not open a public issue** for a security problem.

Report it privately through GitHub instead: on the repository's **Security**
tab, choose **Report a vulnerability**. That opens a private advisory that only
the maintainers can see.

Include what you can of:

- the endpoint or component affected (`/ingest`, the snapshot loader, …)
- a request, input file or sequence of steps that reproduces it
- what happened and what you expected — a crash, unbounded memory or CPU, a
  number that is wrong, data from one client reaching another

You should get an acknowledgement within a week. Once a fix is ready it is
released and the advisory is published, crediting you unless you would rather
not be named.

## Supported versions

Until 1.0, only the latest release and `main` receive security fixes.

## What is in scope

MetricFlow is meant to survive hostile *traffic*. Anything that lets a request
crash the server, grow its memory or CPU without bound, get past a limit it
documents, or make it report numbers it never recorded is a vulnerability.
The limits it promises are described in [README.md](README.md) and argued in
[DESIGN.md](DESIGN.md) — §17, §26–§29 and §35 are the relevant sections.

Some things are deliberate and are **not** vulnerabilities by themselves:

- **There is no authentication.** Anyone who can reach the port can write and
  read metrics. Put the server behind something that authenticates callers if
  it faces untrusted networks.
- **`X-Client-ID` is self-asserted** (§29). It isolates honest clients from
  each other's mistakes; it does not stop a caller from claiming another
  client's ID. A deployment facing untrusted callers should set the header at
  a trusted proxy and strip what the caller sent.
- **Snapshot files must be kept private** (§32, README "Surviving a
  restart"). They contain the key that decides which shard a metric lives on.
  A report that a world-readable snapshot leaks that key is expected; a report
  that MetricFlow *writes* one world-readable is a bug.
