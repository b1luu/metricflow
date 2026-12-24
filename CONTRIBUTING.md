# Contributing to MetricFlow

Thanks for taking an interest. Bug reports, questions and pull requests are
all welcome.

## Before you start

- **Bugs:** open an issue with a reproduction — a request, a test, or a
  `loadgen` command. A failing test is the most useful bug report there is.
- **Security problems:** do not open an issue. See [SECURITY.md](SECURITY.md).
- **New features:** open an issue first to talk it over. MetricFlow is small
  on purpose, and the [Status](README.md#status) section lists what it
  deliberately does not do. Agreeing on the shape before the code saves
  everyone a rewrite.

## Getting set up

You need Go at the version in [`go.mod`](go.mod). Nothing else: the server
uses only the standard library.

```
git clone https://github.com/b1luu/metricflow
cd metricflow
go test ./...
```

The README's [Test](README.md#test) section covers running single tests,
repeating flaky ones and benchmarking.

## What a pull request needs

CI runs all of these. Running them yourself first saves a round trip.

```
gofmt -l .                     # must print nothing
go vet ./...
go test ./... -race -count=1   # the race detector needs a 64-bit C toolchain
make mutation-diff             # mutation testing on the lines you changed
```

If you touched `parse.go`, also run the fuzzer for a minute. The parser is
only correct while it agrees with `encoding/json` (DESIGN §30):

```
go test -run='^$' -fuzz=FuzzParseEventAgreesWithEncodingJSON -fuzztime=60s .
```

### The rules the codebase holds itself to

- **Standard library only** in the server. A new dependency needs a very
  strong argument, made in the issue first.
- **Exactness.** The events the server says it accepted are exactly the
  events it recorded — not approximately. A change on the ingest path should
  keep `loadgen`'s `verify: OK` and the concurrency tests in
  `harness_test.go` passing.
- **Every limit is bounded and reported.** A new input, endpoint or
  background loop needs a bound on its size, its time and its memory. A value
  outside a limit is an error, never something silently clamped.
- **Tests come with the change.** A bug fix needs a test that fails without
  it. The mutation gate in `.gremlins.yaml` will notice a change that no test
  can tell apart from a broken one.

### Write down why

[DESIGN.md](DESIGN.md) records why the code looks the way it does. If your
change makes a decision someone might later question — a new limit, a
different data structure, a trade-off you measured — add a numbered section
for it:

- open with a `> **In one line:**` summary, like every other section
- add it to the index at the top
- give the numbers if you measured something, and the machine you measured on

Code comments point at sections as `§N`, so a reader can jump from a strange
line straight to the reasoning behind it.

### Commits

Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/):
`fix(snapshot): …`, `feat: …`, `docs: …`, `test: …`, `chore: …`. Keep each
commit to one logical change; a pull request can hold several.

## License

MetricFlow is licensed under the [Apache License 2.0](LICENSE). By submitting
a contribution you agree that it is licensed under the same terms, as
section 5 of the license describes.
