# cc

## Build and run

```sh
./run.sh broker     --id <id> --config <absolute path>
./run.sh publisher  --id <id> --config <absolute path>
./run.sh subscriber --id <id> --config <absolute path>
```

`run.sh` builds `src/` into `bin/cc` on first run and whenever `src/` changes.
Manual build: `cd src && go build -o ../bin/cc .`

## Test

```sh
cd src
gofmt -l .      # must print nothing
go vet ./...
go test ./...
```

End-to-end scenarios on loopback, with and without packet loss, are in
`test/` (see `test/README.md`):

```sh
go -C test run ./scenario all
```

Fuzz the decoders (one target per run; a failing input is saved under
`testdata/fuzz/` and runs with every `go test` from then on, so commit it):

```sh
go test -run '^$' -fuzz '^FuzzDecodeEvent$' -fuzztime 30s ./protocol/
go test -run '^$' -fuzz '^FuzzReadFrame$'   -fuzztime 30s ./protocol/
```

## Delivery

`CC-TP2-PL<Turno>-G<Grupo>.zip`, with at its root:

```
run.sh
src/
relatorio.pdf   # final delivery only
```

Leave `bin/` out.
