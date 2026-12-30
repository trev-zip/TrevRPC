# The Go programs, in the module of the runtime, whose dependencies are vendored. The servers are built
# a second time in libexec/, watched by go/watch.go.
{
  trevrpc-go,
  sources,
  bindings,
}:
trevrpc-go.overrideAttrs {
  name = "trevrpc-examples-go";

  buildPhase = ''
    runHook preBuild

    # example.com/gen, the module of the bindings, as `go mod vendor` would have it.
    chmod u+w vendor vendor/modules.txt
    mkdir -p examples vendor/example.com
    cp -R --no-preserve=mode ${bindings}/go examples/gen
    printf 'module example.com/gen\n\ngo 1.26.0\n' > examples/gen/go.mod
    cp -R examples/gen vendor/example.com/gen
    printf '\nrequire example.com/gen v0.0.0\n\nreplace example.com/gen => ./examples/gen\n' >> go.mod
    {
      printf '# example.com/gen v0.0.0 => ./examples/gen\n## explicit; go 1.26.0\n'
      printf 'example.com/gen/%s\n' ${toString sources.names}
      echo '# example.com/gen => ./examples/gen'
    } >> vendor/modules.txt

    for example in ${toString sources.names}; do
      for role in server client; do
        install -Dm644 ${sources}/$example/$role.go examples/$example-$role/main.go
      done
      mkdir -p examples/watched/$example-server
      cp ${./go/watch.go} examples/watched/$example-server/watch.go
      substitute ${sources}/$example/server.go examples/watched/$example-server/main.go \
        --replace-fail 'Server(server, service{})' $'Server(server, service{})\n\twatch(server)'
    done
    substituteInPlace examples/watched/countdown-server/main.go \
      --replace-fail 'time.After(time.Second)' 'released(time.Second)'
    substituteInPlace examples/watched/{countdown,parrot}-server/main.go \
      --replace-fail 'trevrpc.StreamFromSeq(' 'held('

    go vet ./examples/...
    mkdir -p "$out/bin" "$out/libexec"
    go build -o "$out/bin/" ./examples/*-{server,client}
    go build -o "$out/libexec/" ./examples/watched/...

    runHook postBuild
  '';
  installPhase = "true";
  doInstallCheck = false;
}
