# The Python programs, type-checked with pyrefly.
{
  runCommand,
  pyrefly,
  runtimeShell,
  sources,
  bindings,
  trevrpc-py,
}:
runCommand "trevrpc-examples-python" { nativeBuildInputs = [ pyrefly ]; } ''
  root=$out/lib/examples
  mkdir -p "$out/bin" "$root"
  cd "$root"
  cp -R --no-preserve=mode ${bindings}/python gen
  for example in ${toString sources.names}; do
    cp ${sources}/$example/client.py ''${example}_client.py
    printf '#!%s\nexec %s %s\n' ${runtimeShell} ${trevrpc-py}/bin/python \
      "$root/''${example}_client.py" > "$out/bin/$example-client"
  done
  chmod +x "$out"/bin/*
  touch pyrefly.toml
  pyrefly check --python-interpreter-path ${trevrpc-py}/bin/python ./*_client.py
''
