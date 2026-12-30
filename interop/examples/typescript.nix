# The TypeScript programs, type-checked and compiled with tsc, and run by Node.js.
{
  lib,
  runCommand,
  nodejs_26,
  runtimeShell,
  typescript,
  sources,
  bindings,
  trevrpc-js,
  trevrpc-js-native,
}:
runCommand "trevrpc-examples-typescript" { nativeBuildInputs = [ typescript ]; } ''
  root=$out/lib/examples
  mkdir -p "$out/bin" "$root/node_modules/@bufbuild" "$root/node_modules/@trevrpc"
  cd "$root"
  # The bindings and trevrpc have to share one copy of protobuf-es, as npm would install it.
  modules=${trevrpc-js}/lib/node_modules/trevrpc
  cp -R --no-preserve=mode $modules node_modules/trevrpc
  mv node_modules/trevrpc/node_modules/@bufbuild/protobuf node_modules/@bufbuild/
  ln -s ${trevrpc-js-native}/lib/node_modules/@trevrpc/native node_modules/@trevrpc/native

  echo '{ "type": "module" }' > package.json
  cp ${./typescript/tsconfig.json} tsconfig.json
  cp ${./typescript/node.d.ts} node.d.ts
  cp -R --no-preserve=mode ${bindings}/typescript gen
  for example in ${toString sources.names}; do
    for role in server client; do
      cp ${sources}/$example/$role.ts $example-$role.ts
      printf '#!%s\nexec %s %s\n' ${runtimeShell} ${lib.getExe nodejs_26} \
        "$root/out/$example-$role.js" > "$out/bin/$example-$role"
    done
  done
  chmod +x "$out"/bin/*
  tsc -p .
''
