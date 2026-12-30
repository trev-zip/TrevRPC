# The website's example programs (web/sections/languages/examples), as they are run here: a directory
# for each language, so that a change to one builds that language again alone, and the protos. The
# clients call localhost, and those that trust only Mozilla's roots trust the test's CA too. The rest of
# each program is what the page shows.
{
  lib,
  runCommand,
}:
let
  root = ../../web/sections/languages/examples;
  names = [
    "countdown"
    "parrot"
    "weather"
  ];

  # The files of each language in every example, and what changes in its client.
  languages =
    let
      url = file: "substituteInPlace ${file} --replace-fail example.com:50051 localhost:50051";
      host = file: ''substituteInPlace ${file} --replace-fail '"example.com"' '"localhost"' '';
      both = extension: [
        "client.${extension}"
        "server.${extension}"
      ];
    in
    {
      elixir = {
        files = [
          "client.exs"
          "server.ex"
        ];
        adapt = host "client.exs";
      };
      erlang = {
        files = both "erl";
        adapt = host "client.erl";
      };
      gleam = {
        files = both "gleam";
        adapt = host "client.gleam";
      };
      go = {
        files = both "go";
        adapt = url "client.go";
      };
      kotlin = {
        files = [ "Client.kt" ];
        adapt = url "Client.kt";
      };
      nim = {
        files = both "nim";
        adapt = ''
          ${url "client.nim"}
          substituteInPlace client.nim --replace-fail 'client.connect(url)' \
            'client.connect(url, ChannelOptions(rootCertificates: readFile("ca.pem")))'
        '';
      };
      python = {
        files = [ "client.py" ];
        adapt = url "client.py";
      };
      rust = {
        files = both "rs";
        adapt = ''
          ${url "client.rs"}
          substituteInPlace client.rs --replace-fail '.connect()' \
            '.add_root_certificates(trust::certificates()).connect()'
          cat ${./rust/trust.rs} >> client.rs
        '';
      };
      swift = {
        files = [ "client.swift" ];
        adapt = url "client.swift";
      };
      typescript = {
        files = both "ts";
        adapt = url "client.ts";
      };
    };

  # Files of every example, given its name.
  select =
    files:
    lib.fileset.toSource {
      inherit root;
      fileset = lib.fileset.unions (
        lib.concatMap (example: map (file: root + "/${example}/${file}") (files example)) names
      );
    };

  regular =
    directory:
    lib.attrNames (lib.filterAttrs (_: type: type == "regular") (builtins.readDir directory));
  known =
    example:
    [ "${example}.proto" ] ++ lib.concatMap (language: language.files) (lib.attrValues languages);
in
# A program that nothing here builds would go unchecked.
assert lib.assertMsg (
  lib.attrNames (lib.filterAttrs (_: type: type == "directory") (builtins.readDir root)) == names
) "interop/examples checks the examples ${toString names}, and the website has others";
assert lib.all (
  example:
  let
    unknown = lib.subtractLists (known example) (regular (root + "/${example}"));
  in
  lib.assertMsg (
    unknown == [ ]
  ) "the website's ${example} example has ${toString unknown}, which interop/examples doesn't check"
) names;
lib.mapAttrs (
  language:
  { files, adapt }:
  runCommand "trevrpc-example-sources-${language}"
    {
      passthru = {
        inherit names;
        # Whether the language has servers, as well as clients.
        serves = lib.any (lib.hasPrefix "server.") files;
      };
    }
    ''
      cp -R --no-preserve=mode ${select (_: files)} "$out"
      for example in ${toString names}; do
        cd "$out/$example"
        ${adapt}
      done
    ''
) languages
// {
  protos = runCommand "trevrpc-example-protos" { } ''
    mkdir "$out"
    cp ${select (example: [ "${example}.proto" ])}/*/*.proto "$out"
  '';
}
