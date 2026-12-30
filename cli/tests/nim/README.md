The protos `protoc-gen-trevrpc-nim` is tested on, as `trevrpc` runs it, by `../nim_generator.rs`,
which lists the options each directory runs with. `expected/` holds what each run generates, or the
error `trevrpc` prints. `services.nim` in `trevrpc-nim` writes the same modules for `importProto`,
whose tests compile and run them.
