# web

TrevRPC's website: one long page that scrolls down through animations of how TrevRPC works. Every
yellow ball is a protobuf message flying across the page, from a client on the left to a server on
the right or back. It is a static [SolidJS](https://www.solidjs.com/) site, built with
[Vite](https://vite.dev/) and styled with [Tailwind CSS](https://tailwindcss.com/); it talks to no
server, and the documentation it links to is the [wiki](https://trev.zip/llc/TrevRPC/wiki).

## sections

Each section has its title and text in the page's column, and its animation under them, as wide as
the page.

| id            | shows                                                                                                 |
| ------------- | ----------------------------------------------------------------------------------------------------- |
| `top`         | one QUIC connection carrying messages both ways on several streams                                    |
| `calls`       | unary, server-streaming, client-streaming and bidirectional calls                                     |
| `languages`   | the server and client of an example, each in the language chosen for it                               |
| `loss`        | the same losses over TCP, which holds up every call, and over QUIC, which holds up one stream         |
| `fallback`    | a client racing QUIC and the TCP fallback, on an open network and behind a firewall that drops UDP    |
| `multipath`   | a connection whose Wi-Fi fails going on over mobile data, which sends what was lost again             |
| `first-call`  | the handshakes before a first call over gRPC, Connect, TrevRPC, and TrevRPC with 0-RTT early data     |
| `compression` | pipes packed with log records, each as big as its bytes there and back, so smaller ones fit more      |
| `droppable`   | live frames over a link that congests: a stream's send queue grows, a droppable call drops stale ones |
| `datagrams`   | the same losses on a stream, which holds up what follows, and as datagrams, which just lose the one   |
| `priority`    | a call's stream and a backup's joining one connection: taking turns, or the call going first          |
| `validation`  | requests that break their rules, turned back at the server's check, or at the client's own one        |
| `speed`       | races between gRPC, Connect and TrevRPC at their measured rates, for three benchmarks                 |
| `start`       | how to start, and links to the guides                                                                 |

The page never scrolls sideways. Every animation runs only while it is on screen, and visitors who
prefer reduced motion get a still frame of it.

The figures the sections show are copied from the wiki into
[`lib/data/benchmarks.ts`](lib/data/benchmarks.ts), with links back to it. Most are from its
[Benchmarks](https://trev.zip/llc/TrevRPC/wiki/Benchmarks) page (`wiki/Benchmarks.md`), the ages of
live frames from [Streaming Media](https://trev.zip/llc/TrevRPC/wiki/Streaming-Media)
(`wiki/Streaming-Media.md`), and the pause when a phone's Wi-Fi fails from
[Changing networks](https://trev.zip/llc/TrevRPC/wiki/Kotlin-Guide#changing-networks) in the Kotlin
guide (`wiki/Kotlin-Guide.md`). Update them together with those pages when they are measured again:
the tests fail when a figure is no longer in the section of the wiki it links to, or that section is
gone.

## animations

Each animation is a scene: a small simulation that a [`Stage`](lib/stage/stage.tsx) steps and draws
on a canvas. Messages enter from beyond the left edge of the canvas and leave past the right (or
the other way for responses), so they fly across the page; the client and server are named under
the pipes at the left and right.

The simulation, in [`lib/sim`](lib/sim), has no DOM and has unit tests. A `Link` is one direction of
a connection: a queue at the sender, a bandwidth that lets one message at a time enter, a latency,
and a place along it where a message may be lost, such as a check that rejects it or a firewall. A
`World` runs a scene's links on one clock with the things the scene does on a schedule.

The lost-packets and datagrams sections show what a loss holds up with a `HoldLine`. What follows a
lost message keeps coming, greyed, but the server can't deliver it, so it stacks up at a line there
with a number that counts it: every later message on a TCP connection, those of its own stream on
QUIC, nothing for datagrams. The client sends the lost message again in its stream's next turn, in
place of a new one, and when it reaches the line the whole stack is delivered with it. Every row of
a section sends the same messages at the same times and loses the same ones, so only what happens at
the line differs.

The compression section needs no simulation:
its pipes are conveyor belts of balls drawn to scale, packed in staggered rows and spaced so that
each pipe carries the same bytes a second.

[`lib/stage`](lib/stage) draws them: pipes, and a link's messages as they queue, cross, and are
delivered, lost or dropped. A link's messages are one line, from those just delivered and leaving
to those still queued, and none passes the one ahead of it: one that catches up stops behind it,
and one whose place moves forward at once, as in a queue whose head leaves, glides there; a scene
that draws a queue of its own lines it up the same way with [`QueuedLine`](lib/stage/line.ts). A
link's lane can bend, as two streams' lanes do where they join one connection. Its colors are the theme's,
read from [`theme.css`](theme.css), and follow the theme switch. Every color that text is written in has a
contrast of at least 4.5:1 with what is behind it, on the canvases and in the page, which the tests
of the theme and of the scenes' text check.

Every stage runs on one shared animation loop, at no more than 60 to 75 frames a second, and draws
on an opaque canvas, which composites faster than a transparent one. Balls are drawn one path each:
measured in Chromium, that is faster than one path of them all or than copying them from cached
sprites.

A new section is a directory in [`sections`](sections) with its `index.tsx`, which lays itself out
with `Section`, and usually a `scene.ts`; add it to `App` in [`index.tsx`](index.tsx).

## code

Code on the page, such as a section's proto, is a file next to the section that imports it with
`?highlight`:

```tsx
import { Code } from "$lib/code";

import greeter from "./greeter.proto?highlight";

<Code snippet={greeter} />;
```

[`vite/highlight.ts`](vite/highlight.ts) highlights it with [Shiki](https://shiki.style/) when the
site is built, in Catppuccin Latte and Mocha to match the theme, with the colors that are too light
to read made darker, so the page gets only the tokens and none of the highlighter. The language
comes from the file's extension: `.proto`, `.go`, `.rs`, `.ts`, `.js`, `.kt`, `.kts`, `.py`,
`.swift`, `.erl`, `.ex`, `.exs`, `.gleam`, `.nim`, `.toml`, and `.shell` for commands to type (`.sh`
files are shellchecked as scripts). Add others to `languages` there. Snippets are formatted with the
rest of the repository by `nix fmt`, but for the `.proto` ones, which put each option on its own
line to fit a phone, where `buf format` would join them. A line too long for its box wraps, further
in than its own start.

The languages section shows a program for each side of each of its examples, in every language, from
[`sections/languages/examples`](sections/languages/examples). Each is loaded when it is chosen, so
that the page doesn't start with them all. They import packages and generated code that the site
doesn't have, so its type check and oxlint leave them out: the `interop-examples` check compiles
them and runs them against each other ([Website examples](../interop/README.md#website-examples)).
Visitors copy them, so they have to work with code generated from the protos as shown, without other
options, print what a stream brings as it arrives, and read each call to its end. A new language or
example goes into that check and into [`examples.ts`](sections/languages/examples.ts), whose test
checks that no program is missing.

These programs are formatted to 60 columns, which fit side by side, and the protos to 48, which its
test checks. The formatters that take a width have it in `examples` (`rustfmt.toml`, `ruff.toml`,
`.editorconfig` for ktlint and `.swift-format`) or in [`.oxfmtrc.json`](.oxfmtrc.json). `nix fmt`
leaves out the Nim ones, as nph takes no width, and Go, Erlang, Elixir and Gleam need their lines
broken by hand.

## development

Inside the development shell, from this directory:

```sh
npm install
npm run dev
```

The site is served at http://localhost:3000 with hot reloading.

| command         | description                                 |
| --------------- | ------------------------------------------- |
| `npm run dev`   | start the development server                |
| `npm run build` | build the site into `dist/`                 |
| `npm run serve` | preview the build                           |
| `npm test`      | run the [Vitest](https://vitest.dev/) tests |

`nix build .#trevrpc-web.site` builds the site, after running the tests, into a directory any static
web server can serve, with a gzip, Brotli and zstd copy next to each file that isn't an image, video
or font, which are compressed already (`compressed` in [`site.nix`](site.nix)). Formatting and
linting use [oxfmt](https://oxc.rs/docs/guide/usage/formatter) and
[oxlint](https://oxc.rs/docs/guide/usage/linter); both run in `nix flake check`.

## serving

`nix run .#trevrpc-web` serves the built site with
[static-web-server](https://static-web-server.net/) at http://localhost:8080. It sends each browser
the compressed copy it accepts, answers `/health` with 200 for health checks, and tells browsers to
check the page on every visit but keep the scripts and styles, whose names change with their
contents, for good ([`static-web-server.toml`](static-web-server.toml)). Its
[environment variables and flags](https://static-web-server.net/configuration/environment-variables/)
override any of that, such as `SERVER_PORT` for the port.

The same server is the container image, which each release of the website, tagged `web/v<version>`
and versioned on its own, pushes for amd64 and arm64:

```sh
docker run -p 8080:8080 trev.zip/llc/trevrpc/web
```

`nix build .#images.x86_64-linux.trevrpc-web` builds the image for `docker load`.

### layout

| path        | description                                                        |
| ----------- | ------------------------------------------------------------------ |
| `index.tsx` | entry point and the order of the sections                          |
| `index.css` | Tailwind setup                                                     |
| `theme.css` | theme colors, Catppuccin Latte and Mocha with the messages' yellow |
| `layout/`   | the header and the theme switch                                    |
| `sections/` | one directory per section, with its text, its scene and its code   |
| `lib/`      | the simulation, the stage that draws it, code, figures and buttons |
| `vite/`     | the Vite plugin that highlights code when the site is built        |
| `public/`   | static files copied into the build as-is                           |

Import shared code with the `$lib/*` alias.
