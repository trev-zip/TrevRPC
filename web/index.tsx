import { repository, wiki } from "$lib/data/links";

import "./index.css";
import { render } from "@solidjs/web";

import { Header } from "./layout/header";
import { Calls } from "./sections/calls";
import { Compression } from "./sections/compression";
import { Datagrams } from "./sections/datagrams";
import { Droppable } from "./sections/droppable";
import { Fallback } from "./sections/fallback";
import { FirstCall } from "./sections/first-call";
import { Hero } from "./sections/hero";
import { Languages } from "./sections/languages";
import { Loss } from "./sections/loss";
import { Multipath } from "./sections/multipath";
import { Priority } from "./sections/priority";
import { Speed } from "./sections/speed";
import { Start } from "./sections/start";
import { Validation } from "./sections/validation";

function App() {
  return (
    <>
      <Header />
      <main>
        <Hero />
        <Calls />
        <Languages />
        <Loss />
        <Fallback />
        <Multipath />
        <FirstCall />
        <Compression />
        <Droppable />
        <Datagrams />
        <Priority />
        <Validation />
        <Speed />
        <Start />
      </main>
      <footer class="border-t border-line-subtle">
        <div class="mx-auto flex max-w-6xl flex-wrap gap-x-6 gap-y-2 px-4 py-8 text-sm text-foreground-subtle md:px-8">
          <span>TrevRPC is MIT licensed.</span>
          <a href={wiki} class="hover:text-foreground">
            Documentation
          </a>
          <a href={repository} class="hover:text-foreground">
            Source
          </a>
        </div>
      </footer>
    </>
  );
}

const root = document.getElementById("app");
if (!root) throw new Error("index.html has no #app element");

render(() => <App />, root);
