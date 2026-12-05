// A browser reader that asks for control frames: the `subscribe` sketch from
// docs/SPEC.md §2 ("Control frames"), taken from the SPEC verbatim, in Node's
// built-in `WebSocket`, the WHATWG API every browser exposes.
//
//   node control.mjs <ws://host:port/stream?offset=1> <path/to/SPEC.md> <rows>
//
// Reads until it has <rows> rows, and the `replay_end` mark if the greeting
// listed it, then prints what it saw as one JSON object: the protocols each
// connection offered, the one selected, the kinds listed, every row's offset
// and every control frame, in the order they arrived.
import fs from "node:fs";

const [, , url, specPath, rows] = process.argv;
const spec = fs.readFileSync(specPath, "utf8");
const blocks = [...spec.matchAll(/```js\n([\s\S]*?)```/g)].map((m) => m[1]);
const source = blocks.find((block) => block.includes("function subscribe("));
const subscribe = new Function(`${source}\nreturn subscribe;`)();

const out = { offered: [], protocol: null, kinds: null, order: [] };
const Native = globalThis.WebSocket;
globalThis.WebSocket = class extends Native {
  constructor(target, protocols) {
    super(target, protocols);
    out.offered.push(protocols ?? []);
    this.addEventListener("open", () => (out.protocol = this.protocol));
  }
};

const done = () => {
  const seen = out.order.filter((item) => typeof item === "number").length;
  const marked = !out.kinds.includes("replay_end") || out.order.some((item) => typeof item === "object");
  if (seen >= Number(rows) && marked) {
    console.log(JSON.stringify(out));
    process.exit(0);
  }
};

setTimeout(() => {
  console.log(JSON.stringify({ error: "timed out", ...out }));
  process.exit(2);
}, 20_000);

subscribe(url, {
  onGreeting: (_greeting, kinds) => {
    out.kinds = kinds;
    done();
  },
  onRow: ([offset]) => {
    out.order.push(offset);
    done();
  },
  onControl: (frame) => {
    out.order.push(frame);
    done();
  },
});
