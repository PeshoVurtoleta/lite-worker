// README of Comlink, the same example, worker.js: "const obj = { ... }", "Comlink.expose(obj)". Its importScripts() of the UMD build is an import of the ESM one here.
import * as Comlink from "/libs/comlink/dist/esm/comlink.mjs";

const obj = { sum: (a, b, c, d) => a + b + c + d };

Comlink.expose(obj);
