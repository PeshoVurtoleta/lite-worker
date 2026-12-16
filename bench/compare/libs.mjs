// The three packages this harness compares with. They are not dependencies and not in this repository: you fetch them by
// hand into one folder (fetchText says how) and give it as --libs. A file is loaded only if its sha256 is the one below.
//
//   checkLibs(dir, names?)     -> the list of problems, [] when every file is there and unchanged
//   loadLib(dir, name, file?)  -> the module's namespace; throws when a file of that package is missing or changed
//
// dir: an absolute folder in Node, or an http(s) address that serves the same tree: a page has only the second. Nothing
// from node: is imported before a folder is read, so a page and its worker load this file as it is.
// version, tarball and sha512: the npm registry, read 2026-12-16; sha256: the files unpacked from that tarball.
export const LIBS = {
  comlink: {
    npm: "comlink", version: "4.4.2", licence: "Apache-2.0",
    tarball: "https://registry.npmjs.org/comlink/-/comlink-4.4.2.tgz",
    sha512: "OxGdvBmJuNKSCMO4NTl1L47VRp6xn2wG4F/2hYzB6tiCb709otOxtEYCSvK80PtjODfXXZu8ds+Nw5kVCjqd2g==",
    entry: "dist/esm/comlink.mjs",
    files: {
      "package.json": "94b1cc6b07dc642879c3690d9a4a77a27456b1c52aa49b36b8a23738fbed75f8",
      "dist/esm/comlink.mjs": "ba9d0de49a44aa9f42c70d6e98e2f00ef3836ca11b785dccd707917d6a4c719b",
      "dist/esm/node-adapter.mjs": "a3ff58eae4b1e1d26277b78ccf8063ea97e1e201129409822d9c3cc3a280a5f4"
    }
  },
  ringbuf: {
    npm: "ringbuf.js", version: "0.4.0", licence: "MPL-2.0",
    tarball: "https://registry.npmjs.org/ringbuf.js/-/ringbuf.js-0.4.0.tgz",
    sha512: "Y3BCsmTw/Ns70UAz2oVyMlaga+Sxac+fW8sXgdyiW75+ZtG4xh3cCSfBArzDK/s2FFZ67KzjFOu5ggKqqLaKmg==",
    entry: "dist/index.mjs",
    files: {
      "package.json": "6328236474b5aae754ff30c97f77ead74f1e289217fd3a38aff35bf725c86e2c",
      "dist/index.mjs": "7e7d18cf45872b3c45bbd600b721daeeae0c80dab1b1a5b95b7a9d52c5716beb"
    }
  },
  sabcom: {
    npm: "sabcom", version: "0.1.232", licence: "Apache-2.0",
    tarball: "https://registry.npmjs.org/sabcom/-/sabcom-0.1.232.tgz",
    sha512: "dyIPy+wQyjNZlbjtyMxIVka+J2FhNMtAj4T8Tp1hTNwZCZF4ec9QFC3K2mRkHB7W8rOS2OONjInV5URiCtZKNA==",
    entry: "build/index.js",
    files: {
      "package.json": "6442938f9176a50d00ab12d4ca218dcbd4ac0ad5e39a2d36e94e670e800a1f50",
      "build/index.js": "c6689a59d43dd3109ea13f5253ad867032393ceb1b3185c689abba4aee3fdfc6"
    }
  }
};

function libOf(name) {
  if (!Object.prototype.hasOwnProperty.call(LIBS, name)) throw new Error("unknown library '" + name + "'");
  return LIBS[name];
}

export function fetchText(name) {
  const lib = libOf(name), tgz = lib.npm + "-" + lib.version + ".tgz";
  return "To fetch it, in a new empty folder:  npm pack " + lib.npm + "@" + lib.version + "  (that is " + lib.tarball + ")\n" +
    "  openssl dgst -sha512 -binary " + tgz + " | openssl base64 -A   must print " + lib.sha512 + "\n" +
    "  tar -xzf " + tgz + "   makes the folder package/ ; rename it to <libs>/" + name + " and give <libs> as --libs";
}

// Where a file of a package is, as an address that import() takes.
export async function libUrl(dir, name, file) {
  const lib = libOf(name);
  if (file === undefined) file = lib.entry;
  if (!Object.prototype.hasOwnProperty.call(lib.files, file)) throw new Error("'" + file + "' of " + name + " is not in the table of libs.mjs");
  if (typeof dir !== "string" || dir === "") throw new Error("no folder with the libraries was given (--libs)\n" + fetchText(name));
  if (/^https?:\/\//.test(dir)) return new URL(name + "/" + file, dir.endsWith("/") ? dir : dir + "/").href;
  const { isAbsolute, join } = await import("node:path");
  if (!isAbsolute(dir)) throw new Error("the folder with the libraries must be an absolute path: " + dir);
  return (await import("node:url")).pathToFileURL(join(dir, name, file)).href;
}

async function bytesOf(url) {
  if (!url.startsWith("file:")) {
    const res = await fetch(url, { cache: "no-store" });
    if (!res.ok) throw new Error("HTTP " + res.status);
    return res.arrayBuffer();
  }
  return (await import("node:fs/promises")).readFile(new URL(url));
}
async function sha256(bytes) {
  let hex = "";
  for (const b of new Uint8Array(await crypto.subtle.digest("SHA-256", bytes))) hex += (b < 16 ? "0" : "") + b.toString(16);
  return hex;
}

export async function checkLibs(dir, names = Object.keys(LIBS)) {
  const problems = [];
  for (const name of names) {
    for (const [file, want] of Object.entries(libOf(name).files)) {
      const url = await libUrl(dir, name, file);
      let got;
      try { got = await sha256(await bytesOf(url)); } catch (e) { problems.push(name + "/" + file + " cannot be read: " + (e.code || e.message)); continue; }
      if (got !== want) problems.push(name + "/" + file + " is not the file of " + LIBS[name].npm + " " + LIBS[name].version + ": sha256 " + got + ", expected " + want);
    }
  }
  return problems;
}

// Every file of the package is checked, not only the one asked for: package.json decides how Node reads the others.
export async function loadLib(dir, name, file) {
  const url = await libUrl(dir, name, file), problems = await checkLibs(dir, [name]);
  if (problems.length !== 0) throw new Error("refused: " + problems.join("; ") + "\n" + fetchText(name));
  return import(url);
}
