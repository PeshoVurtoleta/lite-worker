// The other half: the answer goes back under the id it came with.
self.onmessage = (event) => {
  const { id, numbers: [a, b, c, d] } = event.data;
  self.postMessage({ id, result: a + b + c + d });
};
