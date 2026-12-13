import { createServer } from 'node:http';
import { Readable } from 'node:stream';
import worker from '../src/index.mjs';
import { bindings } from '../test/bindings.mjs';

const env = bindings();
const server = createServer(async (req, res) => {
  try {
    const method = req.method;
    const init = {method, headers: req.headers};
    if (method !== 'GET' && method !== 'HEAD') {
      init.body = Readable.toWeb(req);
      init.duplex = 'half';
    }
    const answer = await worker.fetch(new Request('http://localhost' + req.url, init), env);
    res.writeHead(answer.status, Object.fromEntries(answer.headers));
    res.end(Buffer.from(await answer.arrayBuffer()));
  } catch (error) {
    console.error(error);
    res.writeHead(500);
    res.end();
  }
});
server.listen(0, '127.0.0.1', () => console.log(server.address().port));
