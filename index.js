const http = require('http');
const { setTimeout: sleep } = require('timers/promises');

const SHUTDOWN_PERIOD = 22000;       // 22 seconds
const SHUTDOWN_HARD_PERIOD = 3000;   // 3 seconds
const READINESS_DRAIN_DELAY = 5000;  // 5 seconds

let isShuttingDown = false; // tells Lb & users that the server is shutting down
let shutdownInProgress = false; // tells the server that the shutdown has started
let inflight = 0;
const sockets = new Set(); // to keep track of open sockets

const ongoingCtx = new AbortController(); // to abort ongoing operations

const server = http.createServer((req, res) => {
  inflight++;
  res.on('finish', () => inflight--);

  if (isShuttingDown) {
    res.setHeader('Connection', 'close');
  }

  if (req.url === '/healthz') {
    if (isShuttingDown) {
      res.writeHead(503);
      res.end('Shutting down');
      return;
    }
    res.writeHead(200);
    res.end('OK\n');
    return;
  }

  // Sample business logic
  if (req.url === '/') {
    sleep(30000, 'Hello, world!', { signal: ongoingCtx.signal })
      .then((msg) => {
        if (!res.headersSent) {
          res.writeHead(200);
          res.end(`${msg}\n`);
        }
      })
      .catch((err) => {
        if (err.name === 'AbortError') {
          if (!res.headersSent) {
            res.writeHead(408); // 408 Request Timeout
            res.end('Request cancelled.\n');
          }
        } else {
          if (!res.headersSent) {
            res.writeHead(500);
            res.end('Internal Server Error\n');
          }
        }
      });
    return;
  }

  res.writeHead(404);
  res.end('Not found\n');
});

server.on('connection', (socket) => { // registers incoming requests and removes closed ones
  sockets.add(socket);
  socket.on('close', () => sockets.delete(socket));
});

// Start the server
const PORT = process.env.PORT || 8080;
server.listen(PORT, () => {
  console.log(`Server starting on :${PORT}.`);
});


async function cleanupResources() { // cleaning up external resources like DB connections, queues, etc
  console.log('Cleaning up resources (closing DB connections, flushing queues)...');
  await sleep(1000);
}


async function shutdown(signalName) { // catching the signals
  if (shutdownInProgress) {
    console.log(`Received ${signalName} again, forcing immediate shutdown.`);
    process.exit(1);
  }
  shutdownInProgress = true;
  console.log(`Received ${signalName} signal, shutting down.`);

  isShuttingDown = true;

  await sleep(READINESS_DRAIN_DELAY);
  console.log('Readiness check propagated, now waiting for ongoing requests to finish.');

  if (server.closeIdleConnections) {
    server.closeIdleConnections();
  }

  let isClosed = false;

  const shutdownTimer = setTimeout(() => {
    if (!isClosed) {
      console.log('Failed to wait for ongoing requests to finish, waiting for forced cancellation.');
      // Signal ongoing operations to cancel themselves
      ongoingCtx.abort();

      setTimeout(() => {
        console.warn(`Hard timeout reached. inflight=${inflight}. Destroying ${sockets.size} remaining sockets and exiting.`);
        for (const s of sockets) s.destroy();
        process.exit(1); // Force exit
      }, SHUTDOWN_HARD_PERIOD).unref();

      // Attempt to abruptly close all remaining active HTTP connections
      if (server.closeAllConnections) {
        server.closeAllConnections();
      }
    }
  }, SHUTDOWN_PERIOD);

  // 5. Stop Accepting New Requests & wait for active ones to finish
  server.close(async (err) => {
    isClosed = true;
    clearTimeout(shutdownTimer);
    if (err) {
      console.error('Error closing server:', err);
      process.exit(1);
    }

    try {
      await cleanupResources();
      console.log('Server shut down gracefully.');
      process.exit(0); // Clean exit (for closing any third party libraries/ clients)
    } catch (cleanupErr) {
      console.error('Cleanup failed:', cleanupErr);
      process.exit(1);
    }
  });
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
