const http = require('http');
const { setTimeout: sleep } = require('timers/promises');

// Equivalent to Go's time.Duration constants
const SHUTDOWN_PERIOD = 22000;       // 22 seconds
const SHUTDOWN_HARD_PERIOD = 3000;   // 3 seconds
const READINESS_DRAIN_DELAY = 5000;  // 5 seconds

// Equivalent to atomic.Bool in Go
let isShuttingDown = false;
let shutdownInProgress = false;
let inflight = 0;
const sockets = new Set();

// Equivalent to ongoingCtx in Go (used to signal in-flight operations to abort)
const ongoingCtx = new AbortController();

const server = http.createServer((req, res) => {
  inflight++;
  res.on('finish', () => inflight--);

  // Tell clients not to reuse the connection if we are shutting down
  if (isShuttingDown) {
    res.setHeader('Connection', 'close');
  }

  // Readiness endpoint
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
    // We use timers/promises sleep which takes an AbortSignal.
    // This replicates Go's `select { case <-time.After(): ... case <-r.Context().Done(): ... }`
    sleep(25000, 'Hello, world! 5 seconds', { signal: ongoingCtx.signal })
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

// Track active raw sockets (fallback for Node < 18 or explicitly forcing close)
server.on('connection', (socket) => { // registers incoming requests and removes closed ones
  sockets.add(socket);
  socket.on('close', () => sockets.delete(socket));
});

// Start the server
const PORT = process.env.PORT || 8080;
server.listen(PORT, () => {
  console.log(`Server starting on :${PORT}.`);
});

/**
 * Simulate cleaning up external resources (DBs, caches, message queues)
 */
async function cleanupResources() {
  console.log('Cleaning up resources (closing DB connections, flushing queues)...');
  await sleep(1000); // Simulate async cleanup
}

/**
 * Handles graceful shutdown logic
 */
async function shutdown(signalName) {
  // 1. Catching the Signal: If already shutting down, a second signal forces immediate exit (equivalent to signal.Stop in Go)
  if (shutdownInProgress) {
    console.log(`Received ${signalName} again, forcing immediate shutdown.`);
    process.exit(1);
  }
  shutdownInProgress = true;
  console.log(`Received ${signalName} signal, shutting down.`);

  // 2. Delay shutdown by failing readiness first
  isShuttingDown = true;

  // 3. Give time for readiness check to propagate (external load balancers)
  await sleep(READINESS_DRAIN_DELAY);
  console.log('Readiness check propagated, now waiting for ongoing requests to finish.');

  // (Optional but recommended in Node.js >= 18.2.0) drop completely idle connections
  if (server.closeIdleConnections) {
    server.closeIdleConnections();
  }

  let isClosed = false;

  // 4. Timeout Awareness: Set a maximum bound for graceful shutdown
  const shutdownTimer = setTimeout(() => {
    if (!isClosed) {
      console.log('Failed to wait for ongoing requests to finish, waiting for forced cancellation.');

      // Signal ongoing operations to cancel themselves
      ongoingCtx.abort();

      // Give them a short hard period to finish cleanup
      setTimeout(() => {
        console.warn(`Hard timeout reached. inflight=${inflight}. Destroying ${sockets.size} remaining sockets and exiting.`);
        for (const s of sockets) s.destroy();
        process.exit(1); // Force exit
      }, SHUTDOWN_HARD_PERIOD).unref();

      // Attempt to abruptly close all remaining active HTTP connections (Node >= 18.2.0)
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

// Listen for termination signals from the OS or orchestrator (like Kubernetes)
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
