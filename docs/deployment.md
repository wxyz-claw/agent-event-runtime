# Deploy the watch runtime

Use a supported Node binary (22.13+ in the 22.x line, 24.x or 26.x), Git and a local filesystem for SQLite. On macOS sign in to a graphical user session. On Linux sign in as a user with a running systemd user manager. The worker and loopback receiver run as that user. An MCP host starts the stdio control process whenever it connects.

## Install and connect

Keep the checkout in a persistent directory that the service account can read. The installer records absolute paths to Node and the CLI, so a service can start with an empty shell environment.

```sh
git clone https://github.com/wxyz-claw/agent-watch-runtime.git
cd agent-watch-runtime
node bin/service.mjs install
node bin/service.mjs status
node bin/service.mjs mcp-config
```

Install creates fresh state on first use, registers the two jobs for login, starts them and waits for health. Check that `status` reports `"ok":true`. Copy the entry printed by `mcp-config` into your client's stdio server configuration and reconnect. The same commands are available as `agent-watch-service` in a [local package installation](setup.md#install-a-pinned-public-checkout).

To run a second instance, select a name and a new absolute state directory. Use the same name with every service command. To install an adapter before collecting, initialize the state with `node bin/watch.mjs init /absolute/path/to/state`, configure the operator module there, then install the named service against that state. [Adapter interface](adapters.md)

```sh
node bin/service.mjs install --name example --state "/absolute/path/to/state"
node bin/service.mjs status --name example
node bin/service.mjs mcp-config --name example
```

The built-in sources include a local JSON fixture. The default receiver verifies the signed webhook and records a completed job using a no-op handler. Provide an inbox handler for your own agent wake-up. Signing keys, application databases, pending work and receiver registration live in the state directory. Keep this directory private to the service account.

## Operate and recover

| Command | When to use it |
| --- | --- |
| `status` | Checks both jobs and current worker and receiver liveness. An unhealthy deployment returns exit code 1. |
| `restart` | Restarts the processes after editing an adapter or its operator configuration. Reconnect existing MCP clients so they reload it too. |
| `stop` / `start` | Stop or start the jobs for the current session. |
| `uninstall` | Unload the jobs and remove their login definitions. The state directory and its signing key stay on disk for recovery. |
| `install` | Install again after moving the checkout or updating Node. Use the original name and state directory. |

For a version change, select a reviewed Git revision in a persistent checkout and run its installer again with the existing name and state. Keep the prior checkout for recovery. Before upgrading a store format, stop both jobs and disconnect all MCP clients, then back up the entire state directory together with any adapter-owned state. Restore a compatible backup before running a version that predates a schema change.

On macOS inspect a job with `launchctl print gui/$(id -u)/com.agent-watch.default.worker`. On Linux use `systemctl --user status agent-watch-default-worker.service` and `journalctl --user -u agent-watch-default-worker.service`. For the inbox, substitute `receiver` for `worker` in the job name. A logged-out macOS user agent resumes on the next graphical login. For a Linux service that must also run before login or after logout, arrange user lingering with the system administrator. An offline or sleeping machine resumes collection when it runs again. Source retention determines which intervening events can be recovered.

For individual watches, inspect `get_watch` for collection status, pending deliveries and dead letters. Inspect inbox processing separately when a handler fails. A healthy process can still be waiting on an upstream source or handling a failed delivery. [Delivery and redrive](contract.md#dead-letters-and-retention)

## Exercise recovery on your host

Run `npm run check:service` in a user session with the service manager available. It installs a uniquely named test instance, creates a watch over MCP and disconnects the client. It kills the test worker, updates the fixture, waits for supervisor recovery and checks signed acceptance and inbox completion. It reinstalls against the same state and verifies the receipt count before removing its test installation.
