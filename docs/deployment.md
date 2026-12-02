# Deploy the subscription runtime

Use a supported Node binary (22.13+ in the 22.x line, 24.x or 26.x), Git and a local filesystem for SQLite. On macOS sign in to a graphical user session. On Linux sign in as a user with a running systemd user manager. The worker and loopback receiver run as that user. An MCP host starts the stdio control process whenever it connects.

## Install and connect

Keep the checkout in a persistent directory that the service account can read. The installer records absolute paths to Node and the CLI, so a service can start with an empty shell environment.

```sh
git clone https://github.com/wxyz-claw/agent-event-runtime.git
cd agent-event-runtime
node bin/subscription-service.mjs install
node bin/subscription-service.mjs status
node bin/subscription-service.mjs mcp-config
```

Install creates fresh state on first use, registers the two jobs for login, starts them and waits for health. Check that `status` reports `"ok":true`. Copy the entry printed by `mcp-config` into your client's stdio server configuration and reconnect. The same commands are available as `agent-subscription-service` in a [local package installation](setup.md#install-a-pinned-public-checkout).

To run a second instance, select a name and a new absolute state directory. Use the same name with every service command. To install an adapter before collecting, initialize the state with `node bin/subscription.mjs init /absolute/path/to/state`, configure the operator module there, then install the named service against that state. [Adapter interface](adapters.md)

```sh
node bin/subscription-service.mjs install --name example --state "/absolute/path/to/state"
node bin/subscription-service.mjs status --name example
node bin/subscription-service.mjs mcp-config --name example
```

The built-in sources include a local JSON fixture. The default receiver verifies the signed webhook and records the job as `done` using a no-op handler. Provide an inbox handler for your own agent wake-up. Signing keys, application databases, pending work and receiver registration live in the state directory. Keep this directory private to the service account.

## Operate and recover

| Command | When to use it |
| --- | --- |
| `status` | Checks both jobs and current worker and receiver liveness. An unhealthy deployment returns exit code 1. |
| `restart` | Restarts the processes after editing an adapter or its operator configuration. Reconnect existing MCP clients so they reload it too. |
| `stop` / `start` | Stop or start the jobs for the current session. |
| `uninstall` | Unload the jobs and remove their login definitions. The state directory and its signing key stay on disk for recovery. |
| `install` | Install again after moving the checkout or updating Node. Use the original name and state directory. |

For an upgrade, select the new checkout and run `node bin/subscription-service.mjs install` with the existing service name and state. The installer updates the existing service definitions in place, retaining their prior identifiers and state location; keep the prior checkout for recovery. Existing development state is recognized in place, including its namespace and signing key. Keep that directory and its single matching marker; do not initialize a second state format beside it. If both old and new service layouts exist, resolve that conflict before installing the new service. For an independently managed webhook receiver, upgrade it first so it accepts both signed v1 event bodies and new v2 subscription events, then upgrade the sender and reconnect MCP clients. For the paired local worker and receiver, stop both with the old service manager, install the new checkout with the same name and state, then reconnect MCP clients. Before upgrading a store format, stop both jobs and disconnect all MCP clients, then back up the entire state directory together with any adapter-owned state. Restore a compatible backup before running a version that predates a schema change.

For a new installation, inspect the worker with `launchctl print gui/$(id -u)/com.agent-event-runtime.default.worker` on macOS, or `systemctl --user status agent-event-runtime-default-worker.service` and `journalctl --user -u agent-event-runtime-default-worker.service` on Linux. An upgraded existing service keeps its prior service identifier. For the inbox, substitute `receiver` for `worker` in the job name. A logged-out macOS user agent resumes on the next graphical login. For a Linux service that must also run before login or after logout, arrange user lingering with the system administrator. An offline or sleeping machine resumes collection when it runs again. Source retention determines which intervening events can be recovered.

For an individual subscription, inspect `get_subscription` for collection status, pending deliveries and dead letters. Inspect inbox processing separately when a handler fails. A healthy process can still be waiting on an upstream source or handling a failed delivery. [Delivery and redrive](contract.md#dead-letters-and-retention)

## Exercise recovery on your host

Run `npm run check:service` in a user session with the service manager available. It installs a uniquely named test instance, creates a subscription over MCP and disconnects the client. It kills the test worker, updates the fixture, waits for supervisor recovery and checks signed acceptance and inbox completion. It reinstalls against the same state and verifies the receipt count before removing its test installation.
