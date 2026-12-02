#!/usr/bin/env node
import { fileURLToPath } from 'node:url';
import { dirname, resolve } from 'node:path';
import { parseServiceArgs, serviceManager } from '../src/service-manager.mjs';

const cli = resolve(dirname(fileURLToPath(import.meta.url)), 'subscription.mjs');
const usage = 'Usage: agent-subscription-service install [--name NAME] [--state ABS] | start|stop|restart|status|mcp-config|uninstall [--name NAME]\n';

try {
  const options = parseServiceArgs(process.argv.slice(2));
  const result = await serviceManager(options.command, {...options, cli});
  if (options.command === 'mcp-config') process.stdout.write(JSON.stringify(result, null, 2) + '\n');
  else process.stdout.write(JSON.stringify(result) + '\n');
  if (options.command === 'status' && !result.ok) process.exitCode = 1;
  else if (options.command !== 'status' && result.ok === false) process.exitCode = 1;
} catch (error) {
  if (error.message === 'usage') process.stderr.write(usage);
  else process.stderr.write((error.message || 'service_failed') + '\n');
  process.exitCode = 1;
}
