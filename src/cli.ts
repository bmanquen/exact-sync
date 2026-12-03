#!/usr/bin/env node
// `npx exact-sync migrations` prints the SQL for the library's server tables (PRD D15).
import { migrations } from './server/sqlite.ts';

// `npx exact-sync migrations | head` closes the pipe early; that's not an error.
process.stdout.on('error', (e) => process.exit((e as NodeJS.ErrnoException).code === 'EPIPE' ? 0 : 1));
if (process.argv[2] === 'migrations') {
  process.stdout.write(migrations);
} else {
  process.stderr.write('Usage: npx exact-sync migrations\n');
  process.exitCode = 1;
}
