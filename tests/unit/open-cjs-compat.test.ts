import { execFileSync } from 'child_process';
import fs from 'fs';
import path from 'path';
import { expect } from 'chai';

// open 7.2.0 through 10.x passes URLs to PowerShell unescaped on Windows and WSL (CVE-2026-119025).
const FIRST_PATCHED_OPEN_MAJOR = 11;

function readPackageJson(file: string) {
  return JSON.parse(fs.readFileSync(path.resolve(file), 'utf8'));
}

describe('open dependency', () => {
  it('declares and installs a patched open release', () => {
    const declared: string | undefined = readPackageJson('package.json').dependencies?.open;
    const match = /^[\^~]?(\d+)\.\d+\.\d+$/.exec(declared ?? '');
    expect(match, `unrecognized open range "${declared}"`).to.not.be.null;
    expect(Number(match?.[1])).to.be.at.least(FIRST_PATCHED_OPEN_MAJOR);

    const installed: string = readPackageJson('node_modules/open/package.json').version;
    expect(Number(installed.split('.')[0])).to.be.at.least(FIRST_PATCHED_OPEN_MAJOR);
  });

  // open 11 is ESM-only; requiring the driver must not load it, so CommonJS consumers without require(esm), such as Jest, keep working.
  it('loads the driver without require(esm)', function () {
    if (!process.allowedNodeEnvironmentFlags.has('--no-experimental-require-module')) {
      this.skip();
    }
    this.timeout(60000);
    execFileSync(
      process.execPath,
      ['--no-experimental-require-module', '-r', 'ts-node/register', '-e', "require('./lib');"],
      {
        cwd: process.cwd(),
        stdio: 'pipe',
        env: { ...process.env, TS_NODE_TRANSPILE_ONLY: 'true' },
      },
    );
  });

  it('exposes open as a callable default export when imported from CommonJS', async () => {
    const { default: open } = await import('open');
    expect(open).to.be.a('function');
  });
});
