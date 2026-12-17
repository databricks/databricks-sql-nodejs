import { execFileSync } from 'child_process';
import fs from 'fs';
import path from 'path';
import { expect } from 'chai';

// Require open 11.0.4: earlier 11.x releases lack the complete PowerShell quote escaping.
const MINIMUM_OPEN_VERSION = [11, 0, 4];

function readPackageJson(file: string) {
  return JSON.parse(fs.readFileSync(path.resolve(file), 'utf8'));
}

describe('open dependency', () => {
  it('declares and installs a patched open release', () => {
    const versions: Record<string, string | undefined> = {
      declared: readPackageJson('package.json').dependencies?.open,
      installed: readPackageJson('node_modules/open/package.json').version,
    };
    for (const [source, version] of Object.entries(versions)) {
      const match = /^[\^~]?(\d+)\.(\d+)\.(\d+)$/.exec(version ?? '');
      expect(match, `unrecognized ${source} open version "${version}"`).to.not.be.null;
      const parts = match!.slice(1).map(Number);
      const difference = parts.findIndex((part, index) => part !== MINIMUM_OPEN_VERSION[index]);
      expect(
        difference === -1 || parts[difference] > MINIMUM_OPEN_VERSION[difference],
        `${source} open version "${version}" must be >= ${MINIMUM_OPEN_VERSION.join('.')}`,
      ).to.be.true;
    }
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
