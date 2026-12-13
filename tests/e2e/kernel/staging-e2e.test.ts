import { ConnectionOptions } from '../../../lib/contracts/IDBSQLClient';
import { InternalConnectionOptions } from '../../../lib/contracts/InternalConnectionOptions';
import { tryGetKernelNative } from '../../../lib/kernel/KernelNativeLoader';
import config from '../utils/config';
import stagingTests from '../utils/stagingTests';

describe('Kernel Staging Test', function suite() {
  this.timeout(120_000);

  if (tryGetKernelNative() === undefined) {
    it.skip('kernel native binding not available on this platform');
    return;
  }

  stagingTests({
    host: config.host,
    path: config.path,
    token: config.token,
    useKernel: true,
  } as ConnectionOptions & InternalConnectionOptions);
});
