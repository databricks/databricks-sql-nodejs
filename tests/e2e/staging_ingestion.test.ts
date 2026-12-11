import config from './utils/config';
import stagingTests from './utils/stagingTests';

describe('Staging Test', () => {
  stagingTests({ host: config.host, path: config.path, token: config.token });
});
