import { expect } from 'chai';
import { DBSQLClient } from '../../lib';
import { ConnectionOptions } from '../../lib/contracts/IDBSQLClient';
import { InternalConnectionOptions } from '../../lib/contracts/InternalConnectionOptions';
import config from './utils/config';

function decimalMapKeysTests(useKernel: boolean) {
  describe(`DECIMAL map keys (${useKernel ? 'kernel' : 'Thrift'})`, () => {
    for (const preserveBigNumericPrecision of [false, true]) {
      it(`preserves exact keys (precision=${preserveBigNumericPrecision})`, async () => {
        const client = new DBSQLClient();
        try {
          await client.connect({
            host: config.host,
            path: config.path,
            token: config.token,
            useKernel,
            preserveBigNumericPrecision,
          } as ConnectionOptions & InternalConnectionOptions);
          const session = await client.openSession();
          try {
            const operation = await session.executeStatement(`
              SELECT map(CAST(1.50 AS DECIMAL(10,2)), 'positive', CAST(-0.05 AS DECIMAL(10,2)), NULL) AS amounts,
                array(map(CAST(0.0000001 AS DECIMAL(20,7)), 'tiny')) AS nested,
                map(CAST('999999999999999999999999999999999999.99' AS DECIMAL(38,2)), 'wide',
                  CAST('-999999999999999999999999999999999999.99' AS DECIMAL(38,2)), 'negative') AS wide,
                map(CAST('-90071992547409.93' AS DECIMAL(38,2)), 'unsafe') AS negative_unsafe,
                map(CAST('-123456789012345678.90' AS DECIMAL(38,2)), 'first',
                  CAST('-123456789012345678.91' AS DECIMAL(38,2)), 'second') AS negative_pair
            `);
            try {
              expect(await operation.fetchAll()).to.deep.equal([
                {
                  amounts: { '1.50': 'positive', '-0.05': null },
                  nested: [{ '0.0000001': 'tiny' }],
                  wide: {
                    '999999999999999999999999999999999999.99': 'wide',
                    '-999999999999999999999999999999999999.99': 'negative',
                  },
                  negative_unsafe: { '-90071992547409.93': 'unsafe' },
                  negative_pair: { '-123456789012345678.90': 'first', '-123456789012345678.91': 'second' },
                },
              ]);
            } finally {
              await operation.close();
            }
          } finally {
            await session.close();
          }
        } finally {
          await client.close();
        }
      });
    }
  });
}

decimalMapKeysTests(false);
decimalMapKeysTests(true);
