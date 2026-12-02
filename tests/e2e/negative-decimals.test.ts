import { expect } from 'chai';
import { DBSQLClient } from '../../lib';
import { ConnectionOptions } from '../../lib/contracts/IDBSQLClient';
import { InternalConnectionOptions } from '../../lib/contracts/InternalConnectionOptions';
import config from './utils/config';

describe('Wide negative DECIMAL values', () => {
  for (const useKernel of [false, true]) {
    it(`preserves exact values without changing number mode (${useKernel ? 'kernel' : 'Thrift'})`, async () => {
      const check = async (preserveBigNumericPrecision: boolean) => {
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
            const operation = await session.executeStatement(`SELECT
              CAST('-123456789012345678.91' AS DECIMAL(38,2)) AS v,
              array(CAST('-123456789012345678.91' AS DECIMAL(38,2))) AS a,
              CAST('-99999999999999999999999999999999999999' AS DECIMAL(38,0)) AS w,
              named_struct('amount', CAST('-123456789012345678.91' AS NUMERIC(38,2))) AS s,
              CAST('-123456789012345678.92' AS DEC(38,2)) AS neighbor,
              CAST(NULL AS DECIMAL(38,2)) AS n`);
            try {
              const value = preserveBigNumericPrecision
                ? '-123456789012345678.91'
                : Number('-12345678901234567891') / 100;
              expect(await operation.fetchAll()).to.deep.equal([
                {
                  v: value,
                  a: [value],
                  w: preserveBigNumericPrecision
                    ? '-99999999999999999999999999999999999999'
                    : Number('-99999999999999999999999999999999999999'),
                  s: { amount: value },
                  neighbor: preserveBigNumericPrecision
                    ? '-123456789012345678.92'
                    : Number('-12345678901234567892') / 100,
                  n: null,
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
      };
      await check(false);
      await check(true);
    });
  }
});
