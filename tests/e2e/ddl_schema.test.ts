import { expect } from 'chai';
import { DBSQLClient } from '../../lib';
import DBSQLOperation from '../../lib/DBSQLOperation';
import { ConnectionOptions } from '../../lib/contracts/IDBSQLClient';
import { InternalConnectionOptions } from '../../lib/contracts/InternalConnectionOptions';
import { TTypeId } from '../../thrift/TCLIService_types';

import config from './utils/config';

// From #309: DDL and an empty SELECT both return no rows; only the schema tells them apart.
describe('schema of statements without output', () => {
  for (const { name, useKernel, arrowEnabled, maxRows } of [
    { name: 'Thrift with direct results', useKernel: false, arrowEnabled: true, maxRows: undefined },
    { name: 'Thrift without direct results', useKernel: false, arrowEnabled: true, maxRows: null },
    { name: 'Thrift without Arrow', useKernel: false, arrowEnabled: false, maxRows: undefined },
    { name: 'kernel', useKernel: true, arrowEnabled: true, maxRows: undefined },
  ] as const) {
    it(`reports the expected schema with ${name}`, async () => {
      const client = new DBSQLClient();
      client.getConfig().arrowEnabled = arrowEnabled;
      await client.connect({
        host: config.host,
        path: config.path,
        token: config.token,
        useKernel,
      } as ConnectionOptions & InternalConnectionOptions);
      const session = await client.openSession({ initialCatalog: config.catalog, initialSchema: config.schema });
      const table = `dbsql_nodejs_sdk_e2e_ddl_schema_${name.toLowerCase().replace(/ /g, '_')}_${config.tableSuffix}`;
      const ddlColumns = arrowEnabled ? [] : ['Result'];

      const columnsOf = async (statement: string) => {
        const operation = await session.executeStatement(statement, { maxRows });
        try {
          const checkMetadata = async () => {
            const schema = await operation.getSchema();
            expect((await operation.getResultMetadata()).schema).to.deep.equal(schema);
            if (!useKernel) {
              const wireSchema = (await (operation as DBSQLOperation).getMetadata()).schema;
              expect(
                wireSchema?.columns.map((column) => ({
                  name: column.columnName,
                  type: column.typeDesc.types[0]?.primitiveEntry?.type,
                })),
              ).to.deep.equal([{ name: 'Result', type: TTypeId.STRING_TYPE }]);
            }
            return schema;
          };

          const schema = await checkMetadata();
          expect(await operation.fetchAll()).to.deep.equal([]);
          expect(await checkMetadata()).to.deep.equal(schema);
          return schema?.columns.map((column) => column.columnName);
        } finally {
          await operation.close();
        }
      };

      let cleanupError: unknown;
      try {
        await columnsOf(`DROP TABLE IF EXISTS ${table}`);
        expect(await columnsOf(`SELECT 'sample' AS Result WHERE 1 = 0`)).to.deep.equal(['Result']);
        expect(await columnsOf(`CREATE TABLE ${table} (col1 INT)`)).to.deep.equal(ddlColumns);
        expect(await columnsOf(`DROP TABLE ${table}`)).to.deep.equal(ddlColumns);
      } finally {
        try {
          try {
            const cleanup = await session.executeStatement(`DROP TABLE IF EXISTS ${table}`);
            try {
              await cleanup.finished();
            } finally {
              await cleanup.close();
            }
          } finally {
            try {
              await session.close();
            } finally {
              await client.close();
            }
          }
        } catch (error) {
          cleanupError = error;
        }
      }
      if (cleanupError !== undefined) {
        throw cleanupError;
      }
    });
  }
});
