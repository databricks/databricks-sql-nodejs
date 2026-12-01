import { expect } from 'chai';
import {
  TColumnDesc,
  TGetResultSetMetadataResp,
  TSparkRowSetType,
  TStatusCode,
  TTableSchema,
  TTypeDesc,
  TTypeId,
} from '../../../thrift/TCLIService_types';
import getResultSchema from '../../../lib/thrift-backend/resultSchema';
import { hiveSchemaToArrowSchema } from '../../../lib/result/utils';

function stringColumn(columnName: string, position: number) {
  return { columnName, position, typeDesc: { types: [{ primitiveEntry: { type: TTypeId.STRING_TYPE } }] } };
}

// What the server sends for DDL: a placeholder column alongside an Arrow schema with no fields.
const placeholder: TTableSchema = { columns: [stringColumn('Result', 1)] };

function metadata(schema: TTableSchema, arrowSchema?: Buffer): TGetResultSetMetadataResp {
  return {
    status: { statusCode: TStatusCode.SUCCESS_STATUS },
    resultFormat: TSparkRowSetType.ARROW_BASED_SET,
    schema,
    arrowSchema,
  };
}

describe('getResultSchema', () => {
  for (const resultFormat of [TSparkRowSetType.ARROW_BASED_SET, TSparkRowSetType.URL_BASED_SET]) {
    it(`reports no columns for ${TSparkRowSetType[resultFormat]} when the Arrow schema has no fields`, () => {
      const md = metadata(placeholder, hiveSchemaToArrowSchema({ columns: [] }));
      md.resultFormat = resultFormat;
      expect(getResultSchema(md)).to.deep.equal({ columns: [] });
    });
  }

  for (const resultFormat of [TSparkRowSetType.COLUMN_BASED_SET, undefined]) {
    it(`keeps the placeholder with result format ${resultFormat} despite an empty Arrow schema`, () => {
      const md = metadata(placeholder, hiveSchemaToArrowSchema({ columns: [] }));
      md.resultFormat = resultFormat;
      expect(getResultSchema(md)).to.equal(placeholder);
    });
  }

  it('keeps a real `Result` column', () => {
    const md = metadata(placeholder, hiveSchemaToArrowSchema(placeholder));
    expect(getResultSchema(md)).to.equal(placeholder);
  });

  it('keeps the placeholder without an Arrow schema', () => {
    expect(getResultSchema(metadata(placeholder))).to.equal(placeholder);
  });

  it('keeps the placeholder when the Arrow schema cannot be decoded', () => {
    expect(getResultSchema(metadata(placeholder, Buffer.from('not arrow')))).to.equal(placeholder);
  });

  it('returns other schemas unchanged', () => {
    const schema: TTableSchema = { columns: [stringColumn('Result', 1), stringColumn('other', 2)] };
    expect(getResultSchema(metadata(schema, hiveSchemaToArrowSchema({ columns: [] })))).to.equal(schema);
  });

  it('preserves schemas with missing required Thrift fields', () => {
    const columnWithoutType = new TColumnDesc();
    columnWithoutType.columnName = 'Result';
    const schemas: TTableSchema[] = [
      new TTableSchema(),
      { columns: [columnWithoutType] },
      { columns: [{ ...stringColumn('Result', 1), typeDesc: new TTypeDesc() }] },
    ];
    const arrowSchema = hiveSchemaToArrowSchema({ columns: [] });

    for (const schema of schemas) {
      expect(getResultSchema(metadata(schema, arrowSchema))).to.equal(schema);
    }
  });
});
