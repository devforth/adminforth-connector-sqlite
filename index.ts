import betterSqlite3 from 'better-sqlite3';
import { IAdminForthDataSourceConnector, IAdminForthSingleFilter, IAdminForthAndOrFilter, AdminForthResource, AdminForthResourceColumn, AdminForthConfig, IAggregationRule, IGroupByRule, IGroupByDateTrunc, IGroupByField, AdminForthBaseConnector } from 'adminforth';
import { IAdminForthSort } from 'adminforth';
import dayjs from 'dayjs';
import { AdminForthDataTypes,  AdminForthFilterOperators, AdminForthSortDirections } from 'adminforth';
import { dbLogger, afLogger, checkIfFieldIsInsideResourceColumns } from 'adminforth';
import type { SqlDialect } from 'adminforth';

type AnyRow = Record<string, any>;

// SQLite compares a DATE column as text, so one day needs one form. 3/15/2026 is read month first, as JavaScript reads it
function toIsoDay(value: any): any {
  const yearFirst = String(value).replace(/^(0?[1-9]|1[0-2])([-/]\d{1,2})[-/](\d{4}|\d{2})(?!\S)/, (_, month, day, year) =>
    `${year.length === 4 ? '' : +year < 50 ? 20 : 19}${year}-${month}${day}`);
  const [, year, month, day] = /^(\d{4})[-/](\d{1,2})[-/](\d{1,2})(?!\S)/.exec(yearFirst) ?? [];
  return day ? `${year}-${month.padStart(2, '0')}-${day.padStart(2, '0')}` : value;
}

// INTEGER past 2^53 stays the exact string, a JS number would round it
function integerValue(value: bigint): number | string {
  const number = Number(value);
  return Number.isSafeInteger(number) ? number : String(value);
}

const quote = (name: string) => `"${name.replaceAll('"', '""')}"`;
// the config can hold main.table or a name that is quoted already
const quoteTable = (name: string) => /(^|\.)\s*["`[]/.test(name) ? name : name.split('.').map((part) => quote(part.trim())).join('.');
// main stands before the name of a pragma, not of its table: PRAGMA "main".table_xinfo("items")
const tablePragma = (pragma: string, table: string) => quoteTable(table).replace(/^((?:"[^"]*"|`[^`]*`|\[[^\]]*]|\w+)\.)?(.*)$/, `PRAGMA $1${pragma}($2)`);

// SQLite writes a time as text in UTC and without a time zone, JavaScript would read it as local time
// (the form with T comes first: with a space the year 0001 becomes 2001)
const withUtcZone = (value: any) => (/^\d{4}-\d{2}-\d{2} [\d:.]+$/.test(value)
  && [`${value.replace(' ', 'T')}Z`, `${value}Z`].find((text) => !isNaN(Date.parse(text)))) || value;

// TIMESTAMP holds unix seconds if the panel wrote it, and text if the app or DEFAULT CURRENT_TIMESTAMP did
const timestampValue = (value: any) => isNaN(+value) ? withUtcZone(value) : +value * 1000;

const strictDialect: SqlDialect = {
  placeholder: () => '?',
  quoteIdentifier: quote,
  // LIKE of SQLite ignores letter case
  like: (field, _pattern, text) => `instr(${field}, ${text()}) > 0`,
  ilike: (field, pattern) => `(${field} LIKE ${pattern()} ESCAPE '\\' OR (${pattern()} GLOB '*[^ -~]*' AND unicode_upper(${field}) LIKE unicode_upper(${pattern()}) ESCAPE '\\'))`,
  // json_each gives 1 for true
  containsAny: (field, items, _column, bind) => `EXISTS (
    SELECT 1 FROM (SELECT ${field} AS list) AS src, json_each(CASE WHEN json_valid(src.list) THEN src.list END) AS item
    WHERE (item.value, item.type IN ('true', 'false')) IN (SELECT value, type IN ('true', 'false') FROM json_each(${bind(JSON.stringify(items))}))
  )`,
};

class SQLiteConnector extends AdminForthBaseConnector implements IAdminForthDataSourceConnector {
  supportsStrictFilters = true;

  async setupClient(url: string): Promise<void> {
    // better-sqlite3 needs Node-API 10, on an older Node it crashes the process without a message
    if (Number(process.versions.napi) < 10) {
      throw new Error(`SQLite connector does not work on Node.js ${process.versions.node}. Please use Node.js 22.14+, 24, or 26.`);
    }
    this.client = betterSqlite3(url.replace('sqlite://', ''));
    this.client.aggregate('median', {
      start: (): number[] => [],
      step: (acc: number[], val: any) => {
        if (val != null) acc.push(Number(val));
      },
      result: (acc: number[]): number | null => {
        if (acc.length === 0) return null;
        const sorted = acc.slice().sort((a, b) => a - b);
        const mid = Math.floor(sorted.length / 2);
        return sorted.length % 2 === 0
          ? (sorted[mid - 1] + sorted[mid]) / 2
          : sorted[mid];
      },
    });
    this.client.function('unicode_upper', { deterministic: true }, (value: unknown) => value === null ? null : String(value).toUpperCase());
  }
  async getAllTables(): Promise<Array<string>> {
    const stmt = this.client.prepare(
      `SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%';`
    );
    const rows = stmt.all() as AnyRow[];
    return rows.map((row: AnyRow) => row.name);
  }
  async getAllColumnsInTable(tableName: string): Promise<Array<{ name: string; sampleValue?: any }>> {
    // table_info leaves generated columns out, hidden = 1 are internal columns of virtual tables
    const stmt = this.client.prepare(tablePragma('table_xinfo', tableName));
    const columns = (stmt.all() as AnyRow[]).filter((c) => c.hidden !== 1);
  
    const orderByField = columns.find((c: AnyRow) => ['created_at', 'id'].includes(c.name))?.name;
  
    let sampleRow: AnyRow = {};
    if (orderByField) {
      const rowStmt = this.client.prepare(`SELECT * FROM ${quoteTable(tableName)} ORDER BY ${orderByField} DESC LIMIT 1`);
      sampleRow = rowStmt.get() || {};
    } else {
      const rowStmt = this.client.prepare(`SELECT * FROM ${quoteTable(tableName)} LIMIT 1`);
      sampleRow = rowStmt.get() || {};
    }
  
    return columns.map((col: AnyRow) => ({
      name: col.name || '',
      sampleValue: sampleRow[col.name],
    }));
  }

  async isDatabaseEmpty(): Promise<boolean> {
    const stmt = this.client.prepare(`
      SELECT name
      FROM sqlite_schema
      WHERE type = 'table'
        AND name NOT LIKE 'sqlite_%'
      LIMIT 1
    `);
    return !stmt.get();
  }

    async hasSQLiteCascadeFk(resource: AdminForthResource, config: AdminForthConfig): Promise<boolean> {
      const cascadeColumn: any = resource.columns?.find(c => c.foreignResource?.onDelete === 'cascade');
      if (!cascadeColumn) return false;

      const parentResource = config.resources.find(r => r.resourceId === cascadeColumn.foreignResource.resourceId);
      if (!parentResource) return false;

      const fkStmt = this.client.prepare(tablePragma('foreign_key_list', resource.table));
      const fkRows = await fkStmt.all() as AnyRow[];
      const fkMap: { [colName: string]: boolean } = {};
      fkRows.forEach((fk: AnyRow) => { fkMap[fk.from] = fk.on_delete?.toUpperCase() === 'CASCADE'; });

      const hasCascadeOnTable = fkMap[cascadeColumn.name] || false;
      const isUploadPluginInstalled = resource.plugins?.some(p => p.className === "UploadPlugin");

      if (hasCascadeOnTable && isUploadPluginInstalled) {
          afLogger.warn(`Table "${resource.table}" has ON DELETE CASCADE and UploadPlugin installed, which may conflict with adminForth cascade deletion`);
      }

      return hasCascadeOnTable;
    }

    async discoverFields(resource: AdminForthResource, config: AdminForthConfig): Promise<{[key: string]: AdminForthResourceColumn}> {

        const tableName = resource.table;
        const stmt = this.client.prepare(tablePragma('table_xinfo', tableName));
        const rows = await stmt.all() as AnyRow[];       
        await this.hasSQLiteCascadeFk(resource, config);
        const hasTriggers = !!this.client.prepare(`SELECT 1 FROM sqlite_master WHERE type = 'trigger' AND lower(?) IN (lower(tbl_name), 'main.' || lower(tbl_name)) AND sql LIKE '%insert%'`).get(tableName.replace(/["`[\]]/g, ''));
        const fieldTypes: Record<string, any> = {};
        rows.forEach((row: AnyRow) => {
          const field: any = {};
          const baseType = row.type.toLowerCase();
          if (baseType == 'int' || baseType == 'integer') {
            field.type = AdminForthDataTypes.INTEGER;
            field._underlineType = 'int';
          } else if (baseType.includes('varchar(')) {
            field.type = AdminForthDataTypes.STRING;
            field._underlineType = 'varchar';
            const length = baseType.match(/\d+/);
            field.maxLength = length ? parseInt(length[0]) : null;
          } else if (baseType == 'text') {
            field.type = AdminForthDataTypes.TEXT;
            field._underlineType = 'text';
          } else if (baseType.includes('decimal(')) {
            field.type = AdminForthDataTypes.DECIMAL;
            field._underlineType = 'decimal';
            const [precision, scale] = baseType.match(/\d+/g);
            field.precision = parseInt(precision);
            field.scale = parseInt(scale);
          } else if (baseType == 'json' || baseType == 'jsonb') {
            field.type = AdminForthDataTypes.JSON;
            field._underlineType = baseType;
          } else if (baseType === 'decimal') {
            field.type = AdminForthDataTypes.DECIMAL;
            field._underlineType = 'decimal';
            field.precision = 10;
            field.scale = 2;
          } else if (baseType == 'real') {
            field.type = AdminForthDataTypes.FLOAT; //8-byte IEEE floating point number. It
            field._underlineType = 'real';
          } else if (baseType == 'timestamp') {
            field.type = AdminForthDataTypes.DATETIME;
            field._underlineType = this.timestampStorage(tableName, row);
          } else if (baseType == 'boolean') {
            field.type = AdminForthDataTypes.BOOLEAN;
            field._underlineType = 'boolean';
          } else if (baseType == 'datetime') {
            field.type = AdminForthDataTypes.DATETIME;
            field._underlineType = 'datetime';
          } else {
            field.type = 'unknown'
          }
          field._baseTypeDebug = baseType;
          field.required = row.notnull == 1;
          field.primaryKey = row.pk == 1;
          field._isCompositeKey = rows.some(({ pk }) => pk > 1);
          // SQLite stores NULL even in a key column, except for the rowid. A trigger may replace it
          field._storesNull = !row.notnull && !(row.pk && baseType === 'integer') && !hasTriggers;

          field.default = row.dflt_value;
          if (row.hidden) {
            field._isGenerated = true;
            field.required = false;
          }
          if (row.hidden !== 1) {
            fieldTypes[row.name] = field
          }
        });
        return fieldTypes;
    }

    // filters and new values must have the form of the stored ones, SQLite sorts every number before every text
    private timestampStorage(tableName: string, column: AnyRow): string {
      const name = quote(column.name);
      const stored = this.client.prepare(`SELECT ${name} FROM (SELECT ${name} FROM ${quoteTable(tableName)} LIMIT 1000) WHERE ${name} != '' LIMIT 1`).pluck().get();
      if (stored === undefined) {
        return /^(current_timestamp|datetime\()/i.test(column.dflt_value ?? '') ? 'timestamp_text' : 'timestamp';
      }
      if (!isNaN(+stored)) {
        return 'timestamp';
      }
      return String(stored).includes('T') ? 'timestamp_iso' : 'timestamp_text';
    }

    getFieldValue(field: AdminForthResourceColumn, value: any): any {
      if (field.type == AdminForthDataTypes.DATETIME) {
        if (!value) {
          return null;
        }
        if (field._underlineType?.startsWith('timestamp') || field._underlineType == 'int') {
          return dayjs(timestampValue(value)).toISOString();
        } else if (field._underlineType == 'varchar' || field._underlineType == 'text') {
          return dayjs(value).toISOString();
        } else if (field._underlineType == 'datetime') {
          return dayjs(value).toISOString();
        } else {
          throw new Error(`AdminForth does not support row type: ${field._underlineType} for timestamps, use VARCHAR (with iso strings) or TIMESTAMP/INT (with unix timestamps). Issue in field "${field.name}"`);
        }

      } else if (field.type == AdminForthDataTypes.DATE) {
        if (!value) {
          return null;
        }
        return /^\d{4}-\d{2}-\d{2}/.exec(toIsoDay(value))?.[0] ?? dayjs(value).toISOString().split('T')[0];

      } else if (field.type == AdminForthDataTypes.BOOLEAN) {
        return value === null ? null : !!value;
      } else if (field.type == AdminForthDataTypes.JSON) {
        if (typeof value === 'string') {
          try {
            return JSON.parse(value);
          } catch (e: any) {
            return {'error': `Failed to parse JSON: ${e.message}`}
          }
        }
      }
      return value;
    }

    setFieldValue(field: AdminForthResourceColumn, value: any): any {
      if (field.type == AdminForthDataTypes.DATETIME) {
        if (!value) {
          return null;
        }
        if (field._underlineType == 'timestamp' || field._underlineType == 'int') {
          // value is iso string now, convert to unix timestamp
          return dayjs(value).unix();
        } else if (field._underlineType == 'timestamp_text') {
          return dayjs(withUtcZone(value)).toISOString().slice(0, 19).replace('T', ' ');
        } else if (field._underlineType == 'varchar' || field._underlineType == 'timestamp_iso') {
          // value is iso string now, convert to unix timestamp
          return dayjs(value).toISOString();
        } else if (value instanceof Date) {
          return dayjs(value).toISOString();
        } else {
          return value;
        }
              }
      else if (field.isArray?.enabled) {
        if (value === null || value === undefined) {
            return null;
        }
        return JSON.stringify(value);
      } else if (field.type == AdminForthDataTypes.BOOLEAN) {
        // SQLite does not have a native boolean type, so we store booleans as integers
        // valid only for sqlite
        return value === null ? null : (value ? 1 : 0);
      } else if (field.type == AdminForthDataTypes.JSON) {
        if (value === null || value === undefined) {
          return null;
        }
        return typeof value === 'string' ? value : JSON.stringify(value);
      } else if (field.type == AdminForthDataTypes.DATE && (field as any)._baseTypeDebug == 'date') {
        return toIsoDay(value);
      }

      return value;
    }

    // SQLite stores an integer outside the 64-bit range as a rounded REAL, only text columns keep it
    assertIntegersFit(resource: AdminForthResource, record: AnyRow) {
      for (const field of resource.dataSourceColumns) {
        const value = record[field.name];
        if (field.type == AdminForthDataTypes.INTEGER && (typeof value === 'string' || Number.isInteger(value))
          && !/char|clob|text|blob|^$/.test((field as any)._baseTypeDebug) && BigInt.asIntN(64, BigInt(value)) !== BigInt(value)) {
          throw new Error(`Value ${value} of field ${field.name} does not fit into a 64-bit integer`);
        }
      }
    }

    OperatorsMap = {
      [AdminForthFilterOperators.EQ]: '=',
      [AdminForthFilterOperators.NE]: '!=',
      [AdminForthFilterOperators.GT]: '>',
      [AdminForthFilterOperators.LT]: '<',
      [AdminForthFilterOperators.GTE]: '>=',
      [AdminForthFilterOperators.LTE]: '<=',
      [AdminForthFilterOperators.LIKE]: 'LIKE',
      [AdminForthFilterOperators.ILIKE]: 'ILIKE',
      [AdminForthFilterOperators.IN]: 'IN',
      [AdminForthFilterOperators.NIN]: 'NOT IN',
      [AdminForthFilterOperators.AND]: 'AND',
      [AdminForthFilterOperators.OR]: 'OR',
      [AdminForthFilterOperators.IS_EMPTY]: 'IS NULL',
      [AdminForthFilterOperators.IS_NOT_EMPTY]: 'IS NOT NULL',
    };

    SortDirectionsMap = {
      [AdminForthSortDirections.asc]: 'ASC',
      [AdminForthSortDirections.desc]: 'DESC',
    };
  
    validateAndNormalizeFilters(filters: any, resource: AdminForthResource) {
      const result = super.validateAndNormalizeFilters(filters, resource);
      const { field, operator, rightField } = (result.normalizedFilters ?? {}) as any;
      const cols: any[] = [field, rightField].map((name) => resource.dataSourceColumns.find((col) => col.name === name));
      const sign = this.OperatorsMap[operator as keyof typeof this.OperatorsMap];
      if (/^[!<>=]+$/.test(sign) && cols.every((col) => [AdminForthDataTypes.DATE, AdminForthDataTypes.DATETIME].includes(col?.type))) {
        const names = cols.map((col) => quote(col.name));
        // a date is stored as text, as unix seconds or as milliseconds (see getFieldValue), so both sides are brought to one form
        const [left, right] = cols.map(({ type, _underlineType }, i) => {
          const divisor = type == AdminForthDataTypes.DATETIME && ['timestamp', 'int'].includes(_underlineType) ? '1.0' : '1000.0';
          return `iif(typeof(${names[i]}) = 'text', ifnull(julianday(${names[i]}), ${names[i]}), julianday(${names[i]} / ${divisor}, 'unixepoch'))`;
        });
        const oneIsEmpty = this.strictFilters && operator == AdminForthFilterOperators.NE ? ` OR (${names[0]} IS NULL) <> (${names[1]} IS NULL)` : '';
        result.normalizedFilters = { insecureRawSQL: `(${left} ${sign} ${right}${oneIsEmpty})` } as any;
      }
      return result;
    }

    getFilterString(filter: IAdminForthSingleFilter | IAdminForthAndOrFilter): string {
      if ((filter as IAdminForthSingleFilter).field) {
        // Field-to-field comparison support
        if ((filter as IAdminForthSingleFilter).rightField) {
          const left = quote((filter as IAdminForthSingleFilter).field as string);
          const right = quote((filter as IAdminForthSingleFilter).rightField as string);
          const operator = this.OperatorsMap[filter.operator as keyof typeof this.OperatorsMap];
          return `${left} ${operator} ${right}`;
        }
        // filter is a Single filter
        let placeholder = '?';
        let field = quote((filter as IAdminForthSingleFilter).field as string);
        let operator = this.OperatorsMap[filter.operator as keyof typeof this.OperatorsMap];
        
        // Handle IS_EMPTY and IS_NOT_EMPTY operators
        if (filter.operator == AdminForthFilterOperators.IS_EMPTY || filter.operator == AdminForthFilterOperators.IS_NOT_EMPTY) {
          return `${field} ${operator}`;
        } else if (filter.operator == AdminForthFilterOperators.IN || filter.operator == AdminForthFilterOperators.NIN) {
          placeholder = `(${filter.value.map(() => '?').join(', ')})`;
        } else if (filter.operator == AdminForthFilterOperators.ILIKE) {
          // LOWER of SQLite changes only the letters a to z, but it is much faster on long texts
          const changeCase = /[^\0-\x7f]/.test(filter.value) ? 'unicode_upper' : 'LOWER';
          placeholder = `${changeCase}(?)`;
          field = `${changeCase}(${field})`;
          operator = 'LIKE';
        } else if (filter.operator == AdminForthFilterOperators.NE) {
          if (filter.value === null) {
            operator = 'IS NOT';
            placeholder = 'NULL';
          } else {
            // for not equal, we need to add a null check
            // because nullish field will not match != value
            placeholder = `${placeholder} OR ${field} IS NULL)`;
            field = `(${field}`;
          }
        }

        return `${field} ${operator} ${placeholder}`;
      }

      // filter is a single insecure raw sql
      if ((filter as IAdminForthSingleFilter).insecureRawSQL) {
        return (filter as IAdminForthSingleFilter).insecureRawSQL as string;
      }

      // filter is a AndOr filter
      return (filter as IAdminForthAndOrFilter).subFilters.map((f) => {
        if ((f as IAdminForthSingleFilter).field || (f as IAdminForthSingleFilter).insecureRawSQL) {
          // subFilter is a Single filter
          return this.getFilterString(f);
        }

        // subFilter is a AndOr filter - add parentheses
        return `(${this.getFilterString(f) })`;
      }).join(` ${this.OperatorsMap[filter.operator as keyof typeof this.OperatorsMap]} `);
    }
    getFilterParams(filter: IAdminForthSingleFilter | IAdminForthAndOrFilter): any[] {
      if ((filter as IAdminForthSingleFilter).field) {
        if ((filter as IAdminForthSingleFilter).rightField) {
          // No params for field-to-field comparisons
          return [];
        }
        // filter is a Single filter
        
        // Handle IS_EMPTY and IS_NOT_EMPTY operators - no params needed
        if (filter.operator == AdminForthFilterOperators.IS_EMPTY || filter.operator == AdminForthFilterOperators.IS_NOT_EMPTY) {
          return [];
        } else if (filter.operator == AdminForthFilterOperators.NE && filter.value === null) {
          return [];
        } else if (filter.operator == AdminForthFilterOperators.LIKE || filter.operator == AdminForthFilterOperators.ILIKE) {
          return [`%${filter.value}%`];
        } else if (filter.operator == AdminForthFilterOperators.IN || filter.operator == AdminForthFilterOperators.NIN) {
          return filter.value;
        } else {
          return [(filter as IAdminForthSingleFilter).value];
        }
      }

      // filter is a Single insecure raw sql
      if ((filter as IAdminForthSingleFilter).insecureRawSQL) {
        return [];
      }

      // filter is a AndOrFilter
      return (filter as IAdminForthAndOrFilter).subFilters.reduce((params: any[], f: IAdminForthSingleFilter | IAdminForthAndOrFilter) => {
        return params.concat(this.getFilterParams(f));
      }, []);
    }
    whereClause(filter: IAdminForthAndOrFilter) {
      return filter.subFilters.length ? `WHERE ${this.getFilterString(filter)}` : '';
    }

    whereClauseAndValues(filters: IAdminForthAndOrFilter, resource: AdminForthResource): { where: string, filterValues: any[] } {
      if (this.strictFilters) {
        const { sql, params } = this.compileSqlFilter(filters, resource, strictDialect);
        return { where: `WHERE ${sql}`, filterValues: params };
      }
      return { where: this.whereClause(filters), filterValues: this.getFilterParams(filters) };
    }

    private _dateGroupKey(rawValue: any, underlineType: string, truncation: string, timezone: string): string | null {
      const date = (underlineType.startsWith('timestamp') || underlineType === 'int')
        ? new Date(timestampValue(rawValue))
        : new Date(rawValue);
      // a stored value that is no date in any form counts as empty and does not break the whole result
      if (isNaN(date.getTime()) && isNaN(Date.parse(rawValue))) return null;

      const fmt = (opts: Intl.DateTimeFormatOptions) =>
        new Intl.DateTimeFormat('en', { timeZone: timezone, ...opts }).formatToParts(date);

      const get = (parts: Intl.DateTimeFormatPart[], type: string) =>
        parts.find(p => p.type === type)?.value ?? '';

      const dateParts = fmt({ year: 'numeric', month: '2-digit', day: '2-digit', weekday: 'short' });
      const year  = get(dateParts, 'year').padStart(4, '0');
      const month = get(dateParts, 'month');
      const day   = get(dateParts, 'day');
      const dateStr = `${year}-${month}-${day}`;

      switch (truncation) {
        case 'day': return dateStr;
        case 'week': {
          const dowMap: Record<string, number> = { Sun: 0, Mon: 1, Tue: 2, Wed: 3, Thu: 4, Fri: 5, Sat: 6 };
          const dow = dowMap[get(dateParts, 'weekday')] ?? 0;
          const daysBack = dow === 0 ? 6 : dow - 1; // rewind to Monday (ISO)
          // not Date.UTC, it reads the years 0 to 99 as 1900 to 1999
          const monday = new Date(0).setUTCFullYear(+year, +month - 1, +day - daysBack);
          return new Date(monday).toISOString().split('T')[0];
        }
        case 'month': return `${year}-${month}-01`;
        case 'year':  return `${year}-01-01`;
        default:      return dateStr;
      }
    }

    async getAggregateWithOriginalTypes({ resource, filters, aggregations, groupBy }: {
      resource: AdminForthResource,
      filters: IAdminForthAndOrFilter,
      aggregations: { [alias: string]: IAggregationRule },
      groupBy?: IGroupByRule | IGroupByRule[],
    }): Promise<Array<{ group?: string, [key: string]: any }>> {
      const tableName = resource.table;
      const { where, filterValues } = this.whereClauseAndValues(filters, resource);
      const groupByRules = this.normalizeGroupByRules(groupBy);

      if (groupByRules.every(g => g.type === 'field')) {
        const selectParts: string[] = [];
        const groupExprs: string[] = [];

        for (const [index, groupByRule] of groupByRules.entries()) {
          const g = groupByRule as IGroupByField;
          const groupExpr = `"${g.field}"`;
          groupExprs.push(groupExpr);
          selectParts.push(`${groupExpr} AS "${this.getGroupByResultAlias(groupByRule, index, groupByRules.length)}"`);
        }

        for (const [alias, rule] of Object.entries(aggregations)) {
          switch (rule.operation) {
            case 'sum':    selectParts.push(`SUM("${rule.field}") AS "${alias}"`); break;
            case 'count':  selectParts.push(`COUNT(*) AS "${alias}"`); break;
            case 'count_distinct': selectParts.push(`COUNT(DISTINCT "${rule.field}") AS "${alias}"`); break;
            case 'avg':    selectParts.push(`AVG("${rule.field}") AS "${alias}"`); break;
            case 'min':    selectParts.push(`MIN("${rule.field}") AS "${alias}"`); break;
            case 'max':    selectParts.push(`MAX("${rule.field}") AS "${alias}"`); break;
            case 'median': selectParts.push(`median("${rule.field}") AS "${alias}"`); break;
          }
        }

        let query = `SELECT ${selectParts.join(', ')} FROM ${quoteTable(tableName)} ${where}`;
        if (groupExprs.length) query += ` GROUP BY ${groupExprs.join(', ')} ORDER BY ${groupExprs.join(', ')} ASC`;
        dbLogger.trace(`🪲📜 SQLITE AGG Q: ${query}, params: ${JSON.stringify(filterValues)}`);
        return this.client.prepare(query).all([...filterValues]);
      }

      const neededFields = new Set<string>();
      for (const groupByRule of groupByRules) neededFields.add(groupByRule.field);
      for (const rule of Object.values(aggregations)) {
        if (rule.field) neededFields.add(rule.field);
      }
      const selectCols = [...neededFields].map(f => `"${f}"`).join(', ');
      const rawQuery = `SELECT ${selectCols} FROM ${quoteTable(tableName)} ${where}`;
      dbLogger.trace(`🪲📜 SQLITE AGG RAW Q: ${rawQuery}, params: ${JSON.stringify(filterValues)}`);
      const rawRows: any[] = this.client.prepare(rawQuery).all([...filterValues]);

      const groups = new Map<string, any[]>();
      const groupValues = new Map<string, Record<string, any>>();
      for (const row of rawRows) {
        const values: Record<string, any> = {};
        for (const [index, groupByRule] of groupByRules.entries()) {
          const alias = this.getGroupByResultAlias(groupByRule, index, groupByRules.length);
          if (groupByRule.type === 'date_trunc') {
            const g = groupByRule as IGroupByDateTrunc;
            const col = resource.dataSourceColumns.find(c => c.name === g.field);
            // a date is the same day in every time zone
            const isDate = col?.type === AdminForthDataTypes.DATE || (col as any)?._baseTypeDebug === 'date';
            const value = (isDate && /^\d{4}-\d{2}-\d{2}/.exec(row[g.field])?.[0]) || row[g.field];
            values[alias] = value ? this._dateGroupKey(value, col?._underlineType ?? 'varchar', g.truncation, isDate ? 'UTC' : g.timezone ?? 'UTC') : null;
          } else {
            values[alias] = row[(groupByRule as IGroupByField).field];
          }
        }
        const key = JSON.stringify(values);
        if (!groups.has(key)) groups.set(key, []);
        if (!groupValues.has(key)) groupValues.set(key, values);
        groups.get(key)!.push(row);
      }

      // the order of MIN and MAX in SQLite: numbers come before texts
      const isLess = (a: any, b: any) => typeof a === 'string' ? typeof b === 'string' && a < b : typeof b === 'string' || a < b;
      const results: Array<{ [key: string]: any }> = [];
      for (const [groupKey, rows] of groups) {
        const result: { [key: string]: any } = { ...groupValues.get(groupKey) };
        for (const [alias, rule] of Object.entries(aggregations)) {
          const values = rule.field ? rows.map(r => r[rule.field!]).filter(v => v !== null && v !== undefined) : [];
          const nums = values.map(v => Number(v));
          const comparable = nums.some(Number.isNaN) ? values : nums;
          switch (rule.operation) {
            case 'count':  result[alias] = rows.length; break;
            case 'count_distinct': result[alias] = new Set(values).size; break;
            case 'sum':    result[alias] = nums.length ? nums.reduce((s, v) => s + v, 0) : null; break;
            case 'avg':    result[alias] = nums.length ? nums.reduce((s, x) => s + x, 0) / nums.length : null; break;
            case 'min':    result[alias] = comparable.reduce((min, v) => isLess(v, min) ? v : min, comparable[0] ?? null); break;
            case 'max':    result[alias] = comparable.reduce((max, v) => isLess(max, v) ? v : max, comparable[0] ?? null); break;
            case 'median': {
              const sorted = nums.slice().sort((a, b) => a - b);
              const mid = Math.floor(sorted.length / 2);
              result[alias] = !sorted.length ? null : sorted.length % 2 === 0
                ? (sorted[mid - 1] + sorted[mid]) / 2
                : sorted[mid];
              break;
            }
          }
        }
        results.push(result);
      }

      const sortAliases = groupByRules.map((rule, index) => this.getGroupByResultAlias(rule, index, groupByRules.length));
      return results.sort((a, b) => sortAliases.map(alias => String(a[alias]).localeCompare(String(b[alias]))).find(result => result !== 0) ?? 0);
    }

    async getDataWithOriginalTypes({ resource, limit, offset, sort, filters, columns }: {
      resource: AdminForthResource,
      limit: number,
      offset: number,
      sort: IAdminForthSort[],
      filters: IAdminForthAndOrFilter,
      columns?: AdminForthResourceColumn[],
    }): Promise<any[]> {
      const selectedColumns = (columns ?? resource.dataSourceColumns).map((col: AdminForthResourceColumn) => quote(col.name)).join(', ');
      const tableName = resource.table;

      const { where, filterValues } = this.whereClauseAndValues(filters, resource);

      if (sort.some(s => !checkIfFieldIsInsideResourceColumns(s.field, resource))) {
        throw new Error(`Invalid sort field: ${sort.find(s => !checkIfFieldIsInsideResourceColumns(s.field, resource))?.field}`);
      }

      const orderBy = sort.length ? `ORDER BY ${sort.map((s: IAdminForthSort) => `${quote(s.field)} ${this.SortDirectionsMap[s.direction]}`).join(', ')}` : '';
      
      const q = `SELECT ${selectedColumns} FROM ${quoteTable(tableName)} ${where} ${orderBy} LIMIT ? OFFSET ?`;
      const stmt = this.client.prepare(q).safeIntegers(true);
      const d = [...filterValues, limit, offset];

      dbLogger.trace(`🪲📜 SQLITE Q: ${q}, params: ${JSON.stringify(d)}`);
      const rows = await stmt.all(d);

      return rows.map((row: AnyRow) => {
        const newRow: AnyRow = {};
        for (const [key, value] of Object.entries(row)) {
          newRow[key] = typeof value === 'bigint' ? integerValue(value) : value;
        }
        return newRow;
      })
    }

    async getCount({ resource, filters }: { resource: AdminForthResource, filters?: IAdminForthAndOrFilter }) {
      let normalizedFilters = filters;

      if (filters) {
      // validate and normalize in case this method is called from dataAPI
        const filterValidation = this.validateAndNormalizeFilters(filters, resource);
        if (!filterValidation.ok) {
          throw new Error(filterValidation.error);
        }
        normalizedFilters = filterValidation.normalizedFilters as IAdminForthAndOrFilter;
      }
      const tableName = resource.table;
      const { where, filterValues } = this.whereClauseAndValues(normalizedFilters as IAdminForthAndOrFilter, resource);
      const q = `SELECT COUNT(*) FROM ${quoteTable(tableName)} ${where}`;
      dbLogger.trace(`🪲📜 SQLITE Q: ${q}, params: ${JSON.stringify(filterValues)}`);
      const totalStmt = this.client.prepare(q);
      return +totalStmt.get([...filterValues])['COUNT(*)'];
    }

    async getMinMaxForColumnsWithOriginalTypes({ resource, columns }: { resource: AdminForthResource, columns: AdminForthResourceColumn[] }): Promise<{ [key: string]: { min: any, max: any } }> {
      const tableName = resource.table;
      const result: { [key: string]: { min: any, max: any } } = {};
      await Promise.all(columns.map(async (col) => {
        const stmt = await this.client.prepare(`SELECT MIN(${quote(col.name)}) as min, MAX(${quote(col.name)}) as max FROM ${quoteTable(tableName)}`);
        const { min, max } = stmt.get();
        result[col.name] = {
          min, max,
        };
      }))
      return result;
    }

    async createRecordOriginalValues({ resource, record }: { resource: AdminForthResource, record: any }): Promise<string> {
      this.assertIntegersFit(resource, record);
      const tableName = resource.table;
      const columns = Object.keys(record);

      const knownColumns = new Set(resource.dataSourceColumns.map((col: AdminForthResourceColumn) => col.name));
      const unknownColumn = columns.find((colName) => !knownColumns.has(colName));
      if (unknownColumn) {
        throw new Error(`Invalid column name: ${unknownColumn}`);
      }

      const emptyKey = resource.dataSourceColumns.find((col: any) => col.primaryKey && col._storesNull
        && (record[col.name] === null || (record[col.name] === undefined && col.default == null)));
      if (emptyKey) {
        throw new Error(`NOT NULL constraint failed: ${tableName}.${emptyKey.name}`);
      }

      const placeholders = columns.map(() => '?').join(', ');
      const values = columns.map((colName) => record[colName]);
      const sql = `INSERT INTO ${quoteTable(tableName)} ${columns.length ? `(${columns.map(quote).join(', ')}) VALUES (${placeholders})` : 'DEFAULT VALUES'}`;
      dbLogger.trace(`🪲📜 SQLITE Q: ${sql}, values: ${JSON.stringify(values)}`);
      const pkColumn: any = resource.dataSourceColumns.find((col) => col.primaryKey);
      if (pkColumn?.default && record[pkColumn.name] === undefined) {
        // a key made by the default of the column is not the rowid
        return this.client.prepare(`${sql} RETURNING ${quote(pkColumn.name)} AS id`).get(values).id;
      }
      const ret = await this.client.prepare(sql).run(values);
      return ret.lastInsertRowid;
    }

    // better-sqlite3 binds every JS number as REAL, so a record id 0 sent by an API client as a number is compared
    // with a TEXT primary key as '0.0' and matches nothing. Record ids are always bound as strings: SQLite casts
    // them back to numbers for numeric primary keys.
    getRecordByPrimaryKeyWithOriginalTypes(resource: AdminForthResource, id: string): Promise<any> {
      return super.getRecordByPrimaryKeyWithOriginalTypes(resource, this.keyToDatabase(resource, id));
    }

    // a time key arrives as the ISO text of getFieldValue, a TIMESTAMP column holds unix seconds or a text without milliseconds.
    // After a create the key arrives in the stored form already
    private keyToDatabase(resource: AdminForthResource, recordId: any): string {
      const key: any = resource.dataSourceColumns.find((col) => col.primaryKey);
      return String(!key?._isCompositeKey && key?.type === AdminForthDataTypes.DATETIME && /\.000Z$/.test(recordId) ? this.setFieldValue(key, recordId) : recordId);
    }

    async updateRecordOriginalValues({ resource, recordId, newValues }: { resource: AdminForthResource, recordId: any, newValues: any }) {
      this.assertIntegersFit(resource, newValues);
      const columnsWithPlaceholders = Object.keys(newValues).map((col) => `${quote(col)} = ?`);
      const values = [...Object.values(newValues), this.keyToDatabase(resource, recordId)];
      const q = `UPDATE ${quoteTable(resource.table)} SET ${columnsWithPlaceholders} WHERE ${quote(this.getPrimaryKey(resource))} = ?`;
      dbLogger.trace(`🪲📜 SQLITE Q: ${q}, params: ${JSON.stringify(values)}`);
      const query = this.client.prepare(q);
      await query.run(values);
    }

    async deleteRecord({ resource, recordId }: { resource: AdminForthResource, recordId: any }): Promise<boolean> {
      const q = this.client.prepare(`DELETE FROM ${quoteTable(resource.table)} WHERE ${quote(this.getPrimaryKey(resource))} = ?`);
      const res = await q.run(this.keyToDatabase(resource, recordId));
      return res.changes > 0;
    }

    async deleteMany({ resource, recordIds }: { resource: AdminForthResource, recordIds: string[] }): Promise<number> {
      if (!recordIds || recordIds.length === 0) {
        return 0;
      }
      const placeholders = recordIds.map(() => '?').join(',');
      const q = this.client.prepare(`DELETE FROM ${quoteTable(resource.table)} WHERE ${quote(this.getPrimaryKey(resource))} IN (${placeholders})`);
      dbLogger.trace(`🪲📜 SQLITE Q: ${q}, params: ${JSON.stringify(recordIds)}`);
      const res = await q.run(...recordIds.map((id) => this.keyToDatabase(resource, id)));
      return res.changes ?? 0;
    }

    async close(): Promise<void> {
      this.client?.close();
    }
}

export default SQLiteConnector;
